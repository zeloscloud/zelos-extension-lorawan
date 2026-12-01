"""MQTT transport: one broker connection per server, and the runner that owns their loop.

`BrokerClient` connects, subscribes, reconnects with backoff and logs `_broker` health;
a subclass traces the messages (`on_message`). `MqttRunner` runs every client on one
loop: signals, the first-contact gate, action dispatch and bounded shutdown.
"""

# From zelos-extension-mqtt 0.3.1 client.py: TLS, error descriptions, the connection loop
# and the runner. Device maps, discovery and the publish / subscribe actions left out.
# Differs: describe_error reads the TLS alert paho logged by type (client certificate checks).

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import logging
import signal
import socket
import ssl
import threading
import time
from collections.abc import Callable, Coroutine, Sequence
from typing import Any

import aiomqtt
import zelos_sdk
from aiomqtt.exceptions import MqttConnectError
from zelos_sdk.hooks.logging import TraceLoggingHandler

from zelos_extension_lorawan.constants import HEALTH_EVENT, trace_layout

logger = logging.getLogger(__name__)

RECONNECT_INITIAL = 3.0
RECONNECT_MAX = 60.0
#: Disconnects run concurrently under this bound: ~3 s in total.
SHUTDOWN_TIMEOUT = 3.0
HEALTH_SECONDS = 5.0
#: An action's call onto the loop is bounded by this.
ACTION_TIMEOUT = 10.0

HEALTH_FIELDS = (
    ("connected", zelos_sdk.DataType.Boolean),
    ("reconnects", zelos_sdk.DataType.UInt32),
    ("messages", zelos_sdk.DataType.UInt64),
    ("not_traced", zelos_sdk.DataType.UInt64),
)


def tls_context(ca_file: str = "", cert_file: str = "", key_file: str = "") -> ssl.SSLContext:
    """Server certificate and host name verified against `ca_file`, else the system trust
    store; a client certificate and key make it mutual TLS.

    Raises:
        ValueError: A file is missing or unreadable, or the key does not match
    """
    try:
        context = ssl.create_default_context(cafile=ca_file or None)
        if cert_file:
            context.load_cert_chain(cert_file, key_file)
    except (OSError, ssl.SSLError) as e:
        raise ValueError(f"cannot load TLS files: {e}") from e
    return context


class PahoErrors(logging.Handler):
    """paho's last ERROR on one connection: a TLS 1.3 alert (the broker requires or refuses
    the client certificate) reaches only paho's log, and the connect then just times out.
    `error` is the exception paho logged, when it logged one."""

    def __init__(self) -> None:
        super().__init__(logging.ERROR)
        self.clear()

    def clear(self) -> None:
        self.last = ""
        self.error: BaseException | None = None

    def emit(self, record: logging.LogRecord) -> None:
        self.last = record.getMessage()
        args = record.args if isinstance(record.args, tuple) else ()
        self.error = next((a for a in args if isinstance(a, BaseException)), None)


def paho_logger(name: str) -> tuple[logging.Logger, PahoErrors]:
    """A logger for one aiomqtt client: its ERRORs feed the line we log, so a failure is
    one line; at DEBUG it also reaches the log as `mqtt.<name>`."""
    errors = PahoErrors()
    log = logging.Logger(f"mqtt.{name}", logging.ERROR)  # unregistered: no root propagation
    log.addHandler(errors)
    if logging.getLogger().isEnabledFor(logging.DEBUG):
        log.setLevel(logging.DEBUG)
        log.parent = logging.getLogger("mqtt")
    return log, errors


def describe_error(error: BaseException, paho: PahoErrors | None = None) -> tuple[str, str]:
    """(reason, what the user changes) for a failed or lost connection; `paho` holds paho's
    last ERROR on it."""
    detail, alert = (paho.last, paho.error) if paho else ("", None)
    if str(error) == "Operation timed out":  # no CONNACK
        if isinstance(alert, ssl.SSLError):  # the broker's TLS alert after the handshake
            if alert.reason == "TLSV13_ALERT_CERTIFICATE_REQUIRED":
                return "the broker requires a client certificate", (
                    "set Client Certificate and Client Key"
                )
            return f"TLS alert from the broker: {alert.reason}", (
                "check that Client Certificate is one this broker accepts and is still valid "
                "(ChirpStack generates them per application, with an expiry)"
            )
        return "no answer to MQTT CONNECT", "check Port, and turn on TLS for a TLS port"
    # aiomqtt re-raises a connect OSError as MqttError(str(e)) from None: the type is the context.
    cause = error.__context__ if isinstance(error.__context__, OSError) else error
    if isinstance(cause, ssl.SSLCertVerificationError):
        reason = f"TLS certificate not accepted: {cause.verify_message or cause.reason}"
        if "hostname" in reason.lower() or "ip address" in reason.lower():
            return reason, "set Host to a name the broker's certificate lists"
        return reason, "set CA File to the CA that signed the broker's certificate"
    if isinstance(cause, ssl.SSLError):
        return (
            f"TLS failed: {cause.reason or cause}",
            "check that Port is the broker's TLS port and that it accepts the client certificate",
        )
    if isinstance(cause, socket.gaierror):
        return f"cannot resolve host: {cause.strerror}", "check Host"
    if isinstance(cause, ConnectionRefusedError):
        return "connection refused", "check Host and Port"
    if isinstance(cause, TimeoutError):
        return "timed out", "check that the broker is reachable at Host and Port"
    if isinstance(error, MqttConnectError):
        code = getattr(error.rc, "value", error.rc)
        if code in (4, 5, 134, 135):  # bad user name or password, not authorized (3.1.1, 5)
            return (
                f"the broker refused the connection: {error.rc}",
                "this extension logs in with a TLS client certificate: turn on TLS and set "
                "Client Certificate and Client Key, or allow anonymous clients on the broker",
            )
        if code in (2, 133):
            return f"the broker refused the connection: {error.rc}", "set a different Client ID"
        return f"the broker refused the connection: {error.rc}", ""
    if isinstance(cause, OSError):
        return cause.strerror or str(cause), "check Host and Port"
    reason = str(error) or type(error).__name__
    return (f"{reason}: {detail}" if detail else reason), ""


def install_log_handler(source: zelos_sdk.TraceSource | str) -> TraceLoggingHandler:
    """Route INFO and above into the trace; DEBUG would flood it with library chatter."""
    handler = TraceLoggingHandler(source)
    handler.setLevel(logging.INFO)
    logging.getLogger().addHandler(handler)
    return handler


class BrokerClient:
    """One broker connection: subscriptions, reconnects, health. Subclasses trace messages
    in `on_message`.

    Runs in an MqttRunner's loop; actions reach it through the runner.
    """

    def __init__(
        self,
        name: str,
        host: str = "localhost",
        port: int = 1883,
        topics: Sequence[str] = ("#",),
        client_id: str = "",
        keepalive: int = 60,
        tls: ssl.SSLContext | None = None,
    ) -> None:
        self.name = name
        self.host = host
        self.port = port
        self.client_id = client_id
        self.keepalive = keepalive
        self.tls = tls
        self._paho_log, self._paho_errors = paho_logger(name)
        self.filters: dict[str, int] = dict.fromkeys(topics, 0)

        self.connected = False
        self.ever_connected = False
        #: When the current connection came up (agent clock); 0 before the first.
        self.connected_at_ns = 0
        self.reconnects = 0
        self.messages = 0
        #: Messages, or decoded fields, received but not traced (each also warns once).
        self.not_traced = 0
        self.last_error = ""
        self.fix = ""
        #: Set after the first connect attempt, whatever its outcome.
        self.contacted = asyncio.Event()

        self._source: zelos_sdk.TraceSource | None = None
        self._event_prefix = ""
        self._health: Any = None
        self._warned: set[tuple[str, ...]] = set()

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}{', TLS' if self.tls else ''}"

    def _warn_once(self, key: tuple[str, ...], msg: str, *args: Any) -> None:
        """One WARNING per key per run: per message would flood the log and the trace."""
        if key not in self._warned:
            self._warned.add(key)
            logger.warning(f"[{self.name}] {msg}", *args)

    # ─── Trace ──────────────────────────────────────────────────────────────

    def start(self, shared: zelos_sdk.TraceSource | None = None) -> None:
        """Declare the health event: on the prefix's shared source, events nested as
        `<server>/<event>`, or on a source of this server's own."""
        source_name, self._event_prefix = trace_layout(shared.name if shared else "", self.name)
        self._source = shared if shared is not None else zelos_sdk.TraceSource(source_name)
        self._health = self._add_event(HEALTH_EVENT, list(HEALTH_FIELDS))

    def _add_event(self, name: str, fields: list[tuple[Any, ...]]) -> Any:
        assert self._source is not None
        return self._source.add_event(
            f"{self._event_prefix}{name}",
            [zelos_sdk.TraceEventFieldMetadata(*f) for f in fields],
        )

    def _log_health(self) -> None:
        if self._health is not None:
            self._health.log_at(
                time.time_ns(),
                connected=self.connected,
                reconnects=self.reconnects,
                messages=self.messages,
                not_traced=self.not_traced,
            )

    def on_message(self, topic: str, payload: Any, received_ns: int) -> None:
        """Count one message; subclasses trace it."""
        self.messages += 1

    # ─── Connection ─────────────────────────────────────────────────────────

    def client_kwargs(self) -> dict[str, Any]:
        """aiomqtt.Client arguments."""
        return {
            "hostname": self.host,
            "port": self.port,
            "identifier": self.client_id or None,
            "keepalive": self.keepalive,
            "tls_context": self.tls,
            "logger": self._paho_log,
        }

    async def run(self) -> None:
        """Connect, subscribe and trace until cancelled; reconnect with backoff."""
        try:
            await self._reconnect_forever()
        finally:  # a crash (a bug) must not hold the runner's first-contact wait
            self.contacted.set()

    async def _reconnect_forever(self) -> None:
        backoff = RECONNECT_INITIAL
        while True:
            up = False
            self._paho_errors.clear()
            client = aiomqtt.Client(**self.client_kwargs())
            try:
                async with client:
                    up = True
                    await self._serve(client)
            except aiomqtt.MqttError as e:
                self.last_error, self.fix = describe_error(e, self._paho_errors)
            finally:
                if up:
                    self._down()
                _retrieve(client._disconnected)  # noqa: SLF001
            self.contacted.set()
            if up:
                backoff = RECONNECT_INITIAL
                logger.warning(
                    "[%s] Connection to %s lost: %s; reconnecting in %.0f s",
                    self.name,
                    self.address,
                    self.last_error,
                    backoff,
                )
            elif self.ever_connected:
                logger.debug("[%s] Reconnect failed: %s", self.name, self.last_error)
            await asyncio.sleep(backoff)
            if not up:
                backoff = min(backoff * 2, RECONNECT_MAX)

    async def _serve(self, client: aiomqtt.Client) -> None:
        if self.ever_connected:
            self.reconnects += 1
            logger.info("[%s] Reconnected to %s", self.name, self.address)
        else:
            logger.info("[%s] Connected to %s", self.name, self.address)
        self.connected = self.ever_connected = True
        self.connected_at_ns = time.time_ns()
        self.last_error = self.fix = ""
        self.contacted.set()
        self._log_health()
        granted = await client.subscribe(list(self.filters.items()))
        for topic, code in zip(self.filters, granted, strict=False):
            if _refused(code):
                logger.error(
                    "[%s] The broker refused the subscription to '%s'; nothing on it is traced",
                    self.name,
                    topic,
                )
        logger.info("[%s] Subscribed to %s", self.name, ", ".join(self.filters))
        heartbeat = asyncio.create_task(self._heartbeat())
        try:
            async for message in client.messages:
                self.on_message(message.topic.value, message.payload, time.time_ns())
        finally:
            heartbeat.cancel()

    def _down(self) -> None:
        self.connected = False
        self._log_health()

    async def _heartbeat(self) -> None:
        while True:
            await asyncio.sleep(HEALTH_SECONDS)
            self._log_health()

    # ─── Introspection ──────────────────────────────────────────────────────

    @property
    def state(self) -> str:
        """ok, connecting (the first connect) or disconnected (was up, retrying)."""
        if self.connected:
            return "ok"
        return "disconnected" if self.ever_connected else "connecting"

    def status(self) -> dict[str, Any]:
        return {
            "server": self.name,
            "host": self.host,
            "port": self.port,
            "tls": self.tls is not None,
            "connected": self.connected,
            "state": self.state,
            "last_error": self.last_error,
            "reconnects": self.reconnects,
            "messages": self.messages,
            "not_traced": self.not_traced,
            "subscriptions": list(self.filters),
        }


class _DaemonExecutor(concurrent.futures.ThreadPoolExecutor):
    """Each call on a daemon thread, not the pool's. aiomqtt runs paho's blocking connect in
    the loop's default executor (TCP up to 5 s, the TLS handshake up to keepalive); a cancel
    does not stop it, and asyncio.run and interpreter exit join pool threads, so a stalled
    connect would hold the stop for that long. A ThreadPoolExecutor only because
    `set_default_executor` takes nothing else."""

    def submit(self, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        future: concurrent.futures.Future[Any] = concurrent.futures.Future()

        def run() -> None:
            if future.set_running_or_notify_cancel():
                try:
                    future.set_result(fn(*args, **kwargs))
                except BaseException as e:
                    future.set_exception(e)

        threading.Thread(target=run, daemon=True, name="mqtt-connect").start()
        return future

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        """Nothing to join: a connect still running dies with the process."""


def _retrieve(future: asyncio.Future[Any]) -> None:
    """Read a done future's exception so asyncio never logs it as unretrieved. A stop that
    races the broker dropping us leaves aiomqtt's `_disconnected` set and unread; asyncio
    reports that as an ERROR ("Future exception was never retrieved") when it is collected."""
    if future.done() and not future.cancelled():
        future.exception()


def _refused(code: Any) -> bool:
    """A SUBACK failure: 0x80 in 3.1.1, any code >= 0x80 in 5."""
    return getattr(code, "value", code) >= 0x80


class MqttRunner:
    """The one event loop every server runs on: signals, first contact, actions, shutdown."""

    def __init__(self, clients: Sequence[BrokerClient], retry_unreachable: bool = False) -> None:
        """`clients`: one per server, names unique (checked at config load)."""
        self.clients = {c.name: c for c in clients}
        self.retry_unreachable = retry_unreachable
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stop_event = asyncio.Event()
        # Servers whose first connect failed: the caller exits 1.
        self.failed_at_start: list[BrokerClient] = []
        #: A client task ended with an exception (a bug): the caller exits 1.
        self.crashed = False

    def is_running(self) -> bool:
        return self._loop is not None and self._loop.is_running()

    def run(self) -> None:
        """Run every client until shutdown (blocking)."""
        # aiomqtt needs add_reader/add_writer, which Windows' default proactor loop lacks.
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(self._run_async())

    async def _run_async(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._loop.set_default_executor(_DaemonExecutor())
        remove_signal_handlers = self._install_signal_handlers()
        tasks = [asyncio.create_task(c.run(), name=c.name) for c in self.clients.values()]
        try:
            if await self._first_contact():
                stop = asyncio.ensure_future(self._stop_event.wait())
                done, _ = await asyncio.wait({stop, *tasks}, return_when=asyncio.FIRST_COMPLETED)
                stop.cancel()
                for task in done - {stop}:  # a client only ends on a bug
                    self.crashed = True
                    logger.error("Server '%s' stopped: %r", task.get_name(), task.exception())
        finally:
            for task in tasks:
                task.cancel()
            _, pending = await asyncio.wait(tasks, timeout=SHUTDOWN_TIMEOUT) if tasks else ((), ())
            for task in pending:
                logger.warning("Server '%s' did not disconnect within 3 s", task.get_name())
            remove_signal_handlers()
            self._loop = None

    async def _first_contact(self) -> bool:
        """Wait for every server's first connect; log each that failed it.

        First contact is required unless retry_unreachable: a server that cannot be
        reached at start is a config error, fixed before starting again. Once a
        server has connected, drops go through the reconnect backoff.

        Returns:
            Whether to keep running
        """
        # Plain tasks, not a gather: a cancelled gather logs "exception was never retrieved".
        stop = asyncio.ensure_future(self._stop_event.wait())
        waiting = {asyncio.ensure_future(c.contacted.wait()) for c in self.clients.values()}
        try:
            while waiting and not stop.done():
                _, waiting = await asyncio.wait(
                    waiting | {stop}, return_when=asyncio.FIRST_COMPLETED
                )
                waiting.discard(stop)
        finally:
            for future in waiting | {stop}:
                future.cancel()
        if self._stop_event.is_set():
            return False
        down = [c for c in self.clients.values() if not c.ever_connected]
        for c in down:
            fix = f"; {c.fix}" if c.fix else ""
            then = "; retrying" if self.retry_unreachable else ", then start the extension again"
            logger.error(
                "Server '%s' (%s): cannot connect: %s%s%s",
                c.name,
                c.address,
                c.last_error,
                fix,
                then if fix or self.retry_unreachable else "",
            )
        if down and not self.retry_unreachable:
            self.failed_at_start = down
            return False
        return True

    def stop(self) -> None:
        """Request shutdown. Safe from any thread, including a signal handler."""
        loop = self._loop
        if loop is not None and loop.is_running():
            loop.call_soon_threadsafe(self._stop_event.set)
        else:
            self._stop_event.set()

    def _install_signal_handlers(self) -> Callable[[], None]:
        """Set the stop event on SIGTERM/SIGINT; returns the uninstaller.

        sys.exit from a signal.signal handler would drop the connections uncleanly.
        """
        loop, event = self._loop, self._stop_event
        if loop is None:
            return lambda: None

        def request_stop() -> None:
            logger.info("Shutdown signal received, stopping the LoRaWAN extension")
            event.set()

        installed: list[int] = []
        replaced: dict[int, Any] = {}  # signal -> the handler we displaced
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, request_stop)
                installed.append(sig)
            except (NotImplementedError, RuntimeError, ValueError):
                # Windows, or off the main thread: signal.signal where it works,
                # else the owner calls stop().
                with contextlib.suppress(ValueError, OSError):
                    replaced[sig] = signal.signal(
                        sig, lambda *_: loop.call_soon_threadsafe(request_stop)
                    )

        def remove() -> None:
            for sig in installed:
                with contextlib.suppress(NotImplementedError, RuntimeError, ValueError):
                    loop.remove_signal_handler(sig)
            # A stopped runner must not handle signals into a dead loop.
            for sig, prior in replaced.items():
                with contextlib.suppress(ValueError, OSError, TypeError):
                    signal.signal(sig, prior if prior is not None else signal.SIG_DFL)

        return remove

    def run_coro(self, coro: Coroutine[Any, Any, Any], timeout: float = ACTION_TIMEOUT + 1) -> Any:
        """Run an action's coroutine on the live loop, where the connections are.

        Raises:
            RuntimeError: If the loop is not running
            TimeoutError: If the coroutine outlives `timeout`, having cancelled it
        """
        if self._loop is None or not self._loop.is_running():
            coro.close()
            raise RuntimeError("extension is not running")
        future = asyncio.run_coroutine_threadsafe(coro, self._loop)
        try:
            return future.result(timeout=timeout)
        except TimeoutError:
            future.cancel()
            raise
