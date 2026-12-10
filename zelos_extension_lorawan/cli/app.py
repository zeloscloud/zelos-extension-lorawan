"""App mode: run from the Zelos App's saved config, or demo mode.

Startup problems are one logger.error line plus exit 1; tracebacks are for bugs.
"""

# Config resolution, startup and serve() from zelos-extension-mqtt 0.3.1 cli/app.py.

from __future__ import annotations

import contextlib
import logging
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import zelos_sdk
from zelos_sdk.extensions import ConfigValidationError, load_config

from zelos_extension_lorawan import ACTION_PREFIX
from zelos_extension_lorawan import actions as lorawan_actions
from zelos_extension_lorawan.client import MqttRunner, install_log_handler, tls_context
from zelos_extension_lorawan.constants import (
    DEFAULT_PREFIX,
    LOG_SOURCE_NAME,
    RESERVED_NAMES,
    name_error,
)
from zelos_extension_lorawan.lorawan import ServerClient

logger = logging.getLogger(__name__)

DEMO_HOST = "127.0.0.1"
DEMO_PORT = 11884

#: Defaults of the schema's `advanced` object: settings shared by every server.
ADVANCED_DEFAULTS: dict[str, Any] = {
    "prefix": DEFAULT_PREFIX,
    "log_level": "INFO",
    "retry_unreachable_at_start": False,
    "keepalive": 60,
    "ca_file": "",
    "cert_file": "",
    "key_file": "",
}

#: Defaults of one `servers[]` entry. "" TLS files inherit from `advanced`.
SERVER_DEFAULTS: dict[str, Any] = {
    "name": "",
    "host": "localhost",
    "port": 1883,
    "application_id": "",
    "client_id": "",
    "tls": False,
    "ca_file": "",
    "cert_file": "",
    "key_file": "",
}

#: Libraries that log per connection or packet at INFO: only DEBUG opens them.
CHATTY_LOGGERS = ("mqtt", "amqtt", "transitions")


def resolve_advanced(config: dict[str, Any]) -> dict[str, Any]:
    """`advanced` over its defaults; an absent `prefix` is the default, an empty one clears it."""
    return {**ADVANCED_DEFAULTS, **(config.get("advanced") or {})}


def _exit_on(message: str | None) -> None:
    if message:
        logger.error("%s", message)
        sys.exit(1)


def server_settings(entry: dict[str, Any], advanced: dict[str, Any]) -> dict[str, Any]:
    """One `servers[]` entry's effective settings; `name` is "" when left to default.

    The client certificate and key inherit as a pair: a mix would fail as a key mismatch.

    Raises:
        ValueError: A setting that cannot work, named
    """
    server = {**SERVER_DEFAULTS, **entry}
    host = str(server["host"]).strip()
    if not host:
        raise ValueError("Host is empty")
    name = str(server["name"]).strip()
    if error := name_error(name, "server Name", RESERVED_NAMES):
        raise ValueError(error)
    application_id = str(server["application_id"] or "").strip()
    if bad := next((c for c in application_id if c in "/+#"), None):
        raise ValueError(f"Invalid Application ID {application_id!r}: {bad!r} is not allowed")
    pair = ("cert_file", "key_file")
    source = server if any(server[k] for k in pair) else advanced
    files = {"ca_file": server["ca_file"] or advanced["ca_file"], **{k: source[k] for k in pair}}
    if bool(files["cert_file"]) != bool(files["key_file"]):
        raise ValueError("set Client Certificate and Client Key together, or neither")
    return {
        "name": name,
        "host": host,
        "port": int(server["port"]),
        "application_id": application_id,
        "client_id": str(server["client_id"] or ""),
        "tls": bool(server["tls"]),
        **files,
    }


def resolve_servers(config: dict[str, Any], advanced: dict[str, Any]) -> list[dict[str, Any]]:
    """Every server's settings, uniquely named, or exit.

    Default names (the sanitized host) that collide take a `_<port>` suffix;
    explicit duplicates exit.
    """
    entries = config.get("servers") or []
    if not entries:
        _exit_on("No servers configured: add one under Servers")
    servers = []
    for i, entry in enumerate(entries):
        try:
            servers.append(server_settings(entry, advanced))
        except ValueError as e:
            label = str(entry.get("name") or entry.get("host") or f"servers[{i}]").strip()
            _exit_on(f"Server '{label}': {e}")
    named = [bool(s["name"]) for s in servers]
    for s in servers:
        s["name"] = s["name"] or zelos_sdk.sanitize_name(s["host"], kind="source")
    defaults = [s["name"] for s, n in zip(servers, named, strict=True) if not n]
    for s, n in zip(servers, named, strict=True):
        if not n and defaults.count(s["name"]) > 1:
            s["name"] = f"{s['name']}_{s['port']}"
    for i, s in enumerate(servers):
        _exit_on(name_error(s["name"], "server Name", RESERVED_NAMES))
        if any(other["name"] == s["name"] for other in servers[:i]):
            _exit_on(f"Duplicate server name '{s['name']}'; set Name on one of them.")
    return servers


def demo_server() -> dict[str, Any]:
    """The built-in broker and ChirpStack simulator as the one server `demo`, plain."""
    return {**SERVER_DEFAULTS, "name": "demo", "host": DEMO_HOST, "port": DEMO_PORT}


def build_clients(servers: list[dict[str, Any]], advanced: dict[str, Any]) -> list[ServerClient]:
    """One client per server, or exit on a TLS file problem."""
    clients = []
    for s in servers:
        try:
            tls = tls_context(s["ca_file"], s["cert_file"], s["key_file"]) if s["tls"] else None
        except ValueError as e:
            _exit_on(f"Server '{s['name']}': {e}")
        clients.append(
            ServerClient(
                name=s["name"],
                host=s["host"],
                port=s["port"],
                application_id=s["application_id"],
                client_id=s["client_id"],
                keepalive=int(advanced["keepalive"]),
                tls=tls,
            )
        )
    return clients


def apply_log_level(level_name: str) -> None:
    """Apply the configured log level, falling back to INFO on a bad value."""
    level = getattr(logging, str(level_name).upper(), None)
    if not isinstance(level, int):
        logger.warning("Invalid log level '%s', using INFO", level_name)
        level = logging.INFO
    logging.getLogger().setLevel(level)
    quiet = logging.DEBUG if level <= logging.DEBUG else logging.WARNING
    for name in CHATTY_LOGGERS:
        logging.getLogger(name).setLevel(quiet)


def open_sources(prefix: str) -> zelos_sdk.TraceSource | None:
    """The prefix's shared source with the logs on its `log` event; cleared, None and the
    logs on their own source. The SDK's global source, so init() reuses it rather than
    adding an empty one named after the action namespace. Earlier records reach stderr only."""
    source = zelos_sdk.init_global_source(prefix or LOG_SOURCE_NAME)
    install_log_handler(source)
    if not prefix:
        logger.info("Trace prefix cleared: one trace source per server")
        return None
    logger.info("Trace prefix: %s", prefix)
    return source


def serve(clients: list[ServerClient], prefix: str, retry_unreachable: bool = False) -> None:
    """Publish the action surface, then trace every server until shutdown.

    Actions register before `init()`: registered later they may never be advertised.
    """
    runner = MqttRunner(clients, retry_unreachable)
    lorawan_actions.set_runner(runner)
    lorawan_actions.register_actions(zelos_sdk.actions_registry)
    shared = open_sources(prefix)
    zelos_sdk.init(name=ACTION_PREFIX, actions=True)
    for client in clients:
        client.start(shared)
    runner.run()
    if runner.failed_at_start or runner.crashed:
        sys.exit(1)


def trace_path(trace_file: Path) -> Path:
    """`--file` with no name (".") records to `<UTC time>.trz`."""
    return Path(f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}.trz") if str(trace_file) == "." else trace_file


def run_config(config: dict[str, Any], demo: bool = False, trace_file: Path | None = None) -> None:
    """Resolve an app-shaped config (servers[], advanced) and serve it; `demo` (the CLI's
    `demo` / `--demo`) replaces the servers with the built-in broker and simulator."""
    advanced = resolve_advanced(config)
    apply_log_level(advanced["log_level"])
    prefix = str(advanced["prefix"]).strip()
    _exit_on(name_error(prefix, "Prefix"))
    servers = [demo_server()] if demo else resolve_servers(config, advanced)
    clients = build_clients(servers, advanced)

    with contextlib.ExitStack() as stack:
        if trace_file is not None:
            path = trace_path(trace_file)
            stack.enter_context(zelos_sdk.TraceWriter(str(path)))
            logger.info("Recording to %s", path)
        if demo:
            from zelos_extension_lorawan.demo.simulator import DemoServer

            server = DemoServer(host=DEMO_HOST, port=DEMO_PORT)
            try:
                server.start()
            except OSError as e:
                _exit_on(str(e))
            stack.callback(server.stop)
            logger.info("Demo mode: built-in broker and simulator on %s:%d", DEMO_HOST, DEMO_PORT)
        serve(clients, prefix, bool(advanced["retry_unreachable_at_start"]))


def run_app_mode(demo: bool = False, trace_file: Path | None = None) -> None:
    """Run the extension with configuration from the Zelos App.

    Args:
        demo: Run the built-in broker and simulator as the only server
        trace_file: Also record the trace to this .trz file
    """
    try:
        config = load_config()
    except ConfigValidationError as e:
        logger.error("Invalid configuration: %s", "; ".join(m.strip(" •") for m in e.errors))
        sys.exit(1)
    run_config(config, demo, trace_file)
