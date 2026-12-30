"""LoRaWAN actions, free functions registered under `<ACTION_PREFIX>/<name>`.

Free functions, not client methods: one surface whether or not a client runs.
`server` may be omitted with one server. Failures raise: the protocol reads its
verdict from an exception, so {"success": False} would report a successful run.
"""

# From zelos-extension-mqtt 0.3.1 actions.py: registration, runner binding, auto_config.

from __future__ import annotations

import asyncio
import inspect
import logging
import sys
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import zelos_sdk

if TYPE_CHECKING:
    from zelos_sdk.actions import ActionsRegistry

    from zelos_extension_lorawan.client import MqttRunner
    from zelos_extension_lorawan.lorawan import ServerClient

logger = logging.getLogger(__name__)

_runner: MqttRunner | None = None


def set_runner(runner: MqttRunner | None) -> None:
    """Bind the runner whose clients every action in this module operates on."""
    global _runner
    _runner = runner


def _get_runner() -> MqttRunner:
    if _runner is None:
        raise RuntimeError("No LoRaWAN server is configured on this extension")
    return _runner


def _clients_for(server: str) -> list[ServerClient]:
    """The named server (sanitized like the default names), or every server when omitted."""
    clients: dict[str, Any] = _get_runner().clients
    if not server:
        return list(clients.values())
    client = clients.get(zelos_sdk.sanitize_name(server.strip(), kind="source"))
    if client is None:
        raise ValueError(f"Unknown server '{server}'. Servers: {', '.join(clients)}")
    return [client]


def _on_loop(read: Callable[[], Any]) -> Any:
    """Read client state on the loop that writes it, so a snapshot is consistent."""

    async def call() -> Any:
        return read()

    return _get_runner().run_coro(call())


def _server_field(func: Any) -> Any:
    return zelos_sdk.action.text(
        "server",
        title="Server",
        required=False,
        default="",
        description="Server name; every server when omitted",
    )(func)


@zelos_sdk.action(
    "Get Status",
    "Connection state, message and device counts; every server when omitted",
    read_only=True,
    hidden=True,
)
@_server_field
def get_status(server: str = "") -> dict[str, Any]:
    clients = _clients_for(server)
    statuses = _on_loop(lambda: [c.status() for c in clients])
    return {"servers": statuses, "count": len(statuses)}


@zelos_sdk.action(
    "List Devices",
    "Devices seen so far: name, DevEUI, application, last frame counter, last seen, "
    "uplinks, uplinks lost, ports; every server when omitted",
    read_only=True,
    hidden=True,
)
@_server_field
def list_devices(server: str = "") -> dict[str, Any]:
    clients = _clients_for(server)
    out = _on_loop(lambda: [{"server": c.name, "devices": c.device_list()} for c in clients])
    return {"servers": out, "count": sum(len(s["devices"]) for s in out)}


# ─── Config-form hook (standalone: runs with the extension stopped) ─────────


@zelos_sdk.action(
    "Auto-configure",
    "Check each server in the form (unsaved edits included; older apps: the saved config) "
    "with an MQTT connect. With none, look for MQTT brokers on this machine (1883, and 8883 "
    "with TLS) and announced over mDNS. Review, then save and start.",
    # Read-only (connect and disconnect, nothing subscribed), and wanted before a first start.
    standalone=True,
    hidden=True,
    read_only=True,
)
@zelos_sdk.action.object(
    "config",
    properties={},
    title="Config",
    description="The config form's current (possibly unsaved) data. Empty: the saved config",
    required=False,
)
def auto_config(config: dict[str, Any] | None = None) -> dict[str, Any]:
    """`config` keys replace the form's: only `servers`, so Advanced survives.

    Its own loop: called from the actions thread, never the server loop.
    """
    from zelos_extension_lorawan.autoconfig import check_servers, probe

    if config is None:
        config = _saved_config()
    servers = [s for s in config.get("servers") or [] if isinstance(s, dict)]
    advanced = config.get("advanced") or {}
    # aiomqtt needs add_reader/add_writer, which Windows' default proactor loop lacks.
    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        return runner.run(check_servers(servers, advanced) if servers else probe(advanced))


def _saved_config() -> dict[str, Any]:
    """The saved config, or {} when there is none."""
    try:
        from zelos_sdk.extensions import load_config

        return load_config() or {}
    except Exception:  # no config yet, or it does not validate
        return {}


# ─── Registration helper ────────────────────────────────────────────────────


def register_actions(registry: ActionsRegistry) -> list[str]:
    """Register every @action function here by bare name; `init(name=ACTION_PREFIX)`
    adds the `LoRaWAN/` prefix. Returns the registered names."""
    module = sys.modules[__name__]
    registered: list[str] = []
    for name, obj in inspect.getmembers(module):
        if name.startswith("_"):
            continue
        if inspect.isfunction(obj) and hasattr(obj, "_action"):
            registry.register(obj, name=name)
            registered.append(name)
    logger.info("Registered %d LoRaWAN actions", len(registered))
    return registered
