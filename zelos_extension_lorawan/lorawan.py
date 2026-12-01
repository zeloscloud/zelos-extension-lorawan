"""One ChirpStack server traced: its devices' events, each at the time ChirpStack gives it.

Per device, events are declared on first sight under `<device>/`: uplink, radio,
port_<n> (decoded fields), join, status and device_log.
"""

from __future__ import annotations

import json
import logging
import ssl
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import zelos_sdk

from zelos_extension_lorawan import ns
from zelos_extension_lorawan.client import BrokerClient

logger = logging.getLogger(__name__)

D = zelos_sdk.DataType
UPLINK_FIELDS = (
    ("f_cnt", D.UInt32),
    ("f_port", D.UInt8),
    ("confirmed", D.Boolean),
    ("fcnt_gap", D.UInt32),
    ("fcnt_reset", D.Boolean),
    ("dr", D.UInt8),
    ("adr", D.Boolean),
    ("payload", D.String),
)
RADIO_FIELDS = (
    ("rssi", D.Int16, "dBm"),
    ("snr", D.Float32, "dB"),
    ("gateways", D.UInt8),
    ("sf", D.UInt8),
    ("bw_khz", D.UInt16, "kHz"),
    ("frequency_hz", D.UInt32, "Hz"),
)
JOIN_FIELDS = (("dev_addr", D.String),)
STATUS_FIELDS = (
    ("margin", D.Int8, "dB"),
    ("battery", D.Float32, "%"),
    ("battery_unavailable", D.Boolean),
    ("external_power", D.Boolean),
)
LOG_FIELDS = (("level", D.String), ("code", D.String), ("description", D.String))

#: Trace types of decoded fields: JSON has one number type.
DECODED_TYPES = {"bool": D.Boolean, "float64": D.Float64, "string": D.String}
#: The trace's time column.
RESERVED_FIELDS = ("time_ns",)


def topic_filter(application_id: str) -> str:
    """Every event of one application, or of every application the login can read."""
    return f"application/{application_id or '+'}/device/+/event/+"


def kind_of(value: Any) -> str:
    """The DECODED_TYPES key a decoded value takes."""
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int | float):
        return "float64"
    return "string"


def coerce(kind: str, value: Any) -> Any:
    """`value` as a decoded field of `kind` takes it; ValueError when it cannot."""
    if kind == "string":
        return value if isinstance(value, str) else json.dumps(value)
    if kind == "bool" and isinstance(value, bool):
        return value
    if kind == "float64" and isinstance(value, int | float) and not isinstance(value, bool):
        try:
            return float(value)
        except OverflowError:
            pass
    raise ValueError(f"{json.dumps(value)} is not {kind}")


@dataclass
class _Port:
    """A (device, fPort) event: fields fixed by its first decoded message."""

    event: Any  # TraceSourceEvent
    fields: dict[str, str]  # name -> kind


@dataclass
class Device:
    dev_eui: str
    name: str  # trace segment
    application: str
    counter: ns.FrameCounter = field(default_factory=ns.FrameCounter)
    events: dict[str, Any] = field(default_factory=dict)
    ports: dict[int, _Port | None] = field(default_factory=dict)  # None: nothing traceable
    f_cnt: int | None = None
    last_seen_ns: int = 0
    uplinks: int = 0
    lost: int = 0

    def summary(self) -> dict[str, Any]:
        seen = datetime.fromtimestamp(self.last_seen_ns / 1e9, UTC) if self.last_seen_ns else None
        return {
            "device": self.name,
            "dev_eui": self.dev_eui,
            "application": self.application,
            "f_cnt": self.f_cnt,
            "last_seen": seen.isoformat() if seen else None,
            "uplinks": self.uplinks,
            "lost": self.lost,
            "ports": sorted(self.ports),
        }


class ServerClient(BrokerClient):
    """A ChirpStack MQTT integration: every device event of one application, or of all."""

    def __init__(
        self,
        name: str,
        host: str = "localhost",
        port: int = 1883,
        application_id: str = "",
        client_id: str = "",
        keepalive: int = 60,
        tls: ssl.SSLContext | None = None,
    ) -> None:
        super().__init__(
            name, host, port, [topic_filter(application_id)], client_id, keepalive, tls
        )
        self.application_id = application_id
        self.devices: dict[str, Device] = {}  # dev_eui ->
        self._segments: dict[str, str] = {}  # trace segment -> dev_eui

    def on_message(self, topic: str, payload: Any, received_ns: int) -> None:
        super().on_message(topic, payload, received_ns)
        raw = payload if isinstance(payload, bytes | bytearray) else str(payload).encode()
        try:
            record = ns.parse(topic, bytes(raw))
        except ns.NotJson:
            self._warn_once(
                ("protobuf",),
                "ChirpStack publishes protobuf: set json=true under [integration.mqtt] in "
                "chirpstack.toml",
            )
            return
        except ValueError as e:
            self._warn_once((topic,), "Topic '%s': not traced: %s; warned once", topic, e)
            return
        if record is None:
            return
        try:
            self._trace(record, received_ns)
        except Exception:  # a bug: keep tracing the other devices
            if (topic, "bug") not in self._warned:
                self._warned.add((topic, "bug"))
                logger.exception("[%s] Topic '%s': not traced", self.name, topic)

    # ─── Trace ──────────────────────────────────────────────────────────────

    def _device(self, record: ns.Record) -> Device:
        """The record's device, named on first sight: the sanitized device name, or the
        DevEUI when it has none or another device already holds it."""
        device = self.devices.get(record.dev_eui)
        if device is None:
            name = record.device_name and zelos_sdk.sanitize_name(record.device_name)
            if name and name in self._segments:
                self._warn_once(
                    ("name", record.dev_eui),
                    "Device %s is named '%s' like device %s; traced as '%s'",
                    record.dev_eui,
                    name,
                    self._segments[name],
                    record.dev_eui,
                )
                name = ""
            name = name or zelos_sdk.sanitize_name(record.dev_eui)
            self._segments[name] = record.dev_eui
            device = self.devices[record.dev_eui] = Device(
                record.dev_eui, name, record.application_name or record.application_id
            )
        return device

    def _log(self, device: Device, event: str, fields: tuple[tuple[Any, ...], ...]) -> Any:
        """The device's event, declared on first sight."""
        if event not in device.events:
            device.events[event] = self._add_event(f"{device.name}/{event}", list(fields))
        return device.events[event]

    def _trace(self, record: ns.Record, received_ns: int) -> None:
        device = self._device(record)
        at = record.time_ns
        if at is None:
            self._warn_once(
                ("time",), "ChirpStack events carry no time; traced at their receive time"
            )
            at = received_ns
        if isinstance(record, ns.Uplink):
            self._uplink(device, record, at)
        elif isinstance(record, ns.Join):
            device.counter.clear()
            self._log(device, "join", JOIN_FIELDS).log_at(at, dev_addr=record.dev_addr)
        elif isinstance(record, ns.Status):
            self._log(device, "status", STATUS_FIELDS).log_at(
                at,
                margin=record.margin,
                battery=record.battery_level,
                battery_unavailable=record.battery_unavailable,
                external_power=record.external_power,
            )
        elif isinstance(record, ns.Log):
            self._log(device, "device_log", LOG_FIELDS).log_at(
                at, level=record.level, code=record.code, description=record.description
            )

    def _uplink(self, device: Device, up: ns.Uplink, at: int) -> None:
        last = device.counter.last
        gap, reset = device.counter.update(up.f_cnt)
        if gap:
            logger.info(
                "[%s] %s: %d uplinks lost (fCnt %d -> %d)",
                self.name,
                device.name,
                gap,
                last,
                up.f_cnt,
            )
        if reset:
            logger.info(
                "[%s] %s: frame counter reset (fCnt %d -> %d)",
                self.name,
                device.name,
                last,
                up.f_cnt,
            )
        device.f_cnt, device.last_seen_ns = up.f_cnt, at
        device.uplinks += 1
        device.lost += gap
        self._log(device, "uplink", UPLINK_FIELDS).log_at(
            at,
            f_cnt=up.f_cnt,
            f_port=up.f_port,
            confirmed=up.confirmed,
            fcnt_gap=gap,
            fcnt_reset=reset,
            dr=up.dr,
            adr=up.adr,
            payload=up.data.hex(),
        )
        radio: dict[str, Any] = {"gateways": len(up.gateways), "frequency_hz": up.frequency_hz}
        if best := up.best:
            radio |= {"rssi": best.rssi, "snr": best.snr}
        if up.spreading_factor is not None:
            radio |= {"sf": up.spreading_factor, "bw_khz": (up.bandwidth_hz or 0) // 1000}
        self._log(device, "radio", RADIO_FIELDS).log_at(at, **radio)
        if up.object:
            self._decoded(device, up.f_port, up.object, at)
        else:
            device.ports.setdefault(up.f_port, None)

    def _decoded(self, device: Device, f_port: int, obj: dict[str, Any], at: int) -> None:
        """Decoded fields as `port_<n>`: nested keys joined with `_`, arrays as JSON text.
        The port's first decoded message fixes its fields."""
        values: dict[str, Any] = {}
        for path, value in ns.flatten(obj).items():
            name = "_".join(zelos_sdk.sanitize_name(k, kind="field") for k in path)
            if name in values or name in RESERVED_FIELDS:
                self._warn_once(
                    (device.dev_eui, str(f_port), name),
                    "%s port %d: field '%s' not traced (a duplicate name, or reserved)",
                    device.name,
                    f_port,
                    name,
                )
                continue
            values[name] = value
        port = device.ports.get(f_port)
        if port is None:
            if not values:
                return
            kinds = {n: kind_of(v) for n, v in values.items()}
            event = self._add_event(
                f"{device.name}/port_{f_port}", [(n, DECODED_TYPES[k]) for n, k in kinds.items()]
            )
            port = device.ports[f_port] = _Port(event, kinds)
        row = {}
        for name, value in values.items():
            kind = port.fields.get(name)
            if kind is None:
                self._warn_once(
                    (device.dev_eui, str(f_port), name),
                    "%s port %d: field '%s' was not in the port's first message, which fixes "
                    "its fields; not traced",
                    device.name,
                    f_port,
                    name,
                )
                continue
            try:
                row[name] = coerce(kind, value)
            except ValueError as e:
                self._warn_once(
                    (device.dev_eui, str(f_port), name),
                    "%s port %d: field '%s' not recorded: %s; warned once",
                    device.name,
                    f_port,
                    name,
                    e,
                )
        if row:
            port.event.log_at(at, **row)

    # ─── Introspection ──────────────────────────────────────────────────────

    def status(self) -> dict[str, Any]:
        return {
            **super().status(),
            "application_id": self.application_id,
            "devices": len(self.devices),
        }

    def device_list(self) -> list[dict[str, Any]]:
        return [d.summary() for d in sorted(self.devices.values(), key=lambda d: d.name)]
