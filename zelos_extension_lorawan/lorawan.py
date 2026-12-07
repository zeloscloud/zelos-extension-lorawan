"""One ChirpStack server traced: its devices' events, each at the time ChirpStack gives it.

Per device, events are declared on first sight under `<device>/`: uplink, radio,
data/<key> (each decoded key), join, status and device_log.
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
    ("device", D.String),
    ("f_cnt", D.UInt32),
    ("f_port", D.UInt8),
    ("confirmed", D.Boolean),
    ("f_cnt_gap", D.UInt32),
    ("f_cnt_gap_offline", D.UInt32),
    ("f_cnt_reset", D.Boolean),
    ("dr", D.UInt8),
    ("adr", D.Boolean),
    ("payload", D.String),
    ("ns_time", D.TimestampNs),
)
#: ChirpStack's drift bound for gateway clocks (`rx_timestamp_max_drift`); it applies none to GNSS.
DRIFT_NS = 30 * 1_000_000_000
RADIO_FIELDS = (
    ("rssi", D.Int16, "dBm"),
    ("snr", D.Float32, "dB"),
    ("gateways", D.UInt8),
    ("spreading_factor", D.UInt8),
    ("bandwidth_hz", D.UInt32, "Hz"),
    ("frequency_hz", D.UInt32, "Hz"),
)
JOIN_FIELDS = (("dev_addr", D.String),)
STATUS_FIELDS = (
    ("margin", D.Int8, "dB"),
    ("battery_level", D.Float32, "%"),
    ("battery_level_unavailable", D.Boolean),
    ("external_power_source", D.Boolean),
)
LOG_FIELDS = (
    ("level", D.String),
    ("code", D.String),
    ("description", D.String),
    ("f_cnt", D.UInt32),
)

#: Trace types of decoded fields: JSON has one number type.
DECODED_TYPES = {"bool": D.Boolean, "float64": D.Float64, "string": D.String}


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
    if kind == "string" and isinstance(value, str):
        return value
    if kind == "string" and isinstance(value, list | dict):  # arrays as JSON text
        return json.dumps(value)
    if kind == "bool" and isinstance(value, bool):
        return value
    if kind == "float64" and isinstance(value, int | float) and not isinstance(value, bool):
        try:
            return float(value)
        except OverflowError:
            pass
    raise ValueError(f"{json.dumps(value)} is not {kind}")


@dataclass
class _Decoded:
    """One decoded key's event (`data/<key>`, field `value`): its type fixed by its first value,
    its name by the first codec key path that sanitized to it."""

    event: Any  # TraceSourceEvent
    kind: str
    path: tuple[str, ...]


@dataclass
class Device:
    dev_eui: str
    segment: str  # trace path segment: the DevEUI, stable across renames and runs
    name: str  # ChirpStack device name, as last seen (the DevEUI when it has none)
    application: str
    counter: ns.FrameCounter = field(default_factory=ns.FrameCounter)
    events: dict[str, Any] = field(default_factory=dict)
    ports: set[int] = field(default_factory=set)
    decoded: dict[str, _Decoded] = field(default_factory=dict)  # key -> its event
    f_cnt: int | None = None
    last_seen_ns: int = 0
    uplinks: int = 0
    lost: int = 0
    missed_offline: int = 0
    connection: int = 0  # the server connection its last uplink or join arrived on

    def summary(self) -> dict[str, Any]:
        seen = datetime.fromtimestamp(self.last_seen_ns / 1e9, UTC) if self.last_seen_ns else None
        return {
            "device": self.name,
            "dev_eui": self.dev_eui,
            "application": self.application,
            "f_cnt": self.f_cnt,
            "last_seen": seen.isoformat() if seen else None,
            "uplinks": self.uplinks,
            "uplinks_lost": self.lost,
            "uplinks_missed_offline": self.missed_offline,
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

    def on_message(self, topic: str, payload: Any, received_ns: int) -> None:
        super().on_message(topic, payload, received_ns)
        raw = payload if isinstance(payload, bytes | bytearray) else str(payload).encode()
        try:
            record = ns.parse(topic, bytes(raw))
            if record is not None:
                self._trace(record, received_ns)
            elif not topic.endswith(tuple(f"/event/{t}" for t in ns.IGNORED)):
                self.not_traced += 1
                self._warn_once(
                    ("unknown", topic.rsplit("/", 1)[-1]), "Topic '%s': not traced", topic
                )
        except ns.NotJson:
            self.not_traced += 1
            self._warn_once(
                ("protobuf",),
                "ChirpStack publishes protobuf: set json=true under [integration.mqtt] in "
                "chirpstack.toml",
            )
        except ValueError as e:
            self.not_traced += 1
            self._warn_once((topic,), "Topic '%s': not traced: %s; warned once", topic, e)
        except Exception:  # a bug, or a value the trace refuses: keep tracing the rest
            self.not_traced += 1
            if (topic, "bug") not in self._warned:
                self._warned.add((topic, "bug"))
                logger.exception("[%s] Topic '%s': not traced", self.name, topic)

    # ─── Trace ──────────────────────────────────────────────────────────────

    def _device(self, record: ns.Record) -> Device:
        """The record's device, traced under its DevEUI; its name follows ChirpStack."""
        device = self.devices.get(record.dev_eui)
        if device is None:
            device = self.devices[record.dev_eui] = Device(
                record.dev_eui,
                zelos_sdk.sanitize_name(record.dev_eui),
                record.device_name or record.dev_eui,
                record.application_name or record.application_id,
            )
        elif record.device_name:
            device.name = record.device_name
        return device

    def _log(self, device: Device, event: str, fields: tuple[tuple[Any, ...], ...]) -> Any:
        """The device's event, declared on first sight."""
        if event not in device.events:
            device.events[event] = self._add_event(f"{device.segment}/{event}", list(fields))
        return device.events[event]

    def _trace(self, record: ns.Record, received_ns: int) -> None:
        device = self._device(record)
        at = record.time_ns
        if at is None:
            self._warn_once(
                ("time",), "ChirpStack events carry no time; traced at their receive time"
            )
            at = received_ns
        elif not -(2**63) <= at < 2**63:
            self._warn_once(
                ("range", device.dev_eui),
                "%s: event time %d ns is out of the trace's range; traced at its receive time",
                device.name,
                at,
            )
            at = received_ns
        if isinstance(record, ns.Uplink):
            self._uplink(device, record, at)
        elif isinstance(record, ns.Join):
            device.counter.clear()
            device.connection = self.connections
            self._log(device, "join", JOIN_FIELDS).log_at(at, dev_addr=record.dev_addr)
        elif isinstance(record, ns.Status):
            status: dict[str, Any] = {
                "margin": record.margin,
                "battery_level_unavailable": record.battery_unavailable,
                "external_power_source": record.external_power,
            }
            if not (record.battery_unavailable or record.external_power):  # else ChirpStack sends 0
                status["battery_level"] = record.battery_level
            self._log(device, "status", STATUS_FIELDS).log_at(at, **status)
        elif isinstance(record, ns.Log):
            row: dict[str, Any] = {
                "level": record.level,
                "code": record.code,
                "description": record.description,
            }
            if record.context.get("f_cnt_up", "").isdigit():  # frame counter codes
                row["f_cnt"] = int(record.context["f_cnt_up"])
            self._log(device, "device_log", LOG_FIELDS).log_at(at, **row)

    def _uplink(self, device: Device, up: ns.Uplink, at: int) -> None:
        last = device.counter.last
        gap, reset = device.counter.update(up.f_cnt)
        # A gap spanning one of our reconnects may be uplinks published while we were away.
        offline = gap if gap and device.connection != self.connections else 0
        gap -= offline
        if gap or offline:
            logger.info(
                "[%s] %s: %d uplink%s %s (fCnt %d -> %d)",
                self.name,
                device.name,
                gap or offline,
                "" if (gap or offline) == 1 else "s",
                "lost" if gap else "missed while disconnected",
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
        device.missed_offline += offline
        device.connection = self.connections
        self._log(device, "uplink", UPLINK_FIELDS).log_at(
            at,
            device=device.name,
            f_cnt=up.f_cnt,
            f_port=up.f_port,
            confirmed=up.confirmed,
            f_cnt_gap=gap,
            f_cnt_gap_offline=offline,
            f_cnt_reset=reset,
            dr=up.dr,
            adr=up.adr,
            payload=up.data.hex(),
            **({"ns_time": up.ns_time_ns} if up.ns_time_ns is not None else {}),
        )
        if up.ns_time_ns is not None and abs(at - up.ns_time_ns) > DRIFT_NS:
            self._warn_once(
                ("drift", device.dev_eui),
                "%s: event time %+.0f s from ChirpStack's receive time (uplink.ns_time): a "
                "gateway clock may be off; rows stay on the event time; warned once",
                device.name,
                (at - up.ns_time_ns) / 1e9,
            )
        radio: dict[str, Any] = {"gateways": len(up.gateways), "frequency_hz": up.frequency_hz}
        if best := up.best:
            radio |= {"rssi": best.rssi, "snr": best.snr}
        if up.spreading_factor is not None:
            radio |= {"spreading_factor": up.spreading_factor, "bandwidth_hz": up.bandwidth_hz}
        self._log(device, "radio", RADIO_FIELDS).log_at(at, **radio)
        device.ports.add(up.f_port)
        if up.object:
            self._decoded(device, up.object, at)

    def _decoded(self, device: Device, obj: dict[str, Any], at: int) -> None:
        """Each decoded key as its own event `data/<key>` (nested keys joined with `_`, arrays
        as JSON text), declared when the key first arrives: a codec may send any subset."""
        for path, value in ns.flatten(obj).items():
            key = "_".join(zelos_sdk.sanitize_name(k, kind="field") for k in path)
            decoded = device.decoded.get(key)
            if decoded is not None and decoded.path != path:  # e.g. `a.b` after `{"a": {"b"}}`
                self._warn_once(
                    ("dup", device.dev_eui, key),
                    "%s: decoded keys %s and %s collide as '%s'; the later one not traced",
                    device.name,
                    ".".join(decoded.path),
                    ".".join(path),
                    key,
                )
                self.not_traced += 1
                continue
            try:
                if decoded is None:
                    kind = kind_of(value)
                    event = self._add_event(
                        f"{device.segment}/data/{key}", [("value", DECODED_TYPES[kind])]
                    )
                    decoded = device.decoded[key] = _Decoded(event, kind, path)
                decoded.event.log_at(at, value=coerce(decoded.kind, value))
            except ValueError as e:  # a type change, or a name the trace refuses
                self._warn_once(
                    ("type", device.dev_eui, key),
                    "%s: decoded '%s' not traced: %s; warned once",
                    device.name,
                    key,
                    e,
                )
                self.not_traced += 1

    # ─── Introspection ──────────────────────────────────────────────────────

    def status(self) -> dict[str, Any]:
        return {
            **super().status(),
            "application_id": self.application_id,
            "devices": len(self.devices),
        }

    def device_list(self) -> list[dict[str, Any]]:
        return [d.summary() for d in sorted(self.devices.values(), key=lambda d: d.name)]
