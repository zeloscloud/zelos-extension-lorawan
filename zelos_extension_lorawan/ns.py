"""ChirpStack v4 MQTT integration events (JSON) as typed records, and the frame counter.

Standalone: the standard library only, nothing from the extension or the SDK.

ChirpStack's JSON is the protobuf JSON mapping: camelCase keys, enums as names. Some
releases leave out fields at their default (0, false, "", the first enum value), so
absent reads as the default.

Every record is timed by the event's `time`, as ChirpStack's other integrations show it:
GNSS time when a gateway that heard the uplink has it (unchecked by ChirpStack), else a gateway
clock within its drift limit, else ChirpStack's clock, which some log events always use.
"""

from __future__ import annotations

import base64
import json
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

#: `application/{application_id}/device/{dev_eui}/event/{type}`
TOPIC = re.compile(r"application/([^/]+)/device/([^/]+)/event/([^/]+)")
#: Event types published but not traced: downlink (n)acks, geolocation, integrations.
IGNORED = frozenset({"ack", "txack", "location", "integration"})
#: Enum values by number, for a mapping that writes numbers instead of names.
LOG_LEVELS = ("INFO", "WARNING", "ERROR")
LOG_CODES = (
    "UNKNOWN",
    "DOWNLINK_PAYLOAD_SIZE",
    "UPLINK_CODEC",
    "DOWNLINK_CODEC",
    "OTAA",
    "UPLINK_F_CNT_RESET",
    "UPLINK_MIC",
    "UPLINK_F_CNT_RETRANSMISSION",
    "DOWNLINK_GATEWAY",
    "RELAY_NEW_END_DEVICE",
    "F_CNT_DOWN",
    "EXPIRED",
)

_RFC3339 = re.compile(r"(\d{4}-\d\d-\d\d)[Tt ](\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?([Zz]|[+-]\d\d:\d\d)")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class NotJson(ValueError):
    """The payload is not JSON: ChirpStack publishes protobuf (`json=false`)."""


@dataclass(frozen=True)
class Gateway:
    """One gateway's reception of an uplink (`rxInfo[]`)."""

    gateway_id: str
    rssi: int
    snr: float


@dataclass(frozen=True)
class Event:
    """Fields every traced event carries. `time_ns` is None when the event has no time."""

    application_id: str
    dev_eui: str
    device_name: str
    application_name: str
    time_ns: int | None


@dataclass(frozen=True)
class Uplink(Event):
    dev_addr: str = ""
    f_cnt: int = 0
    f_port: int = 0
    confirmed: bool = False
    dr: int = 0
    adr: bool = False
    data: bytes = b""
    #: Codec output; None without a codec in the device profile.
    object: dict[str, Any] | None = None
    gateways: tuple[Gateway, ...] = ()
    frequency_hz: int = 0
    #: LoRa modulation; None for FSK and LR-FHSS.
    bandwidth_hz: int | None = None
    spreading_factor: int | None = None
    #: ChirpStack's receive time: the earliest gateway `nsTime`.
    ns_time_ns: int | None = None

    @property
    def best(self) -> Gateway | None:
        """The gateway with the highest SNR, then RSSI."""
        return best_gateway(self.gateways)


@dataclass(frozen=True)
class Join(Event):
    dev_addr: str = ""


@dataclass(frozen=True)
class Status(Event):
    margin: int = 0
    external_power: bool = False
    battery_unavailable: bool = False
    battery_level: float = 0.0


@dataclass(frozen=True)
class Log(Event):
    level: str = "INFO"
    code: str = "UNKNOWN"
    description: str = ""
    context: dict[str, str] = field(default_factory=dict)


Record = Uplink | Join | Status | Log


def time_ns(text: str) -> int:
    """RFC 3339 to integer ns since the epoch, keeping all nine fraction digits."""
    m = _RFC3339.fullmatch(text.strip())
    if not m:
        raise ValueError(f"{text!r} is not an RFC 3339 time")
    date, clock, fraction, offset = m.groups()
    offset = "+00:00" if offset in "Zz" else offset
    seconds = (datetime.fromisoformat(f"{date}T{clock}{offset}") - _EPOCH) // timedelta(seconds=1)
    return seconds * 1_000_000_000 + int((fraction or "").ljust(9, "0"))


def best_gateway(gateways: tuple[Gateway, ...]) -> Gateway | None:
    return max(gateways, key=lambda g: (g.snr, g.rssi), default=None)


def parse(topic: str, payload: bytes) -> Record | None:
    """One MQTT integration message as a record; None for a topic or event type not traced.

    Raises:
        NotJson: The payload is not JSON (protobuf encoding)
        ValueError: JSON that is not an object, or a field of the wrong type
    """
    m = TOPIC.fullmatch(topic)
    if not m or m[3] in IGNORED or m[3] not in _PARSERS:
        return None
    try:
        body = json.loads(payload)
    except ValueError as e:  # UnicodeDecodeError included
        raise NotJson("the payload is not JSON") from e
    if not isinstance(body, dict):
        raise ValueError("the payload is not a JSON object")
    info = _obj(body, "deviceInfo")
    base = {
        "application_id": m[1],
        "dev_eui": m[2],
        "device_name": _get(info, "deviceName", str, ""),
        "application_name": _get(info, "applicationName", str, ""),
        "time_ns": _time(body, "time"),
    }
    return _PARSERS[m[3]](body, base)


def _uplink(body: dict[str, Any], base: dict[str, Any]) -> Uplink:
    gateways = tuple(
        Gateway(
            gateway_id=_get(rx, "gatewayId", str, ""),
            rssi=_get(rx, "rssi", int, 0),
            snr=_get(rx, "snr", float, 0.0),
        )
        for rx in _get(body, "rxInfo", list, [])
        if isinstance(rx, dict)
    )
    rx_info = [rx for rx in _get(body, "rxInfo", list, []) if isinstance(rx, dict)]
    ns_times = [t for rx in rx_info if (t := _aux_time(rx, "nsTime")) is not None]
    tx = _obj(body, "txInfo")
    lora = _obj(_obj(tx, "modulation"), "lora")
    obj = body.get("object")
    try:
        data = base64.b64decode(_get(body, "data", str, ""), validate=True)
    except ValueError as e:
        raise ValueError(f"data is not base64: {e}") from e
    return Uplink(
        **base,
        dev_addr=_get(body, "devAddr", str, ""),
        f_cnt=_get(body, "fCnt", int, 0),
        f_port=_get(body, "fPort", int, 0),
        confirmed=_get(body, "confirmed", bool, False),
        dr=_get(body, "dr", int, 0),
        adr=_get(body, "adr", bool, False),
        data=data,
        object=obj if isinstance(obj, dict) else None,
        gateways=gateways,
        frequency_hz=_get(tx, "frequency", int, 0),
        bandwidth_hz=_get(lora, "bandwidth", int, 0) if lora else None,
        spreading_factor=_get(lora, "spreadingFactor", int, 0) if lora else None,
        ns_time_ns=min(ns_times, default=None),
    )


def _join(body: dict[str, Any], base: dict[str, Any]) -> Join:
    return Join(**base, dev_addr=_get(body, "devAddr", str, ""))


def _status(body: dict[str, Any], base: dict[str, Any]) -> Status:
    return Status(
        **base,
        margin=_get(body, "margin", int, 0),
        external_power=_get(body, "externalPowerSource", bool, False),
        battery_unavailable=_get(body, "batteryLevelUnavailable", bool, False),
        battery_level=_get(body, "batteryLevel", float, 0.0),
    )


def _log(body: dict[str, Any], base: dict[str, Any]) -> Log:
    context = _obj(body, "context")
    return Log(
        **base,
        level=_enum(body, "level", LOG_LEVELS),
        code=_enum(body, "code", LOG_CODES),
        description=_get(body, "description", str, ""),
        context={str(k): str(v) for k, v in context.items()},
    )


_PARSERS = {"up": _uplink, "join": _join, "status": _status, "log": _log}


def _get(obj: dict[str, Any], key: str, kind: type, default: Any) -> Any:
    """`obj[key]` as `kind`; `default` when absent or null. The JSON mapping may write
    integers as strings."""
    value = obj.get(key)
    if value is None:
        return default
    if kind is int and isinstance(value, str) and value.lstrip("-").isdigit():
        return int(value)
    if kind is float and isinstance(value, int) and not isinstance(value, bool):
        return float(value)
    if not isinstance(value, kind) or (kind is not bool and isinstance(value, bool)):
        raise ValueError(f"{key}: {value!r} is not {kind.__name__}")
    return value


def _obj(obj: dict[str, Any], key: str) -> dict[str, Any]:
    return _get(obj, key, dict, {})


def _time(obj: dict[str, Any], key: str) -> int | None:
    text = _get(obj, key, str, "")
    return time_ns(text) if text else None


def _aux_time(obj: dict[str, Any], key: str) -> int | None:
    """An auxiliary time: None when absent, malformed or past int64 ns, never failing the record."""
    try:
        t = _time(obj, key)
    except ValueError:
        return None
    return t if t is not None and -(2**63) <= t < 2**63 else None


def _enum(obj: dict[str, Any], key: str, names: tuple[str, ...]) -> str:
    value = obj.get(key)
    if value is None:
        return names[0]
    if isinstance(value, int) and not isinstance(value, bool):
        return names[value] if 0 <= value < len(names) else str(value)
    return str(value)


class FrameCounter:
    """One device's uplink frame counter: frames lost between uplinks, and resets."""

    def __init__(self) -> None:
        self.last: int | None = None

    def update(self, f_cnt: int) -> tuple[int, bool]:
        """(uplinks lost before this one, whether the counter went backwards)."""
        last, self.last = self.last, f_cnt
        if last is None or f_cnt == last:  # first uplink seen, or a repeat
            return 0, False
        if f_cnt < last:
            return 0, True
        return f_cnt - last - 1, False

    def clear(self) -> None:
        """A join restarts the counter at 0: uplinks before the next one seen were lost."""
        self.last = -1


def flatten(obj: dict[str, Any]) -> dict[tuple[str, ...], Any]:
    """Leaves of a decoded object by key path; nulls left out, arrays kept whole."""
    leaves: dict[tuple[str, ...], Any] = {}

    def add(path: tuple[str, ...], value: Any) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                add((*path, str(key)), item)
        elif value is not None:
            leaves[path] = value

    add((), obj)
    return leaves
