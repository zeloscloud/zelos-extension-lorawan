"""ChirpStack JSON to records, and the frame counter: no broker needed."""

from __future__ import annotations

import copy
import json

import pytest

from zelos_extension_lorawan import ns

TOPIC = "application/17c82e96/device/0101010101010101/event/up"

# ChirpStack's documented uplink (fCnt 0 and adr false left out, as some releases do), heard
# by a GNSS gateway and, better, by one without GNSS listed after it.
UPLINK = {
    "deduplicationId": "3ac7e3c4-4401-4b8d-9386-a5c902f9202d",
    "time": "2022-07-18T09:34:15.775023242+00:00",
    "deviceInfo": {
        "applicationId": "17c82e96",
        "applicationName": "Test application",
        "deviceName": "Test device",
        "devEui": "0101010101010101",
    },
    "devAddr": "00189440",
    "dr": 1,
    "fPort": 1,
    "data": "qg==",
    "rxInfo": [
        {
            "gatewayId": "gnss",
            "rssi": -100,
            "snr": 2.5,
            "gwTime": "2022-07-18T09:34:15.500000+00:00",
            "nsTime": "2022-07-18T09:34:15.600000001Z",
        },
        {"gatewayId": "best", "rssi": -36, "snr": 10.5, "nsTime": "2022-07-18T09:34:15.7Z"},
    ],
    "txInfo": {
        "frequency": 867100000,
        "modulation": {"lora": {"bandwidth": 125000, "spreadingFactor": 11, "codeRate": "CR_4_5"}},
    },
}
S = 1658136855 * 1_000_000_000  # 2022-07-18T09:34:15Z


def parse(body: dict, topic: str = TOPIC) -> ns.Record | None:
    return ns.parse(topic, json.dumps(body).encode())


def test_uplink_best_gateway_timestamp_and_defaults():
    up = parse(UPLINK)
    assert isinstance(up, ns.Uplink)
    assert (up.dev_eui, up.device_name, up.f_cnt, up.adr, up.confirmed) == (
        "0101010101010101",
        "Test device",
        0,
        False,
        False,
    )
    assert (up.data, up.f_port, up.dr, up.bandwidth_hz, up.spreading_factor) == (
        b"\xaa",
        1,
        1,
        125000,
        11,
    )
    assert up.best.gateway_id == "best"
    # GNSS time wins even from the weaker gateway; then the best gateway's NS time; then `time`.
    assert up.time_ns == S + 500_000_000
    no_gnss = copy.deepcopy(UPLINK)
    del no_gnss["rxInfo"][0]["gwTime"]
    assert parse(no_gnss).time_ns == S + 700_000_000
    for rx in no_gnss["rxInfo"]:
        del rx["nsTime"]
    assert parse(no_gnss).time_ns == S + 775_023_242
    del no_gnss["time"]
    assert parse(no_gnss).time_ns is None


def test_frame_counter_gap_repeat_reset_and_join():
    counter = ns.FrameCounter()
    assert [counter.update(n) for n in (5, 6, 9, 9, 2)] == [
        (0, False),
        (0, False),
        (2, False),
        (0, False),
        (0, True),
    ]
    counter.clear()
    assert counter.update(0) == (0, False)


def test_protobuf_payloads_raise_and_other_events_are_ignored():
    with pytest.raises(ns.NotJson):
        ns.parse(TOPIC, b"\n$3ac7e3c4\x12\x0c\x08\xb7\xe5")
    assert ns.parse(TOPIC.replace("/up", "/txack"), b"\x08\x01") is None
    assert parse({"devAddr": "x"}, "other/topic") is None
