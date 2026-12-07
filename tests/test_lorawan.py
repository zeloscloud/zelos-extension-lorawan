"""A server end to end against the in-process demo broker, recorded and read back."""

from __future__ import annotations

import asyncio
import contextlib
import json

import aiomqtt
import pytest
import zelos_sdk

from zelos_extension_lorawan import actions
from zelos_extension_lorawan.client import MqttRunner
from zelos_extension_lorawan.lorawan import ServerClient, coerce

from .conftest import problems, read_trace, wait_until

APP = "test-app"
DEV_EUI, TWIN = "0101010101010101", "0202020202020202"
BASE = f"application/{APP}/device/{DEV_EUI}/event"
S = 1658136855 * 1_000_000_000  # 2022-07-18T09:34:15Z, long before the receive time
INFO = {"deviceName": "Test device", "devEui": "0101010101010101", "applicationName": "Test"}


def at(ms: int) -> str:
    return f"2022-07-18T09:34:15.{ms:03d}Z"


def uplink(f_cnt: int, ms: int, obj: dict | None = None) -> dict:
    """Heard by a GNSS gateway at `ms` and, better, by one without GNSS 100 ms later."""
    body = {
        "time": at(ms + 200),
        "deviceInfo": INFO,
        "fCnt": f_cnt,
        "fPort": 2,
        "data": "AQI=",
        "rxInfo": [
            {
                "gatewayId": "g1",
                "rssi": -110,
                "snr": -3.0,
                "gwTime": at(ms),
                "timeSinceGpsEpoch": "1.0s",
                "nsTime": at(ms),
            },
            {"gatewayId": "g2", "rssi": -60, "snr": 9.5, "nsTime": at(ms + 100)},
        ],
        "txInfo": {
            "frequency": 868100000,
            "modulation": {"lora": {"bandwidth": 125000, "spreadingFactor": 7}},
        },
    }
    return body | ({"object": obj} if obj else {})


@contextlib.asynccontextmanager
async def running(*clients: ServerClient, prefix: str):
    """Clients on the prefix's layout, run on this test's loop until the block ends."""
    shared = zelos_sdk.TraceSource(prefix) if prefix else None
    for c in clients:
        c.start(shared)
    runner = MqttRunner(clients)
    task = asyncio.create_task(runner._run_async())
    try:
        await wait_until(lambda: all(c.connected for c in clients) or task.done())
        yield runner
    finally:
        runner.stop()
        await asyncio.wait_for(task, 10.0)


async def test_events_trace_at_chirpstack_time(tmp_path, demo_broker, caplog):
    """Join, uplinks (one lost between them), radio and decoded fields, each at the time
    ChirpStack gives it; protobuf payloads and colliding decoded keys warn once; devices are
    traced under their DevEUI, so two with the same name stay apart."""
    ns_client = ServerClient("ns", "127.0.0.1", demo_broker.port, application_id=APP)
    messages = [
        ("join", {"time": at(0), "deviceInfo": INFO, "devAddr": "00189440"}),
        ("up", uplink(0, 100, {"temperature": 21.5, "probe": {"ok": True}})),
        ("up", b"\n$3ac7e3c4\x12\x0c\x08\xb7\xe5"),
        ("up", b"[" * 200_000),  # JSON nested past the recursion limit: not traced, no stop
        (  # `probe_ok` sanitizes to the name `probe.ok` took an uplink earlier: not traced
            "up",
            uplink(
                2, 300, {"temperature": 22.0, "probe": {"ok": False}, "probe_ok": 0, "extra": 1}
            ),
        ),
        ("up", b"\n$3ac7e3c4\x12\x0c\x08\xb7\xe6"),
        ("join", {"time": at(400), "deviceInfo": INFO, "devAddr": "00189441"}, TWIN),
        # A GNSS clock an hour ahead (chirpstack#732): kept, warned against ChirpStack's time.
        ("up", uplink(0, 500) | {"time": "2022-07-18T10:34:15.700Z"}, TWIN),
        ("up", uplink(1, 600) | {"time": "9999-12-31T00:00:00Z"}, TWIN),  # past int64 ns
        (
            "status",
            {"time": at(450), "deviceInfo": INFO, "margin": 7, "externalPowerSource": True},
        ),
    ]
    trace = tmp_path / "ns.trz"
    with zelos_sdk.TraceWriter(str(trace)):
        async with running(ns_client, prefix="LoRaWAN") as runner:
            actions.set_runner(runner)
            async with aiomqtt.Client("127.0.0.1", demo_broker.port) as pub:
                for event, body, *eui in messages:
                    payload = body if isinstance(body, bytes) else json.dumps(body)
                    topic = f"{BASE}/{event}".replace(DEV_EUI, eui[0]) if eui else f"{BASE}/{event}"
                    await pub.publish(topic, payload, qos=1)
            await wait_until(lambda: ns_client.messages >= len(messages))
            listed = await asyncio.to_thread(actions.list_devices)
    recorded = read_trace(trace)
    dev = f"LoRaWAN/ns/{DEV_EUI}"
    assert recorded[f"{dev}/join"] == {"dev_addr": ["00189440"], "time_ns": [S]}
    assert recorded[f"LoRaWAN/ns/{TWIN}/join"]["dev_addr"] == ["00189441"]
    assert recorded[f"{dev}/status"] == {  # ChirpStack sends battery 0 on external power
        "margin": [7],
        "battery_level": [None],
        "battery_level_unavailable": [False],
        "external_power_source": [True],
        "time_ns": [S + 450_000_000],
    }
    up = recorded[f"{dev}/uplink"]
    assert (up["f_cnt"], up["f_cnt_gap"], up["payload"]) == ([0, 2], [0, 1], ["0102", "0102"])
    assert up["device"] == ["Test device", "Test device"]
    assert up["time_ns"] == [S + 300_000_000, S + 500_000_000]  # ChirpStack's event time
    assert up["ns_time"] == [S + 100_000_000, S + 300_000_000]  # its earliest receive time
    twin = recorded[f"LoRaWAN/ns/{TWIN}/uplink"]
    assert (
        twin["time_ns"][0] == S + 3600_700_000_000 and twin["time_ns"][1] > twin["time_ns"][0]
    )  # received now
    radio = recorded[f"{dev}/radio"]
    assert (radio["rssi"], radio["snr"], radio["gateways"]) == ([-60, -60], [9.5, 9.5], [2, 2])
    assert (radio["spreading_factor"], radio["bandwidth_hz"], radio["frequency_hz"]) == (
        [7, 7],
        [125000, 125000],
        [868100000] * 2,
    )
    # One event per decoded key, declared when the key first arrives.
    assert recorded[f"{dev}/data/temperature"]["value"] == [21.5, 22.0]
    assert recorded[f"{dev}/data/probe_ok"]["value"] == [True, False]
    assert recorded[f"{dev}/data/extra"] == {"value": [1.0], "time_ns": [S + 500_000_000]}
    assert problems(caplog) == [
        "[ns] ChirpStack publishes protobuf: set json=true under [integration.mqtt] in "
        "chirpstack.toml",
        f"[ns] Topic '{BASE}/up': not traced",
        "[ns] Test device: decoded keys probe.ok and probe_ok collide as 'probe_ok'; the later "
        "one not traced",
        "[ns] Test device: event time +3600 s from ChirpStack's receive time (uplink.ns_time): "
        "a gateway clock may be off; rows stay on the event time; warned once",
        "[ns] Test device: event time 253402214400000000000 ns is out of the trace's range; "
        "traced at its receive time",
    ]
    assert ns_client.not_traced == 4  # 2 protobuf, the nested JSON, the colliding key
    [server] = listed["servers"]
    devices = {d["dev_eui"]: d for d in server["devices"]}
    assert devices[TWIN]["device"] == "Test device"
    assert devices[DEV_EUI] | {"last_seen": None} == {
        "device": "Test device",
        "dev_eui": "0101010101010101",
        "application": "Test",
        "f_cnt": 2,
        "last_seen": None,
        "uplinks": 2,
        "uplinks_lost": 1,
        "uplinks_missed_offline": 0,
        "ports": [2],
    }


async def test_gap_across_a_reconnect_is_offline(tmp_path, demo_broker):
    """A gap spanning one of our reconnects is uplinks missed while disconnected, not loss."""
    client = ServerClient("rc", "127.0.0.1", demo_broker.port, application_id=APP)
    trace = tmp_path / "reconnect.trz"
    with zelos_sdk.TraceWriter(str(trace)):
        async with (
            running(client, prefix="LoRaWAN"),
            aiomqtt.Client("127.0.0.1", demo_broker.port) as pub,
        ):
            await pub.publish(f"{BASE}/up", json.dumps(uplink(0, 100)), qos=1)
            await wait_until(lambda: client.messages >= 1)
            client.connections += 1  # as after a reconnect
            await pub.publish(f"{BASE}/up", json.dumps(uplink(3, 300)), qos=1)
            await wait_until(lambda: client.messages >= 2)
    up = read_trace(trace)[f"LoRaWAN/rc/{DEV_EUI}/uplink"]
    assert (up["f_cnt_gap"], up["f_cnt_gap_offline"]) == ([0, 0], [0, 2])
    assert client.devices[DEV_EUI].summary()["uplinks_missed_offline"] == 2


def test_a_string_key_refuses_numbers_and_bools():
    """A decoded key's first value fixes its type; arrays stay JSON text."""
    assert coerce("string", [1, 2]) == "[1, 2]"
    for value in (5, True):
        with pytest.raises(ValueError):
            coerce("string", value)
