"""A server end to end against the in-process demo broker, recorded and read back."""

from __future__ import annotations

import asyncio
import contextlib
import json

import aiomqtt
import zelos_sdk

from zelos_extension_lorawan import actions
from zelos_extension_lorawan.client import MqttRunner
from zelos_extension_lorawan.lorawan import ServerClient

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
            {"gatewayId": "g1", "rssi": -110, "snr": -3.0, "gwTime": at(ms), "nsTime": at(ms)},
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
    ChirpStack gives it; protobuf payloads warn once; a second device with the same name is
    traced under its DevEUI. The demo's own application is not subscribed, so its traffic
    stays out."""
    ns_client = ServerClient("ns", "127.0.0.1", demo_broker.port, application_id=APP)
    messages = [
        ("join", {"time": at(0), "deviceInfo": INFO, "devAddr": "00189440"}),
        ("up", uplink(0, 100, {"temperature": 21.5, "probe": {"ok": True}})),
        ("up", b"\n$3ac7e3c4\x12\x0c\x08\xb7\xe5"),
        ("up", uplink(2, 300, {"temperature": 22.0, "probe": {"ok": False}, "extra": 1})),
        ("up", b"\n$3ac7e3c4\x12\x0c\x08\xb7\xe6"),
        ("join", {"time": at(400), "deviceInfo": INFO, "devAddr": "00189441"}, TWIN),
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
    dev = "LoRaWAN/ns/Test device"
    assert recorded[f"{dev}/join"] == {"dev_addr": ["00189440"], "time_ns": [S]}
    assert recorded[f"LoRaWAN/ns/{TWIN}/join"]["dev_addr"] == ["00189441"]
    up = recorded[f"{dev}/uplink"]
    assert (up["f_cnt"], up["fcnt_gap"], up["payload"]) == ([0, 2], [0, 1], ["0102", "0102"])
    assert up["time_ns"] == [S + 100_000_000, S + 300_000_000]  # the GNSS gateway's time
    radio = recorded[f"{dev}/radio"]
    assert (radio["rssi"], radio["snr"], radio["gateways"]) == ([-60, -60], [9.5, 9.5], [2, 2])
    assert (radio["sf"], radio["bw_khz"], radio["frequency_hz"]) == (
        [7, 7],
        [125, 125],
        [868100000] * 2,
    )
    port = recorded[f"{dev}/port_2"]
    assert (port["temperature"], port["probe_ok"]) == ([21.5, 22.0], [True, False])
    assert "extra" not in port
    assert problems(caplog) == [
        "[ns] ChirpStack publishes protobuf: set json=true under [integration.mqtt] in "
        "chirpstack.toml",
        "[ns] Test device port 2: field 'extra' was not in the port's first message, which "
        "fixes its fields; not traced",
        f"[ns] Device {TWIN} is named 'Test device' like device {DEV_EUI}; traced as '{TWIN}'",
    ]
    [server] = listed["servers"]
    devices = {d["dev_eui"]: d for d in server["devices"]}
    assert devices[TWIN]["device"] == TWIN
    assert devices[DEV_EUI] | {"last_seen": None} == {
        "device": "Test device",
        "dev_eui": "0101010101010101",
        "application": "Test",
        "f_cnt": 2,
        "last_seen": None,
        "uplinks": 2,
        "lost": 1,
        "ports": [2],
    }
