"""Demo MQTT broker and ChirpStack device simulator.

Runs an embedded MQTT broker (amqtt) where three devices of application `demo`
publish ChirpStack v4 JSON events: an environment sensor with a codec, a pulse
counter without one, and a tracker that loses about one uplink in 15. Two gateways
hear them, one with GNSS time. Used by demo mode and the tests.
"""

# DemoServer's broker thread from zelos-extension-mqtt 0.3.1 demo/simulator.py.

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
import math
import random
import struct
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import aiomqtt
from amqtt.broker import Broker

logger = logging.getLogger(__name__)

TENANT_ID = "52f14cd4-c6f1-4fbd-8f87-4025e1d49242"
APPLICATION_ID = "7a3e5c1d-2b4f-4e6a-9c8d-1f0e2d3c4b5a"
APPLICATION_NAME = "demo"
#: (gateway id, GNSS time)
GATEWAYS = (("ac1f09fffe0a1b2c", True), ("ac1f09fffe0d3e4f", False))
#: EU868 uplink channels (Hz)
CHANNELS = (868100000, 868300000, 868500000, 867100000, 867300000, 867500000)
#: Data rate -> spreading factor at 125 kHz (EU868 DR0-5)
SPREADING_FACTOR = {0: 12, 1: 11, 2: 10, 3: 9, 4: 8, 5: 7}
GPS_EPOCH_S = 315964800  # 1980-01-06; leap seconds ignored
PROFILE_ID = "6292634d-78aa-4625-ac48-36d6ff103291"


def rfc3339(ns: int, digits: int = 9) -> str:
    """ChirpStack's time format: up to nanoseconds and a +00:00 offset."""
    seconds, frac = divmod(ns, 1_000_000_000)
    fraction = f"{frac:09d}"[:digits]
    return f"{datetime.fromtimestamp(seconds, UTC):%Y-%m-%dT%H:%M:%S}.{fraction}+00:00"


@dataclass
class SimDevice:
    name: str
    dev_eui: str
    dev_addr: str
    profile: str
    f_port: int
    dr: int
    f_cnt: int = 0
    pulses: int = 0

    def info(self) -> dict[str, Any]:
        return {
            "tenantId": TENANT_ID,
            "tenantName": "ChirpStack",
            "applicationId": APPLICATION_ID,
            "applicationName": APPLICATION_NAME,
            "deviceProfileId": PROFILE_ID,
            "deviceProfileName": self.profile,
            "deviceName": self.name,
            "devEui": self.dev_eui,
            "deviceClassEnabled": "CLASS_A",
            "tags": {},
        }


class ChirpStackSimulator:
    """Three devices' events, one round of uplinks per tick.

    The first tick joins every device; status follows every 10th uplink and the
    counter logs a warning every 12th, starting early so a short run shows each event.
    """

    def __init__(self) -> None:
        self.start_time = time.time()
        self.devices = (
            SimDevice("env-sensor-1", "a84041000181c001", "01a2b3c4", "Environment sensor", 2, 5),
            SimDevice("pulse-counter-1", "a84041000181c002", "01a2b3c5", "Pulse counter", 1, 4),
            SimDevice("tracker-1", "a84041000181c003", "01a2b3c6", "GPS tracker", 3, 3),
        )
        self.ticks = 0

    def tick(self) -> list[tuple[SimDevice, str, dict[str, Any]]]:
        """(device, event type, JSON body) for one round."""
        out: list[tuple[SimDevice, str, dict[str, Any]]] = []
        now = time.time_ns()
        for device in self.devices:
            if self.ticks == 0:
                join = self._event(device, now, devAddr=device.dev_addr, regionConfigId="eu868")
                out.append((device, "join", join))
            n = device.f_cnt
            device.f_cnt += 1
            if device.name.startswith("tracker") and n % 15 == 1:
                continue  # lost on air: the counter advances, nothing arrives
            out.append((device, "up", self._uplink(device, n, now)))
            if n % 10 == 0:
                out.append((device, "status", self._status(device, now)))
            if device.name.startswith("pulse") and n % 12 == 1:
                out.append((device, "log", self._log(device, now)))
        self.ticks += 1
        return out

    def _event(self, device: SimDevice, at: int, **fields: Any) -> dict[str, Any]:
        return {
            "deduplicationId": str(uuid.uuid4()),
            "time": rfc3339(at),
            "deviceInfo": device.info(),
            **fields,
        }

    def _uplink(self, device: SimDevice, f_cnt: int, now: int) -> dict[str, Any]:
        t = time.time() - self.start_time
        data, obj = self._payload(device, t)
        # ChirpStack 4: `time` is the GNSS gateway time when one heard the uplink, else its
        # processing time, ~200 ms after the gateways' nsTime. rxInfo order varies.
        air = now - random.randint(180, 320) * 1_000_000  # end of reception at the gateways
        frequency = random.choice(CHANNELS)
        heard_ns = air + random.randint(1000, 3000) * 1000
        event_ns = heard_ns + random.randint(150, 250) * 1_000_000
        rx = []
        for i, (gateway_id, gnss) in enumerate(GATEWAYS):
            if i == 0 and random.random() < 0.2:
                continue  # the far gateway misses some uplinks
            rssi = -104 + 18 * i + random.randint(-4, 4)
            snr = round(-2.0 + 9.0 * i + random.gauss(0, 1.5), 1)
            gateway = {
                "gatewayId": gateway_id,
                "uplinkId": random.randint(1, 2**32 - 1),
                "rssi": rssi,
                "snr": snr,
                "channel": CHANNELS.index(frequency),
                "nsTime": rfc3339(heard_ns + random.randint(0, 200) * 1000),
                "location": {},
                "context": base64.b64encode(random.randbytes(4)).decode(),
                "crcStatus": "CRC_OK",
            }
            if gnss:
                gateway["gwTime"] = rfc3339(air, 6)
                gateway["timeSinceGpsEpoch"] = f"{(air / 1e9) - GPS_EPOCH_S:.3f}s"
                event_ns = air
            rx.append(gateway)
        random.shuffle(rx)
        body = self._event(
            device,
            event_ns,
            devAddr=device.dev_addr,
            adr=True,
            dr=device.dr,
            fCnt=f_cnt,
            fPort=device.f_port,
            confirmed=False,
            data=base64.b64encode(data).decode(),
            rxInfo=rx,
            txInfo={
                "frequency": frequency,
                "modulation": {
                    "lora": {
                        "bandwidth": 125000,
                        "spreadingFactor": SPREADING_FACTOR[device.dr],
                        "codeRate": "CR_4_5",
                    }
                },
            },
        )
        if obj is not None:
            body["object"] = obj
        return body | {"regionConfigId": "eu868"}

    def _payload(self, device: SimDevice, t: float) -> tuple[bytes, dict[str, Any] | None]:
        """The frame payload and, for devices with a codec, what it decodes to."""
        if device.f_port == 2:
            temperature = round(21.0 + 3.0 * math.sin(t * 0.05) + random.gauss(0, 0.2), 2)
            humidity = round(max(20.0, min(95.0, 50.0 - 10.0 * math.sin(t * 0.05))), 1)
            battery = max(0, 98 - int(t / 60))
            data = struct.pack(">hBB", int(temperature * 100), int(humidity * 2), battery)
            return data, {"temperature": temperature, "humidity": humidity, "battery": battery}
        if device.f_port == 1:
            device.pulses += random.randint(3, 9)
            return struct.pack(">I", device.pulses), None
        latitude = round(52.3740 + 0.002 * math.sin(t * 0.02), 6)
        longitude = round(4.8897 + 0.003 * math.cos(t * 0.02), 6)
        moving = math.sin(t * 0.1) > 0
        data = struct.pack(">iiB", int(latitude * 1e6), int(longitude * 1e6), moving)
        return data, {"latitude": latitude, "longitude": longitude, "moving": moving}

    def _status(self, device: SimDevice, now: int) -> dict[str, Any]:
        mains = device.f_port == 1
        return self._event(
            device,
            now,
            margin=random.randint(5, 12),
            externalPowerSource=mains,
            batteryLevelUnavailable=False,
            batteryLevel=0.0 if mains else round(90.0 - (time.time() % 600) / 60, 4),
        )

    def _log(self, device: SimDevice, now: int) -> dict[str, Any]:
        body = self._event(
            device,
            now,
            level="WARNING",
            code="UPLINK_F_CNT_RETRANSMISSION",
            description="Uplink was flagged as re-transmission / frame-counter did not increment",
            context={"deduplication_id": str(uuid.uuid4())},
        )
        del body["deduplicationId"]
        return body


class DemoServer:
    """Combined MQTT broker + ChirpStack simulator for demo and testing.

    Runs an amqtt broker and a publisher that sends simulated device events once a
    client subscribes, so the joins at the start reach it. The publisher connects to
    the broker as a normal MQTT client.
    """

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 11884,
        publish_interval: float = 1.0,
    ) -> None:
        self.host = host
        self.port = port
        self.publish_interval = publish_interval
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._ready = threading.Event()
        self._stop_event: asyncio.Event | None = None
        self._error: Exception | None = None
        self.simulator = ChirpStackSimulator()

    def start(self) -> None:
        """Start broker and publisher in a background thread."""
        # amqtt logs every connection, and its state machine every transition, at INFO
        for name in ("amqtt", "transitions"):
            logging.getLogger(name).setLevel(logging.WARNING)
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout=10.0):
            raise RuntimeError("Demo server failed to start within 10s")
        if self._error is not None:
            raise OSError(
                f"Could not start the demo broker on {self.host}:{self.port} ({self._error}); "
                "one may already be running there"
            )
        logger.info(f"Demo MQTT server ready on {self.host}:{self.port}")

    def _run(self) -> None:
        """Run broker + publisher event loop."""
        # The publisher is an aiomqtt client: a selector loop, as in MqttRunner.run.
        self._loop = asyncio.SelectorEventLoop()
        asyncio.set_event_loop(self._loop)
        self._stop_event = asyncio.Event()

        try:
            self._loop.run_until_complete(self._run_async())
        except Exception:
            logger.exception("Demo server error")
        finally:
            self._loop.close()

    async def _run_async(self) -> None:
        """Start the broker, then run the publisher until stopped."""
        broker_config = {
            "listeners": {
                "default": {
                    "type": "tcp",
                    "bind": f"{self.host}:{self.port}",
                }
            },
            "plugins": {
                "amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True},
            },
        }

        broker = Broker(broker_config)
        try:
            await broker.start()
        except Exception as e:
            self._error = e
            return
        finally:
            self._ready.set()

        try:
            await self._publish_loop(broker)
        finally:
            await broker.shutdown()

    async def _publish_loop(self, broker: Broker) -> None:
        """Once a client subscribes, publish a round of device events every interval."""
        while not broker.subscriptions and not self._stop_event.is_set():
            await asyncio.sleep(0.05)
        async with aiomqtt.Client(self.host, self.port) as client:
            while not self._stop_event.is_set():
                for device, event, body in self.simulator.tick():
                    topic = f"application/{APPLICATION_ID}/device/{device.dev_eui}/event/{event}"
                    await client.publish(topic, json.dumps(body).encode(), qos=0)

                try:
                    await asyncio.wait_for(self._stop_event.wait(), self.publish_interval)
                    break  # Stop event was set
                except TimeoutError:
                    pass  # Continue publishing

    def stop(self) -> None:
        """Stop the demo server."""
        if self._loop and self._stop_event:
            with contextlib.suppress(RuntimeError):  # the loop already ended: start failed
                self._loop.call_soon_threadsafe(self._stop_event.set)
        if self._thread:
            self._thread.join(timeout=5.0)
        logger.info("Demo MQTT server stopped")
