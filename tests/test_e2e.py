"""The extension as the agent runs it: main.py demo, a saved config, a signal; the trace read
back."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time

import pytest

from .conftest import ROOT, free_port, read_trace

ENV, PULSE, TRACKER = "a84041000181c001", "a84041000181c002", "a84041000181c003"  # DevEUIs
DEVICES = {
    ENV: (
        "join",
        "uplink",
        "radio",
        "status",
        *(f"data/{k}" for k in ("temperature", "humidity", "battery")),
    ),
    PULSE: ("join", "uplink", "radio", "status", "device_log"),
    TRACKER: (
        "join",
        "uplink",
        "radio",
        "status",
        *(f"data/{k}" for k in ("latitude", "longitude", "moving")),
    ),
}
EVENTS = ("_broker", *(f"{d}/{e}" for d, events in DEVICES.items() for e in events))


def run_demo(tmp_path, config: dict, stop=signal.SIGTERM, seconds=5.0):
    """`main.py demo --file run.trz` with a saved config, stopped by `stop`; (output, trace)."""
    (tmp_path / "config.json").write_text(json.dumps(config))
    trace = tmp_path / "run.trz"
    env = {
        **os.environ,
        "ZELOS_CONFIG_PATH": str(tmp_path / "config.json"),
        # Nothing listens: the extension must run and record without an agent.
        "ZELOS_AGENT_URL": f"http://127.0.0.1:{free_port()}",
    }
    proc = subprocess.Popen(
        [sys.executable, "main.py", "demo", "--file", str(trace)],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    time.sleep(seconds)
    started = time.monotonic()
    proc.send_signal(stop)
    output, _ = proc.communicate(timeout=10)
    assert proc.returncode == 0, output
    assert time.monotonic() - started < 3.0, output
    return output, read_trace(trace)


@pytest.mark.parametrize(
    ("prefix", "stop", "expected"),
    [
        ("LoRaWAN", signal.SIGTERM, {"LoRaWAN/log", *(f"LoRaWAN/demo/{e}" for e in EVENTS)}),
        ("", signal.SIGINT, {"lorawan_log/log", *(f"demo/{e}" for e in EVENTS)}),
    ],
)
def test_demo_records_the_trace_layout(tmp_path, prefix, stop, expected):
    """Every device's events beside the health event and the logs; the tracker's lost
    uplink shows as a gap; a clean log."""
    output, recorded = run_demo(tmp_path, {"advanced": {"prefix": prefix}}, stop)
    assert set(recorded) == expected
    base = "LoRaWAN/demo" if prefix else "demo"
    assert 1 in recorded[f"{base}/{TRACKER}/uplink"]["f_cnt_gap"]
    assert "tracker-1: 1 uplink lost (fCnt 0 -> 2)" in output
    assert [line for line in output.splitlines() if " WARN" in line or " ERROR" in line] == []
