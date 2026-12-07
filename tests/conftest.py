"""Shared fixtures: free ports, the demo broker, condition waits, log and trace readers.

From zelos-extension-mqtt 0.3.1 tests/conftest.py.
"""

from __future__ import annotations

import asyncio
import logging
import socket
import time
from collections.abc import Callable
from pathlib import Path

import pyarrow as pa
import pytest
import zelos_sdk

from zelos_extension_lorawan import actions
from zelos_extension_lorawan.demo.simulator import DemoServer

ROOT = Path(__file__).parents[1]


def free_port() -> int:
    """A port nothing listens on (bound and released)."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def wait_until(predicate: Callable[[], bool], timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"Condition not met within {timeout}s")
        await asyncio.sleep(0.02)


def problems(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The extension's WARNING and ERROR lines."""
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno >= logging.WARNING and r.name.startswith("zelos_extension_lorawan")
    ]


def ns_list(table: pa.Table | None, column: str) -> list:
    """A column's values; timestamps as integer ns (to_pylist would round them to us)."""
    if table is None:
        return []
    col = table.column(column)
    return (col.cast(pa.int64()) if pa.types.is_timestamp(col.type) else col).to_pylist()


def read_trace(path: Path) -> dict[str, dict[str, list]]:
    """{"<source>/<event>": {field: [values in time order], "time_ns": [...]}} as recorded."""
    out: dict[str, dict[str, list]] = {}
    with zelos_sdk.TraceReader(str(path)) as reader:
        segments = [s.id for s in reader.list_data_segments()]
        span = reader.time_range()
        for source in reader.list_fields():
            for event in source.events:
                key = f"{source.name}/{event.name}"
                fields = [f.path for f in event.fields]
                data = reader.query(
                    data_segment_ids=segments, fields=fields, start=span.start, end=span.end
                ).to_arrow()
                table = pa.ipc.open_stream(data).read_all() if data else None
                columns = {f.name: f"{key}.{f.name}" for f in event.fields} | {"time_ns": "time_ns"}
                out[key] = {name: ns_list(table, column) for name, column in columns.items()}
    return out


@pytest.fixture(scope="module")
def demo_broker() -> DemoServer:
    """The built-in broker and simulator on a free port, publishing every 0.1 s."""
    server = DemoServer(port=free_port(), publish_interval=0.1)
    server.start()
    yield server
    server.stop()


@pytest.fixture(autouse=True)
def no_runner():
    """Actions see no runner unless a test binds one."""
    yield
    actions.set_runner(None)
