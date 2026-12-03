#!/usr/bin/env python3
"""Zelos LoRaWAN Extension - CLI entry point.

Modes:

1. App mode (default): configuration comes from the Zelos App
2. Demo mode: built-in broker and simulated ChirpStack devices, no network server needed

Examples:
    uv run main.py                          # app mode
    uv run main.py demo                     # built-in broker and simulator
    uv run main.py demo --file run.trz      # ... and record to a .trz file
"""

# From zelos-extension-mqtt 0.3.1 main.py; `--file` is also accepted after `demo`.

from __future__ import annotations

import logging
import time
from pathlib import Path

import rich_click as click

from zelos_extension_lorawan import ACTION_PREFIX as _ACTION_PREFIX
from zelos_extension_lorawan.cli import app as app_mode

#: Re-exported so a packaging-time action inventory - which reads this entry
#: module - sees the same namespace the live registration uses. See the
#: definition in `zelos_extension_lorawan/__init__.py`.
ACTION_PREFIX = _ACTION_PREFIX

# UTC ISO 8601 with ms, matching the SDK's Rust tracing lines in the same log stream
logging.Formatter.converter = time.gmtime
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03dZ %(levelname)5s %(name)s: %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger(__name__)

# aiomqtt logs every packet through paho, and amqtt every connection: only DEBUG
# re-opens them (cli/app.apply_log_level).
for _name in app_mode.CHATTY_LOGGERS:
    logging.getLogger(_name).setLevel(logging.WARNING)


file_option = click.option(
    "--file",
    type=click.Path(path_type=Path),
    default=None,
    is_flag=False,
    flag_value=".",
    help="Record the trace to a .trz file (a UTC-named one when no name is given)",
)


@click.group(invoke_without_command=True)
@click.option("--demo", is_flag=True, help="Run against the built-in broker and simulator")
@file_option
@click.pass_context
def cli(ctx: click.Context, demo: bool, file: Path | None) -> None:
    """Zelos LoRaWAN Extension - trace LoRaWAN devices from a ChirpStack network server.

    Without a subcommand this starts in app mode using the configuration saved
    by the Zelos App. Use --demo or the 'demo' subcommand for the built-in broker
    and simulator.
    """
    if ctx.invoked_subcommand is None:
        app_mode.run_app_mode(demo=demo, trace_file=file)


@cli.command()
@file_option
@click.pass_context
def demo(ctx: click.Context, file: Path | None) -> None:
    """Run against the built-in broker and simulator.

    Starts an MQTT broker on 127.0.0.1:11884 where three simulated devices publish
    ChirpStack events (an environment sensor, a pulse counter, a tracker that loses
    uplinks), then traces it as server `demo`. No network server required.
    """
    app_mode.run_app_mode(demo=True, trace_file=file or ctx.parent.params["file"])


if __name__ == "__main__":
    cli()
