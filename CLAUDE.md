# CLAUDE.md

## Commands

```bash
just install      # deps + pre-commit hooks
just format       # ruff format + ruff check --fix
just check        # ruff format --check + ruff check
just test         # pytest (integration tests start the real demo broker)
just run          # app mode, reads the Zelos App config
just demo         # built-in broker and ChirpStack simulator
just package      # zelos extensions package . (needs Zelos CLI 0.1.12+ for the [agent] manifest)
```

## Key Files

| Path | Role |
|------|------|
| `main.py` | Click entry point; re-exports `ACTION_PREFIX` |
| `zelos_extension_lorawan/__init__.py` | `ACTION_PREFIX = "LoRaWAN"` - must match `name` in `extension.toml` |
| `zelos_extension_lorawan/constants.py` | `trace_layout()`, `name_error()`, `DEFAULT_PREFIX`, `LOG_SOURCE_NAME`, `HEALTH_EVENT` |
| `zelos_extension_lorawan/ns.py` | ChirpStack JSON -> `Uplink` / `Join` / `Status` / `Log` records, timestamp policy, `FrameCounter`, `flatten`. Standard library only |
| `zelos_extension_lorawan/client.py` | MQTT transport: `BrokerClient` (connection, subscription, reconnect, health) and `MqttRunner` (loop, signals, first contact, action dispatch, shutdown); TLS context; error descriptions |
| `zelos_extension_lorawan/lorawan.py` | `ServerClient(BrokerClient)`: records -> per-device trace events, decoded keys |
| `zelos_extension_lorawan/actions.py` | Free-function action surface + `register_actions()` |
| `zelos_extension_lorawan/autoconfig.py` | `auto_config` sources: the form's servers, localhost 1883/8883, mDNS |
| `zelos_extension_lorawan/cli/app.py` | Config load, `servers[]` / `advanced` resolution, startup validation, `serve()` |
| `zelos_extension_lorawan/demo/simulator.py` | Embedded amqtt broker + ChirpStack device simulator (`DemoServer`) |
| `tests/conftest.py` | Free ports, `demo_broker` fixture, `read_trace` |
| `tests/test_ns.py` | Uplink parse (best gateway, event time, absent defaults), frame counter, protobuf |
| `tests/test_config.py` | Defaults vs schema, manifest names, one-line config errors |
| `tests/test_lorawan.py` | Against the demo broker: events at ChirpStack time, DevEUI paths, gap, decoded keys, status on external power, protobuf and malformed messages; a gap across a reconnect |
| `tests/test_e2e.py` | `main.py demo --file` subprocess: the recorded layout, prefix and cleared |

## Architecture

### Provenance

`client.py`, `autoconfig.py`, `constants.py`, `cli/app.py`, the `DemoServer` thread and `tests/conftest.py` are copied from zelos-extension-mqtt 0.3.1 (a header names the source). Keep transport behavior identical; a transport fix there is a fix here. `ns.py` imports nothing from the extension so it can move to a package unchanged.

### Startup

- `cli/app.serve()` is the only place that starts clients: config -> clients -> `set_runner` -> `register_actions` -> `open_sources(prefix)` -> `zelos_sdk.init(name=ACTION_PREFIX)` -> `client.start` -> `runner.run()`.
- `open_sources` makes the SDK's global source (`prefix`, cleared: `lorawan_log`) before `init()` and installs the trace log handler (INFO+) on its `log` event.
- Startup problems (bad config, TLS files, unreachable server) are one `logger.error` + `sys.exit(1)`.

### Config

- Per server, `""` TLS files inherit `advanced`; the client cert and key as a pair. No user name / password: TLS client certificates only.
- `application_id` empty subscribes `application/+/device/+/event/+`; set, that application only. `/ + #` in it exit.
- Names: typed names are rejected (`name_error`), never rewritten; default = `sanitize_name(host)`, colliding defaults take `_<port>`; duplicates and `log` / `lorawan_log` exit.
- Demo replaces `servers` with one server `demo` on the built-in broker (127.0.0.1:11884); `advanced` still applies.

### Tracing

- `ns.parse` reads the event type and DevEUI from the topic. `ack`, `txack`, `location`, `integration` are ignored. A payload that is not JSON is `NotJson` (protobuf): one WARNING per server naming `json=true`; JSON that is not an object is a `ValueError`.
- Absent JSON fields are their protobuf default: ChirpStack 4.20 writes defaults, the docs' examples and some releases omit them.
- Timestamps: every record = the event's `time` (ChirpStack: `timeSinceGpsEpoch`, else a gateway clock within `rx_timestamp_max_drift`, else its own clock). None: receive time, warned once per server. RFC 3339 parsed with integer arithmetic (all 9 fraction digits).
- Device segment = `sanitize_name(devEui)`: stable across renames and runs. `uplink.device` and `list_devices` carry the ChirpStack device name as last seen (the DevEUI when empty).
- Events are declared on first sight per device. Each decoded key is its own event `data/<key>` (field `value`; kind bool, float64 or string, fixed by its first value; arrays as JSON text), so a codec may send any subset; a value of another type (a string key included) warns once and is not traced (an event cannot gain or change fields once declared).
- `FrameCounter` per device: gap = fcnt - last - 1; equal = repeat; lower = reset; a join restarts it at 0 (uplinks before the next one seen are lost). A gap whose previous uplink or join arrived on an earlier server connection (`connections` counter) goes to `f_cnt_gap_offline` instead (ChirpStack publishes QoS 0; nothing is queued while we are away). Gaps and resets log at INFO. With ChirpStack's default frame counter validation a lower fCnt never arrives as an `up`: the dropped frames come as `log` UPLINK_F_CNT_RESET / UPLINK_F_CNT_RETRANSMISSION (`device_log`); `f_cnt_reset` covers devices with the check skipped.
- Best gateway by SNR (then RSSI), never by `rxInfo` position: the order varies.
- A bug in tracing one message is one `logger.exception` per topic; the other devices keep tracing.

### Actions

- Free functions in `actions.py`, bound via `set_runner`. Optional `server`; omitted = every server.
- `get_status` / `list_devices` read client state on the runner's loop (`run_coro`), so a snapshot never races the loop mutating it. Failures raise.
- `auto_config(config)` is standalone (own `asyncio.run`); the schema's `ui:options.autoconfig` names it.

### Connection and shutdown

As zelos-extension-mqtt 0.3.1: aiomqtt per server, MQTT 3.1.1, clean session, read-only (never publishes). First contact required unless `retry_unreachable_at_start`; drops reconnect with backoff 3 s doubling to 60 s. A refused SUBACK is one ERROR naming the topic filter. Stop cancels every client; disconnects run under `SHUTDOWN_TIMEOUT` (3 s); `_DaemonExecutor` keeps a stalled connect from holding the stop.

### Demo

- `DemoServer` starts publishing once a client subscribes, so the joins at the start are traced. Then one round per interval (1 s): every device uplinks; joins on the first round; status every 10th uplink; the counter logs a WARNING every 12th; the tracker loses fCnt 1, 16, 31, ... All start early so a short run shows every event.
- JSON shaped like ChirpStack 4.20: defaults written, `location: {}`, `regionConfigId`, rxInfo in random order, `time` = the GNSS `gwTime` when gateway 1 hears the uplink, else ~200 ms after `nsTime`.

## Code Style

- ruff, line length 100, google docstrings
- `contextlib.suppress(Exception)` over bare `try/except: pass`
- comments state the constraint, not the code
