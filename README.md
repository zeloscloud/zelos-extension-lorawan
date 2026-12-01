# Zelos LoRaWAN

A Zelos extension for LoRaWAN. Trace every end device a ChirpStack network server reports over its MQTT integration: uplinks, decoded payloads, radio quality, lost frames, joins, battery status and device logs, each at the time the network saw it.

## Features

- 📡 **Every device**: Each device's events are traced as they arrive, under the device's name
- ⏱️ **Network time**: Uplinks carry the gateway's GNSS time when a gateway has one, else the network server's receive time
- 📉 **Lost uplinks**: Frame counter gaps and resets per device, logged as they happen
- 🔍 **Decoded payloads**: A device profile codec's output becomes one event per device and port; raw payloads are kept as hex
- 📶 **Radio**: RSSI and SNR of the best gateway, gateway count, spreading factor, bandwidth and frequency
- 🔒 **Secure connections**: TLS with server verification and ChirpStack's per-application client certificates
- 🏭 **Multiple servers**: Any number in one extension; one unreachable server never stalls the others
- 🧪 **Demo mode**: Built-in broker with simulated devices for testing without a network server

## Quick Start

From the CLI, on the agent that can reach the network server's MQTT broker:

```bash
zelos extensions install zeloscloud/zelos-extension-lorawan
zelos extensions start zeloscloud.zelos-extension-lorawan \
  --config '{"servers": [{"host": "192.168.1.100"}]}'
```

In the app:

1. **Install** the extension from the Zelos App
2. **Configure** your servers (the MQTT broker ChirpStack publishes to), or press Auto-configure
3. **Start** the extension to begin streaming data
4. **View** your devices in the Zelos App

## Configuration

### Servers

| Setting | Default | Description |
|---------|---------|-------------|
| Name | host | Trace name (`site_a`, `192_168_1_10`); unique |
| Host | `localhost` | Host name or IP address of the MQTT broker ChirpStack publishes to |
| Port | `1883` | `1883` plain, `8883` TLS |
| Application ID | every application | ChirpStack application (its UUID); empty = every application the broker lets this client read |
| Client ID | generated | MQTT client identifier |
| TLS | off | See [Secure connections](#secure-connections) |
| CA File / Client Certificate / Client Key | | Per-server TLS files; empty = Advanced's |

### Advanced

Applies to every server unless the server overrides it.

| Setting | Default | Description |
|---------|---------|-------------|
| `prefix` | `LoRaWAN` | Trace source: `LoRaWAN/site_a/env-sensor-1/uplink`; cleared = one source per server |
| `log_level` | `INFO` | Logging verbosity |
| `retry_unreachable_at_start` | off | Retry a server down at start instead of stopping |
| `keepalive` | `60` | MQTT keepalive (s) |
| `ca_file` | | CA certificate (PEM) for TLS servers; empty = system trust store |
| `cert_file` / `key_file` | | Client certificate and key (PEM) for TLS servers |

Every server must connect at start, or the extension stops with an error naming it and the fix; `retry_unreachable_at_start` instead retries it while the others trace. Once running, a dropped connection is retried with backoff (3 s doubling to 60 s).

### Secure connections

Turn on TLS for a server: the broker's certificate and host name are verified against the CA File (or the system trust store), and a failed check stops the connection; it never falls back to plain MQTT. The extension authenticates with a TLS client certificate and key, such as the per-application certificate ChirpStack issues (see below).

### Auto-configure

The config form's Auto-configure button checks the servers in the form with an MQTT connect, or with none, finds MQTT brokers on this machine (ports 1883 and 8883) and announced over mDNS, and adds them.

## ChirpStack Setup

### JSON events

The extension reads ChirpStack's JSON events. In `chirpstack.toml`:

```toml
[integration]
enabled = ["mqtt"]

[integration.mqtt]
json = true
```

### Client certificates

With a CA certificate and key configured, ChirpStack issues a client certificate per application, its common name the application ID:

```toml
[integration.mqtt.client]
ca_cert = "/etc/chirpstack/certs/ca.pem"
ca_key = "/etc/chirpstack/certs/ca-key.pem"
```

In ChirpStack, open the application's MQTT integration (**Integrations > MQTT**), generate a certificate, and save the certificate and key as PEM files on the agent. On the broker (Mosquitto), require client certificates, use the common name as the user, and let each application read its own events:

```conf
# mosquitto.conf: ChirpStack publishes on the internal listener; agents read on 8883
per_listener_settings true
listener 1883 127.0.0.1
allow_anonymous true
listener 8883
cafile /etc/mosquitto/certs/ca.pem
certfile /etc/mosquitto/certs/server.pem
keyfile /etc/mosquitto/certs/server-key.pem
require_certificate true
use_identity_as_username true
acl_file /etc/mosquitto/acl
```

```conf
# /etc/mosquitto/acl
pattern read application/%u/#
```

Then configure the server: Host, Port `8883`, TLS on, CA File, the application's Client Certificate and Client Key, and Application ID set to that application.

## Trace Layout

With the default prefix, one source carries every server. Each device is named after its ChirpStack device name; a device without one, or whose name another device already has, is named by its DevEUI.

| What | Prefix `LoRaWAN` | Prefix cleared |
|---|---|---|
| Device event | `LoRaWAN/site_a/env-sensor-1/uplink` | `site_a/env-sensor-1/uplink` |
| Server health | `LoRaWAN/site_a/_broker` | `site_a/_broker` |
| Extension logs | `LoRaWAN/log` | `lorawan_log/log` |

| Event | Fields |
|---|---|
| `uplink` | `f_cnt`, `f_port`, `confirmed`, `fcnt_gap` (uplinks this extension did not receive before this one: lost on air, rejected by ChirpStack, or published while the server connection was down), `fcnt_reset`, `dr`, `adr`, `payload` (hex) |
| `radio` | `rssi` (dBm) and `snr` (dB) of the best gateway, `gateways`, `sf`, `bw_khz`, `frequency_hz` |
| `port_<n>` | The codec's decoded fields for port n, nested keys joined with `_` |
| `join` | `dev_addr` |
| `status` | `margin` (dB), `battery` (%), `battery_unavailable`, `external_power` |
| `device_log` | `level`, `code`, `description` |

With ChirpStack's default frame counter validation, a device whose counter resets has its uplinks dropped until the counter passes its old value, and ChirpStack reports them in `device_log` (`UPLINK_F_CNT_RESET`, then `UPLINK_F_CNT_RETRANSMISSION`); `fcnt_reset` records a counter that goes backwards on a device that skips the validation.

Events appear as each device first sends them. Uplink, radio and decoded rows are timed by the best-SNR gateway with GNSS time, else the network server's receive time at the best gateway; joins, status and device logs by the event's time. The first decoded message on a port fixes its fields. A join restarts the device's frame counter; a counter that goes backwards is recorded as a reset. `_broker` records `connected`, `reconnects` and `messages` on connect, on disconnect and every 5 s.

## Actions

| Action | Description |
|--------|-------------|
| `list_devices` | Devices seen: name, DevEUI, application, last frame counter, last seen, uplinks, uplinks lost, ports |
| `get_status` | Connection state, message and device counts |
| `auto_config` | Find servers for the config form |

With several servers, pass `server` to pick one.

```bash
zelos actions execute LoRaWAN/list_devices --params '{"server":"site_a"}'
```

## Development

```bash
just install      # deps + pre-commit hooks
just format       # ruff format + fix
just check        # ruff lint + format check
just test         # pytest
just run          # run app mode locally
just demo         # built-in broker and simulated devices
```

## Links

- [Zelos Documentation](https://docs.zeloscloud.io)
- [SDK Guide](https://docs.zeloscloud.io/sdk)
- [ChirpStack MQTT integration](https://www.chirpstack.io/docs/chirpstack/integrations/mqtt.html)
- [ChirpStack event types](https://www.chirpstack.io/docs/chirpstack/integrations/events.html)
- [GitHub Issues](https://github.com/zeloscloud/zelos-extension-lorawan/issues)

## CLI Usage

The extension includes a command-line interface for running without the Zelos App. No installation required, just use `uv run`:

```bash
uv run main.py                                 # app mode (Zelos App config)
uv run main.py demo                            # built-in broker and simulated devices
uv run main.py demo --file run.trz             # ... and record to a .trz file
```

## Support

For help and support:
- 📖 [Zelos Documentation](https://docs.zeloscloud.io)
- 🐛 [GitHub Issues](https://github.com/zeloscloud/zelos-extension-lorawan/issues)
- 📧 help@zeloscloud.io

## License

MIT License - see [LICENSE](LICENSE) for details.

---

**Built with [Zelos](https://zeloscloud.io)**
