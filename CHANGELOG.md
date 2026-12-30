# Changelog

## 0.1.1

### Fixed

- On Windows, Auto-configure connects to a reachable broker; it reported "no answer to MQTT CONNECT" for every one.
- On Windows, Auto-configure reaches a `localhost` broker that listens on IPv4 only, and no longer lists closed localhost ports as timed out.

## 0.1.0

### Added

- Trace LoRaWAN end devices from one or more ChirpStack v4 MQTT integrations (`servers[]`), every application or one per server (`application_id`), with shared settings and per-server defaults under `advanced`.
- Per device, traced under its DevEUI: `uplink` (ChirpStack device name, frame counter, port, gap, data rate, ADR, payload as hex), `radio` (best gateway's RSSI and SNR, gateway count, spreading factor, bandwidth, frequency), `data/<key>` (each key a codec decodes, one series across ports), `join`, `status` and `device_log` events, declared as each first arrives.
- Rows timed by ChirpStack's event time (GNSS time when a gateway has it); each uplink also carries ChirpStack's receive time (`ns_time`), with a warning when the two are more than 30 s apart.
- Lost uplinks logged as they happen; frame counter resets as `device_log` entries.
- TLS per server, the broker's certificate and host name verified against a CA file or the system trust store, and client certificates (ChirpStack's per-application certificates) for mutual TLS.
- `_broker` health event per server: `connected`, `reconnects`, `messages`, `not_traced`.
- `list_devices` and `get_status` actions; Auto-configure (`auto_config`) checks the servers in the form, or finds MQTT brokers on this machine and over mDNS.
- `demo`: a built-in broker with three simulated devices and two gateways; `--file` records to a `.trz`.
