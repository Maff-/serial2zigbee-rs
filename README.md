# serial2mqtt (Rust)

Rust reimplementation of [vortex314/serial2mqtt](https://github.com/vortex314/serial2mqtt), targeting Linux on Raspberry Pi 4 (`aarch64`) as well as x86_64 Linux/Windows.

## Features

- **Serial & Remote TCP Support**: Connects to local UART/USB devices (`/dev/ttyUSB0`, `/dev/ttyACM0`, etc.) and remote `tcp://host:port` serial servers (IPv4, IPv6, hostnames).
- **Multi-Port**: Concurrent async Tokio task per entry in `serial.ports`.
- **Protocols**: Supports both `jsonObject` (`MQTT-PUB`, `MQTT-SUB`, `MQTT-CONN`, `MQTT-DISC`, `MQTT-UNSUB`) and `jsonArray` (`[cmd, topic, message, qos, retained, crc]`) with optional CRC-16/CCITT-FALSE (`serial.crc: "on"`).
- **MQTT (TCP & TLS)**: Uses `rumqttc` with pure-Rust `rustls` (`ring`) — no `libssl-dev` or `libpaho-mqtt` C dependencies required. Supports `tcp://`, `mqtt://`, `ssl://`, and `mqtts://`, LWT, username/password auth, and auto-reconnect.
- **Serial Watchdog & DTR Control**: `idleTimeout`, `reconnectInterval`, `silentInterval`, `lowerDTROnOpen`, and `lowerDTROnClose` (`never`, `always`, `ifIdle` via Unix `HUPCL`).
- **Local Persistence**: Caches messages matching `mqtt.localPersistenceFilters` in `<localPersistenceDir>/local_persistence.<portShort>` and replays them on serial connect and subscription.
- **OTA Programmer**: Listens on `dst/<host>.<portShort>/serial2mqtt/flash`, writes `programmer.file`, and runs `programmer.exec`.
- **Rotating Logs & Protocol Color Logging**: Matches original rotating log files (`<prefix>0.log`..`5.log` at 2 MB) and ANSI-colored / `S-TX:` / `S-RX:` serial traffic logs.

## CLI Options

```text
serial2mqtt [OPTIONS] [CONFIG_PATH]

Options:
  -f, --config <CONFIG_FILE>  Path to JSON configuration file (default: serial2mqtt.json)
  -m, --mqtt <URI>            Override MQTT broker connection URI
  -v, --verbose <LEVEL>       Override log level (T, D, I, W, E, F, N)
  -l, --log-file <PREFIX>     Override log file prefix
  -h, --help                  Print help
  -V, --version               Print version
```

## Building on Raspberry Pi 4 (`aarch64`)

On the Raspberry Pi (64-bit Raspberry Pi OS / Debian / Ubuntu):

```bash
cargo build --release
```

No `libssl-dev` or `libudev-dev` is required.

## Cross-Compiling for Raspberry Pi 4 (`aarch64`)

On Linux x86_64 with `gcc-aarch64-linux-gnu` installed:

```bash
rustup target add aarch64-unknown-linux-gnu
CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
CC_aarch64_unknown_linux_gnu=aarch64-linux-gnu-gcc \
cargo build --release --target aarch64-unknown-linux-gnu
```
