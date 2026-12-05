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

## Configuration

`serial2mqtt` reads a JSON configuration file (`serial2mqtt.json` by default, or the path passed via `-f` / `--config` or positional `CONFIG_PATH`). All sections and fields are optional and fall back to their defaults if omitted.

### `serial`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `ports` | `string[]` | `["/dev/ttyUSB0"]` | Serial devices (e.g. `/dev/ttyUSB0`, `/dev/ttyACM0`, `COM3`) or remote TCP serial endpoints (`tcp://host:port`). One concurrent bridge task is spawned per entry. |
| `baudrate` | `number` | `115200` | Serial port baud rate in bps. |
| `protocol` | `string` | `"jsonObject"` | Serial framing protocol: `"jsonObject"` or `"jsonArray"`. |
| `crc` | `string` | `"off"` | Enable or disable CRC-16/CCITT-FALSE checksums on `jsonArray` messages: `"on"` or `"off"`. |
| `reconnectInterval` | `number` | `5000` | Delay in milliseconds before reopening a disconnected or failed serial port. `0` disables automatic reconnection. |
| `idleTimeout` | `number` | `5000` | Watchdog timeout in milliseconds; closes and reconnects the serial port if no data is received within this period. `0` disables the timeout. |
| `silentInterval` | `number` | `0` | Delay in milliseconds after opening the serial port before starting normal traffic. `0` disables the delay. |
| `lowerDTROnOpen` | `string` | `"never"` | Whether to lower DTR when opening the serial port: `"never"` or `"always"`. |
| `lowerDTROnClose` | `string` | `"never"` | Whether to lower DTR (via Unix `HUPCL`) when closing the serial port: `"never"`, `"always"`, or `"ifIdle"` (only on `idleTimeout`). |

### `mqtt`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `connection` | `string` | `"tcp://test.mosquitto.org:1883"` | Broker URI (`tcp://`, `mqtt://`, `ssl://`, or `mqtts://`; defaults to `tcp://` and port `1883`, or `8883` for TLS). Overridden by `-m` / `--mqtt`. |
| `keepAliveInterval` | `number` | `5` | MQTT keep-alive interval in seconds (minimum `1`). |
| `willTopic` | `string \| null` | `null` | Last Will and Testament (LWT) topic. When `null` or empty, defaults to `src/<host>.<portShort>/serial2mqtt/alive`. |
| `willMessage` | `string` | `"false"` | LWT payload published on unexpected disconnect. |
| `willQos` | `number` | `0` | LWT QoS level (`0`, `1`, or `2`). |
| `willRetained` | `boolean` | `false` | Whether the LWT message is retained by the broker. |
| `clientId` | `string \| null` | `null` | MQTT client ID. When `null` or empty, defaults to `<host>.<portShort><pid>`. |
| `user` | `string` | `""` | MQTT username. If empty, credentials from `connection` URI (if any) are used. |
| `password` | `string` | `""` | MQTT password. |
| `reconnectInterval` | `number` | `2000` | Delay in milliseconds before reconnecting after an MQTT disconnect or error. `0` disables automatic reconnection. |
| `publishInterval` | `number` | `1000` | Interval in milliseconds for publishing periodic status/alive messages. `0` disables periodic publishing. |
| `localPersistenceDir` | `string` | `""` | Directory for local persistence files (`local_persistence.<portShort>`). Empty string disables local persistence. |
| `localPersistenceFilters` | `string[]` | `[]` | MQTT topic filters (supporting `+` and `#` wildcards) to cache locally and replay on serial connect/subscribe. Invalid filters are skipped. |

### `log`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `protocol` | `boolean` | `false` | Log raw serial RX/TX protocol lines. |
| `debug` | `boolean` | `true` | Log non-protocol debug lines received from the serial port. |
| `useColors` | `boolean` | `true` | Use ANSI colors in console/protocol logs (when `false`, uses `S-TX: ` / `S-RX: ` prefixes). |
| `mqtt` | `boolean` | `false` | Log MQTT publish and incoming message events. |
| `program` | `boolean` | `false` | Log stdout/stderr output from `programmer.exec`. |
| `level` | `string` | `"I"` | Minimum log level: `T` (Trace), `D` (Debug), `I` (Info), `W` (Warn), `E` (Error), `F` (Fatal/Error), or `N` (Off). Overridden by `-v` / `--verbose`. |
| `file` | `string \| null` | `null` | Rotating log file prefix (`<prefix>0.log`..`<prefix>5.log`, rotating at 2 MB). When `null`, logs to stdout only. Overridden by `-l` / `--log-file`. |
| `console` | `boolean` | `false` | Mirror logs to stdout when `file` is set (always enabled when `file` is `null`). |

### `programmer`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `file` | `string` | `"image.binary"` | File path where OTA firmware payloads received on `dst/<host>.<portShort>/serial2mqtt/flash` are written. |
| `exec` | `string` | `"echo no command defined "` | Shell command executed (`sh -c` on Unix, `cmd /C` on Windows) after writing `programmer.file`. |
