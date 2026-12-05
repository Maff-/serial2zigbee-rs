use std::path::Path;

use anyhow::{Context, Result};
use clap::Parser;
use serde::Deserialize;

use crate::persistence::mqtt_filter_validate;

pub const DEFAULT_CONFIG_FILE: &str = "serial2mqtt.json";

#[derive(Debug, Parser)]
#[command(
    name = "serial2mqtt",
    version,
    about = "Bidirectional Serial/TCP to MQTT gateway for microcontrollers"
)]
pub struct CliArgs {
    /// Path to JSON configuration file
    #[arg(short = 'f', long = "config", value_name = "CONFIG_FILE")]
    pub config: Option<String>,

    /// Optional positional configuration file path (for C++ compatibility)
    #[arg(value_name = "CONFIG_PATH")]
    pub positional_config: Option<String>,

    /// Override MQTT broker connection URI (e.g. tcp://host:1883 or ssl://host:8883)
    #[arg(short = 'm', long = "mqtt", value_name = "URI")]
    pub mqtt_connection: Option<String>,

    /// Override log level (T, D, I, W, E, F, N)
    #[arg(short = 'v', long = "verbose", value_name = "LEVEL")]
    pub log_level: Option<String>,

    /// Override log file prefix
    #[arg(short = 'l', long = "log-file", value_name = "PREFIX")]
    pub log_file: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct AppConfig {
    pub serial: SerialConfig,
    pub mqtt: MqttConfig,
    pub log: LogConfig,
    pub programmer: ProgrammerConfig,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            serial: SerialConfig::default(),
            mqtt: MqttConfig::default(),
            log: LogConfig::default(),
            programmer: ProgrammerConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ProtocolKind {
    JsonObject,
    JsonArray,
}

impl Default for ProtocolKind {
    fn default() -> Self {
        Self::JsonObject
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CrcMode {
    On,
    Off,
}

impl Default for CrcMode {
    fn default() -> Self {
        Self::Off
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DtrOnOpenPolicy {
    Never,
    Always,
}

impl Default for DtrOnOpenPolicy {
    fn default() -> Self {
        Self::Never
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DtrOnClosePolicy {
    Never,
    Always,
    IfIdle,
}

impl Default for DtrOnClosePolicy {
    fn default() -> Self {
        Self::Never
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct SerialConfig {
    pub ports: Vec<String>,
    pub baudrate: u32,
    pub protocol: ProtocolKind,
    pub crc: CrcMode,
    pub reconnect_interval: u64,
    pub idle_timeout: u64,
    pub silent_interval: u64,
    #[serde(rename = "lowerDTROnOpen")]
    pub lower_dtr_on_open: DtrOnOpenPolicy,
    #[serde(rename = "lowerDTROnClose")]
    pub lower_dtr_on_close: DtrOnClosePolicy,
}

impl Default for SerialConfig {
    fn default() -> Self {
        Self {
            ports: vec!["/dev/ttyUSB0".to_string()],
            baudrate: 115_200,
            protocol: ProtocolKind::JsonObject,
            crc: CrcMode::Off,
            reconnect_interval: 5_000,
            idle_timeout: 5_000,
            silent_interval: 0,
            lower_dtr_on_open: DtrOnOpenPolicy::Never,
            lower_dtr_on_close: DtrOnClosePolicy::Never,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct MqttConfig {
    pub connection: String,
    pub keep_alive_interval: u64,
    pub will_topic: Option<String>,
    pub will_message: String,
    pub will_qos: u8,
    pub will_retained: bool,
    pub client_id: Option<String>,
    pub user: String,
    pub password: String,
    pub reconnect_interval: u64,
    pub publish_interval: u64,
    pub local_persistence_dir: String,
    pub local_persistence_filters: Vec<String>,
}

impl Default for MqttConfig {
    fn default() -> Self {
        Self {
            connection: "tcp://test.mosquitto.org:1883".to_string(),
            keep_alive_interval: 5,
            will_topic: None,
            will_message: "false".to_string(),
            will_qos: 0,
            will_retained: false,
            client_id: None,
            user: String::new(),
            password: String::new(),
            reconnect_interval: 2_000,
            publish_interval: 1_000,
            local_persistence_dir: String::new(),
            local_persistence_filters: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct LogConfig {
    pub protocol: bool,
    pub debug: bool,
    pub use_colors: bool,
    pub mqtt: bool,
    pub program: bool,
    pub level: String,
    pub file: Option<String>,
    pub console: bool,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            protocol: false,
            debug: true,
            use_colors: true,
            mqtt: false,
            program: false,
            level: "I".to_string(),
            file: None,
            console: false,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ProgrammerConfig {
    pub file: String,
    pub exec: String,
}

impl Default for ProgrammerConfig {
    fn default() -> Self {
        Self {
            file: "image.binary".to_string(),
            exec: "echo no command defined ".to_string(),
        }
    }
}

impl AppConfig {
    /// Load configuration from JSON file (or defaults if default file does not exist)
    /// and apply CLI overrides.
    pub fn load(args: &CliArgs) -> Result<Self> {
        let explicit_path = args
            .config
            .as_deref()
            .or(args.positional_config.as_deref());

        let mut cfg = match explicit_path {
            Some(path) => {
                let raw = std::fs::read_to_string(path)
                    .with_context(|| format!("failed to read config file '{path}'"))?;
                serde_json::from_str::<AppConfig>(&raw)
                    .with_context(|| format!("failed to parse JSON config file '{path}'"))?
            }
            None => {
                if Path::new(DEFAULT_CONFIG_FILE).exists() {
                    let raw = std::fs::read_to_string(DEFAULT_CONFIG_FILE)
                        .with_context(|| format!("failed to read '{DEFAULT_CONFIG_FILE}'"))?;
                    serde_json::from_str::<AppConfig>(&raw).with_context(|| {
                        format!("failed to parse JSON config file '{DEFAULT_CONFIG_FILE}'")
                    })?
                } else {
                    AppConfig::default()
                }
            }
        };

        if cfg.serial.ports.is_empty() {
            cfg.serial.ports.push("/dev/ttyUSB0".to_string());
        }

        if let Some(conn) = &args.mqtt_connection {
            cfg.mqtt.connection = conn.clone();
        }
        if let Some(level) = &args.log_level {
            if !level.is_empty() {
                cfg.log.level = level.chars().next().unwrap_or('I').to_string();
            }
        }
        if let Some(file) = &args.log_file {
            cfg.log.file = Some(file.clone());
        }

        // Keep only valid MQTT topic filters, matching original behavior.
        cfg.mqtt.local_persistence_filters.retain(|filter| {
            let valid = mqtt_filter_validate(filter);
            if !valid {
                eprintln!("WARN: localPersistenceFilter '{filter}' invalid, skipping");
            }
            valid
        });

        Ok(cfg)
    }
}

/// Extract the short port identifier used in MQTT device/topic names.
/// Matches original C++: `/dev/ttyUSB0` -> `USB0`, `tcp://host:port` -> `host:port`.
pub fn serial_port_short(port: &str) -> String {
    if let Some(stripped) = port.strip_prefix("/dev/tty") {
        stripped.to_string()
    } else if let Some(pos) = port.rfind('/') {
        port[pos + 1..].to_string()
    } else {
        port.to_string()
    }
}

/// Return the system hostname as UTF-8 string.
pub fn system_hostname() -> String {
    gethostname::gethostname().to_string_lossy().into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn port_short_names() {
        assert_eq!(serial_port_short("/dev/ttyUSB0"), "USB0");
        assert_eq!(serial_port_short("/dev/ttyACM0"), "ACM0");
        assert_eq!(serial_port_short("/dev/serial0"), "serial0");
        assert_eq!(serial_port_short("tcp://127.0.0.1:1111"), "127.0.0.1:1111");
        assert_eq!(serial_port_short("COM3"), "COM3");
    }

    #[test]
    fn deserializes_original_serial2mqtt_json() {
        let raw = r#"{
            "mqtt": {
                "connection": "tcp://limero.ddns.net:1883"
            },
            "serial": {
                "baudrate": 115200,
                "ports": ["/dev/ttyUSB0"],
                "protocol": "jsonArray"
            },
            "log": {
                "protocol": true,
                "debug": true,
                "useColors": true,
                "mqtt": false,
                "program": false,
                "level": "I",
                "file": "log.serial2mqtt.",
                "console": false
            }
        }"#;

        let cfg: AppConfig = serde_json::from_str(raw).unwrap();
        assert_eq!(cfg.mqtt.connection, "tcp://limero.ddns.net:1883");
        assert_eq!(cfg.serial.baudrate, 115200);
        assert_eq!(cfg.serial.ports, vec!["/dev/ttyUSB0"]);
        assert_eq!(cfg.serial.protocol, ProtocolKind::JsonArray);
        assert_eq!(cfg.serial.idle_timeout, 5000);
        assert_eq!(cfg.mqtt.keep_alive_interval, 5);
        assert_eq!(cfg.log.file.as_deref(), Some("log.serial2mqtt."));
    }
}

