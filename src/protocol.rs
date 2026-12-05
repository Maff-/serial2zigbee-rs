use crc::{Crc, CRC_16_IBM_3740};
use serde_json::{json, Value};

use crate::config::{CrcMode, ProtocolKind};

const CRC16: Crc<u16> = Crc::<u16>::new(&CRC_16_IBM_3740);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
#[repr(u8)]
pub enum Cmd {
    Subscribe = 0,
    Publish = 1,
    Connect = 2,
    Disconnect = 3,
    Unsubscribe = 4,
}

impl Cmd {
    pub fn as_str(self) -> &'static str {
        match self {
            Cmd::Subscribe => "MQTT-SUB",
            Cmd::Publish => "MQTT-PUB",
            Cmd::Connect => "MQTT-CONN",
            Cmd::Disconnect => "MQTT-DISC",
            Cmd::Unsubscribe => "MQTT-UNSUB",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SerialIncoming {
    Publish {
        topic: String,
        message: String,
        qos: u8,
        retained: bool,
    },
    Subscribe {
        topic: String,
    },
    Unsubscribe {
        topic: String,
    },
    UnknownCommand(String),
    NonProtocol,
}

/// Compute CRC-16/CCITT-FALSE matching `Serial2Mqtt::crc16`.
pub fn crc16(data: &[u8]) -> u16 {
    CRC16.checksum(data)
}

fn value_to_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn value_to_bool(v: &Value) -> bool {
    match v {
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_i64().unwrap_or(0) != 0,
        Value::String(s) => s == "true" || s == "1",
        _ => false,
    }
}

fn value_to_qos(v: &Value) -> u8 {
    match v {
        Value::Number(n) => n.as_u64().unwrap_or(0).min(2) as u8,
        Value::String(s) => s.parse::<u8>().unwrap_or(0).min(2),
        _ => 0,
    }
}

/// Verify an optional trailing 4-hex-digit CRC in a JSON array line.
/// Replaces the `"XXXX"` CRC element at `crc_index` with `"0000"` in a re-serialized or raw string.
fn verify_array_crc(raw_line: &str, expected_crc_hex: &str) -> bool {
    if expected_crc_hex.len() != 4 || !expected_crc_hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return false;
    }
    let Ok(expected) = u16::from_str_radix(expected_crc_hex, 16) else {
        return false;
    };
    let needle = format!("\"{expected_crc_hex}\"");
    if let Some(pos) = raw_line.rfind(&needle) {
        let mut temp = String::with_capacity(raw_line.len());
        temp.push_str(&raw_line[..pos]);
        temp.push_str("\"0000\"");
        temp.push_str(&raw_line[pos + needle.len()..]);
        crc16(temp.as_bytes()) == expected
    } else {
        false
    }
}

/// Parse an incoming serial line according to the configured protocol.
pub fn parse_serial_line(
    line: &str,
    protocol: ProtocolKind,
    crc_mode: CrcMode,
) -> (SerialIncoming, bool) {
    let trimmed = line.trim();
    match protocol {
        ProtocolKind::JsonArray
            if trimmed.len() > 2 && trimmed.starts_with('[') && trimmed.ends_with(']') =>
        {
            let Ok(Value::Array(arr)) = serde_json::from_str::<Value>(trimmed) else {
                return (SerialIncoming::NonProtocol, false);
            };
            if arr.is_empty() {
                return (SerialIncoming::NonProtocol, false);
            }
            let Some(cmd_num) = arr[0].as_i64() else {
                return (SerialIncoming::UnknownCommand(trimmed.to_string()), true);
            };

            if crc_mode == CrcMode::On {
                let crc_slot = match cmd_num {
                    0 | 4 if arr.len() >= 3 => arr[2].as_str(),
                    1 if arr.len() >= 6 => arr[5].as_str(),
                    _ => None,
                };
                if let Some(crc_hex) = crc_slot {
                    if !verify_array_crc(trimmed, crc_hex) {
                        return (
                            SerialIncoming::UnknownCommand(format!("CRC mismatch: {trimmed}")),
                            true,
                        );
                    }
                }
            }

            match cmd_num {
                1 => {
                    // PUBLISH: [1, topic, message, qos?, retained?, crc?]
                    if arr.len() < 3 {
                        return (SerialIncoming::UnknownCommand(trimmed.to_string()), true);
                    }
                    let topic = value_to_string(&arr[1]);
                    let message = value_to_string(&arr[2]);
                    let qos = arr.get(3).map(value_to_qos).unwrap_or(0);
                    let retained = arr.get(4).map(value_to_bool).unwrap_or(false);
                    (
                        SerialIncoming::Publish {
                            topic,
                            message,
                            qos,
                            retained,
                        },
                        true,
                    )
                }
                0 => {
                    // SUBSCRIBE: [0, topic, crc?]
                    if arr.len() < 2 {
                        return (SerialIncoming::UnknownCommand(trimmed.to_string()), true);
                    }
                    let topic = value_to_string(&arr[1]);
                    (SerialIncoming::Subscribe { topic }, true)
                }
                4 => {
                    // UNSUBSCRIBE: [4, topic, crc?]
                    if arr.len() < 2 {
                        return (SerialIncoming::UnknownCommand(trimmed.to_string()), true);
                    }
                    let topic = value_to_string(&arr[1]);
                    (SerialIncoming::Unsubscribe { topic }, true)
                }
                _ => (SerialIncoming::UnknownCommand(cmd_num.to_string()), true),
            }
        }
        ProtocolKind::JsonObject
            if trimmed.len() > 2 && trimmed.starts_with('{') && trimmed.ends_with('}') =>
        {
            let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(trimmed) else {
                return (SerialIncoming::NonProtocol, false);
            };
            let Some(cmd) = obj.get("cmd").and_then(|v| v.as_str()) else {
                return (SerialIncoming::NonProtocol, false);
            };
            match cmd {
                "MQTT-PUB" => {
                    let (Some(topic_v), Some(msg_v)) = (obj.get("topic"), obj.get("message")) else {
                        return (SerialIncoming::UnknownCommand(trimmed.to_string()), true);
                    };
                    let topic = value_to_string(topic_v);
                    let message = value_to_string(msg_v);
                    let qos = obj.get("qos").map(value_to_qos).unwrap_or(0);
                    let retained = obj
                        .get("retained")
                        .or_else(|| obj.get("retain"))
                        .map(value_to_bool)
                        .unwrap_or(false);
                    (
                        SerialIncoming::Publish {
                            topic,
                            message,
                            qos,
                            retained,
                        },
                        true,
                    )
                }
                "MQTT-SUB" => {
                    let Some(topic_v) = obj.get("topic") else {
                        return (SerialIncoming::UnknownCommand(trimmed.to_string()), true);
                    };
                    (
                        SerialIncoming::Subscribe {
                            topic: value_to_string(topic_v),
                        },
                        true,
                    )
                }
                "MQTT-UNSUB" => {
                    let Some(topic_v) = obj.get("topic") else {
                        return (SerialIncoming::UnknownCommand(trimmed.to_string()), true);
                    };
                    (
                        SerialIncoming::Unsubscribe {
                            topic: value_to_string(topic_v),
                        },
                        true,
                    )
                }
                _ => (SerialIncoming::UnknownCommand(trimmed.to_string()), true),
            }
        }
        _ => (SerialIncoming::NonProtocol, false),
    }
}

/// Format an outgoing serial message (including trailing `\r\n`).
pub fn format_serial_message(
    protocol: ProtocolKind,
    crc_mode: CrcMode,
    cmd: Cmd,
    topic: &str,
    payload: &[u8],
    qos: u8,
    retained: bool,
) -> String {
    let msg = String::from_utf8_lossy(payload);
    let body = match protocol {
        ProtocolKind::JsonObject => {
            let mut obj = serde_json::Map::new();
            obj.insert("cmd".to_string(), json!(cmd.as_str()));
            obj.insert("topic".to_string(), json!(topic));
            obj.insert("message".to_string(), json!(msg));
            if qos != 0 {
                obj.insert("qos".to_string(), json!(qos));
            }
            if retained {
                obj.insert("retained".to_string(), json!(true));
            }
            serde_json::to_string(&Value::Object(obj)).unwrap_or_default()
        }
        ProtocolKind::JsonArray => {
            let mut arr = vec![json!(cmd as u8), json!(topic), json!(msg)];
            if qos != 0 {
                arr.push(json!(qos));
            }
            if retained {
                arr.push(json!(1));
            }
            if crc_mode == CrcMode::On {
                arr.push(json!("0000"));
            }
            let mut serialized = serde_json::to_string(&Value::Array(arr)).unwrap_or_default();
            if crc_mode == CrcMode::On {
                let sum = crc16(serialized.as_bytes());
                let hex = format!("{sum:04X}");
                if let Some(pos) = serialized.rfind("\"0000\"") {
                    serialized.replace_range(pos + 1..pos + 5, &hex);
                }
            }
            serialized
        }
    };
    format!("{body}\r\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Exact bit-by-bit copy of C++ `Serial2Mqtt.cpp` `crc16()` to verify compatibility.
    fn cpp_crc16(data: &[u8]) -> u16 {
        let mut crc: u16 = 0xFFFF;
        for &b in data {
            let mut x = (crc >> 8) as u8 ^ b;
            x ^= x >> 4;
            crc = (crc << 8)
                ^ ((x as u16) << 12)
                ^ ((x as u16) << 5)
                ^ (x as u16);
        }
        crc
    }

    #[test]
    fn crc16_matches_cpp_implementation() {
        let samples = [
            b"".as_slice(),
            b"123456789".as_slice(),
            b"[1,\"src/dev/temp\",\"22.5\",\"0000\"]".as_slice(),
        ];
        for s in samples {
            assert_eq!(crc16(s), cpp_crc16(s));
        }
    }

    #[test]
    fn parse_json_array_publish_with_number_and_int_retain() {
        let line = r#"[1,"src/myTopic/time",12345,1,1]"#;
        let (parsed, is_frame) = parse_serial_line(line, ProtocolKind::JsonArray, CrcMode::Off);
        assert!(is_frame);
        assert_eq!(
            parsed,
            SerialIncoming::Publish {
                topic: "src/myTopic/time".to_string(),
                message: "12345".to_string(),
                qos: 1,
                retained: true,
            }
        );
    }

    #[test]
    fn parse_json_array_subscribe_and_unsubscribe() {
        let (sub, f1) = parse_serial_line(
            r#"[0,"dst/dev/#"]"#,
            ProtocolKind::JsonArray,
            CrcMode::Off,
        );
        assert!(f1);
        assert_eq!(
            sub,
            SerialIncoming::Subscribe {
                topic: "dst/dev/#".to_string()
            }
        );

        let (unsub, f2) = parse_serial_line(
            r#"[4,"dst/dev/#"]"#,
            ProtocolKind::JsonArray,
            CrcMode::Off,
        );
        assert!(f2);
        assert_eq!(
            unsub,
            SerialIncoming::Unsubscribe {
                topic: "dst/dev/#".to_string()
            }
        );
    }

    #[test]
    fn parse_json_object_commands() {
        let line = r#"{"cmd":"MQTT-PUB","topic":"src/dev1/temp","message":"23.4","qos":1,"retained":true}"#;
        let (parsed, is_frame) = parse_serial_line(line, ProtocolKind::JsonObject, CrcMode::Off);
        assert!(is_frame);
        assert_eq!(
            parsed,
            SerialIncoming::Publish {
                topic: "src/dev1/temp".to_string(),
                message: "23.4".to_string(),
                qos: 1,
                retained: true,
            }
        );

        let (sub, f2) = parse_serial_line(
            r#"{"cmd":"MQTT-SUB","topic":"dst/dev1/#"}"#,
            ProtocolKind::JsonObject,
            CrcMode::Off,
        );
        assert!(f2);
        assert_eq!(
            sub,
            SerialIncoming::Subscribe {
                topic: "dst/dev1/#".to_string()
            }
        );
    }

    #[test]
    fn non_protocol_debug_line_detection() {
        let (parsed, is_frame) = parse_serial_line(
            "Booting STM32 firmware v1.2...",
            ProtocolKind::JsonArray,
            CrcMode::Off,
        );
        assert!(!is_frame);
        assert_eq!(parsed, SerialIncoming::NonProtocol);
    }

    #[test]
    fn format_and_verify_crc_json_array() {
        let formatted = format_serial_message(
            ProtocolKind::JsonArray,
            CrcMode::On,
            Cmd::Publish,
            "dst/dev/cmd",
            b"on",
            1,
            true,
        );
        assert!(formatted.ends_with("\r\n"));
        let trimmed = formatted.trim();
        let (parsed, is_frame) = parse_serial_line(trimmed, ProtocolKind::JsonArray, CrcMode::On);
        assert!(is_frame);
        assert_eq!(
            parsed,
            SerialIncoming::Publish {
                topic: "dst/dev/cmd".to_string(),
                message: "on".to_string(),
                qos: 1,
                retained: true,
            }
        );
    }

    #[test]
    fn format_json_object_connect_and_disconnect() {
        let conn = format_serial_message(
            ProtocolKind::JsonObject,
            CrcMode::Off,
            Cmd::Connect,
            "pi.USB0",
            b"",
            0,
            false,
        );
        assert_eq!(
            conn,
            "{\"cmd\":\"MQTT-CONN\",\"message\":\"\",\"topic\":\"pi.USB0\"}\r\n"
        );
    }
}

