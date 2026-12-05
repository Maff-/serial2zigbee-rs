use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use tracing::{error, info, warn};

/// Validate an MQTT subscription topic filter (`+` and `#` rules).
pub fn mqtt_filter_validate(filter: &str) -> bool {
    if filter.is_empty() {
        return false;
    }
    let bytes = filter.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'#' => {
                // '#' must be the last character and either at index 0 or preceded by '/'
                if i != bytes.len() - 1 {
                    return false;
                }
                if i > 0 && bytes[i - 1] != b'/' {
                    return false;
                }
            }
            b'+' => {
                let prev_ok = i == 0 || bytes[i - 1] == b'/';
                let next_ok = i == bytes.len() - 1 || bytes[i + 1] == b'/';
                if !prev_ok || !next_ok {
                    return false;
                }
            }
            _ => {}
        }
    }
    true
}

/// Match an MQTT topic against a validated MQTT topic filter.
pub fn mqtt_topic_match(filter: &str, topic: &str) -> bool {
    let mut f_parts = filter.split('/');
    let mut t_parts = topic.split('/');

    loop {
        match (f_parts.next(), t_parts.next()) {
            (Some("#"), _) => return true,
            (Some("+"), Some(_)) => continue,
            (Some("+"), None) => return false,
            (Some(f), Some(t)) => {
                if f != t {
                    return false;
                }
            }
            (None, None) => return true,
            (Some(_), None) | (None, Some(_)) => return false,
        }
    }
}

/// Local persistence store backed by a JSON file `<dir>/local_persistence.<port_short>`.
pub struct LocalPersistence {
    file_path: Option<PathBuf>,
    filters: Vec<String>,
    messages: BTreeMap<String, Vec<u8>>,
}

impl LocalPersistence {
    pub fn new(dir: &str, port_short: &str, filters: Vec<String>) -> Self {
        let file_path = if dir.is_empty() {
            None
        } else {
            Some(Path::new(dir).join(format!("local_persistence.{port_short}")))
        };

        let mut store = Self {
            file_path,
            filters,
            messages: BTreeMap::new(),
        };
        store.load();
        store
    }

    pub fn load(&mut self) {
        let Some(path) = &self.file_path else {
            return;
        };
        if !path.exists() {
            return;
        }
        let Ok(raw) = fs::read_to_string(path) else {
            error!("unable to load local persistence file {}", path.display());
            return;
        };
        let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(&raw)
        else {
            self.messages.clear();
            error!("unable to load local persistence file {}", path.display());
            return;
        };

        let mut loaded = BTreeMap::new();
        for (k, v) in map {
            let Some(s) = v.as_str() else {
                self.messages.clear();
                error!("unable to load local persistence file {}", path.display());
                return;
            };
            loaded.insert(k, s.as_bytes().to_vec());
        }
        self.messages = loaded;
        info!(
            "{} entries loaded from local persistence file {}",
            self.messages.len(),
            path.display()
        );
    }

    fn save(&self) {
        let Some(path) = &self.file_path else {
            return;
        };
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                let _ = fs::create_dir_all(parent);
            }
        }
        let mut obj = serde_json::Map::with_capacity(self.messages.len());
        for (k, v) in &self.messages {
            let s = String::from_utf8_lossy(v).into_owned();
            obj.insert(k.clone(), serde_json::Value::String(s));
        }
        match serde_json::to_string(&serde_json::Value::Object(obj)) {
            Ok(serialized) => {
                if let Err(err) = fs::write(path, serialized) {
                    warn!("failed to write local persistence file {}: {err}", path.display());
                } else {
                    info!(
                        "{} entries saved to local persistence file {}",
                        self.messages.len(),
                        path.display()
                    );
                }
            }
            Err(err) => {
                warn!("failed to serialize local persistence: {err}");
            }
        }
    }

    /// Update stored message if `topic` matches any configured filter.
    pub fn record_if_matched(&mut self, topic: &str, payload: &[u8]) {
        if !self.filters.iter().any(|f| mqtt_topic_match(f, topic)) {
            return;
        }
        let modified = if payload.is_empty() {
            self.messages.remove(topic).is_some()
        } else {
            match self.messages.get(topic) {
                Some(existing) if existing.as_slice() == payload => false,
                _ => {
                    self.messages.insert(topic.to_string(), payload.to_vec());
                    true
                }
            }
        };
        if modified {
            self.save();
        }
    }

    /// Return all stored messages (used on serial connect).
    pub fn all_messages(&self) -> impl Iterator<Item = (&str, &[u8])> {
        self.messages
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
    }

    /// Return all stored messages matching a subscription filter.
    pub fn matching_messages<'a>(
        &'a self,
        filter: &'a str,
    ) -> impl Iterator<Item = (&'a str, &'a [u8])> {
        self.messages
            .iter()
            .filter(move |(topic, _)| mqtt_topic_match(filter, topic))
            .map(|(k, v)| (k.as_str(), v.as_slice()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn filter_validation_rules() {
        assert!(mqtt_filter_validate("#"));
        assert!(mqtt_filter_validate("dst/dev/#"));
        assert!(mqtt_filter_validate("hvac/+/set"));
        assert!(mqtt_filter_validate("+"));
        assert!(!mqtt_filter_validate(""));
        assert!(!mqtt_filter_validate("dst/#/temp"));
        assert!(!mqtt_filter_validate("dst/dev#"));
        assert!(!mqtt_filter_validate("dst/dev+/temp"));
    }

    #[test]
    fn topic_matching_rules() {
        assert!(mqtt_topic_match("dst/dev/#", "dst/dev/a/b"));
        assert!(mqtt_topic_match("dst/dev/#", "dst/dev"));
        assert!(mqtt_topic_match("hvac/+/set", "hvac/living/set"));
        assert!(!mqtt_topic_match("hvac/+/set", "hvac/living/temp"));
        assert!(!mqtt_topic_match("hvac/+/set", "hvac/living/a/set"));
    }

    #[test]
    fn persistence_saves_reloads_and_deletes() {
        let dir = TempDir::new().unwrap();
        let dir_str = dir.path().to_str().unwrap();

        {
            let mut store =
                LocalPersistence::new(dir_str, "USB0", vec!["hvac/+/set".to_string()]);
            store.record_if_matched("hvac/room1/set", b"21.5");
            store.record_if_matched("hvac/room1/status", b"ignored");
            assert_eq!(store.all_messages().count(), 1);
        }

        let mut reloaded =
            LocalPersistence::new(dir_str, "USB0", vec!["hvac/+/set".to_string()]);
        let items: Vec<_> = reloaded.matching_messages("hvac/#").collect();
        assert_eq!(items, vec![("hvac/room1/set", b"21.5".as_slice())]);

        // Empty payload deletes persisted entry
        reloaded.record_if_matched("hvac/room1/set", b"");
        assert_eq!(reloaded.all_messages().count(), 0);
    }
}

