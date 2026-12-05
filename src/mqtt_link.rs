use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use rumqttc::{AsyncClient, Event, Incoming, LastWill, MqttOptions, QoS, Transport};
use tokio::sync::mpsc;
use tracing::{info, warn};
use url::Url;

use crate::config::MqttConfig;

#[derive(Debug, Clone)]
pub enum MqttEvent {
    Connected,
    Disconnected,
    Message {
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retained: bool,
    },
    FatalExit,
}

pub fn to_qos(q: u8) -> QoS {
    match q {
        0 => QoS::AtMostOnce,
        1 => QoS::AtLeastOnce,
        _ => QoS::ExactlyOnce,
    }
}

pub fn qos_to_u8(q: QoS) -> u8 {
    match q {
        QoS::AtMostOnce => 0,
        QoS::AtLeastOnce => 1,
        QoS::ExactlyOnce => 2,
    }
}

pub fn build_mqtt_options(
    cfg: &MqttConfig,
    client_id: &str,
    will_topic: &str,
) -> Result<MqttOptions> {
    let raw_uri = if cfg.connection.contains("://") {
        cfg.connection.clone()
    } else {
        format!("tcp://{}", cfg.connection)
    };

    let url = Url::parse(&raw_uri)
        .with_context(|| format!("invalid MQTT connection URI '{}'", cfg.connection))?;

    let host = url
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| anyhow!("missing host in MQTT URI '{}'", cfg.connection))?
        .to_string();

    let (transport, default_port) = match url.scheme() {
        "tcp" | "mqtt" => (Transport::Tcp, 1883),
        #[cfg(feature = "tls")]
        "ssl" | "mqtts" => (Transport::tls_with_default_config(), 8883),
        #[cfg(not(feature = "tls"))]
        "ssl" | "mqtts" => {
            return Err(anyhow!(
                "TLS support ('{}') requires building with the 'tls' feature enabled",
                cfg.connection
            ))
        }
        other => {
            return Err(anyhow!(
                "unsupported MQTT URI scheme '{other}' in '{}'",
                cfg.connection
            ))
        }
    };
    let port = url.port().unwrap_or(default_port);

    let mut options = MqttOptions::new(client_id, host, port);
    options.set_transport(transport);
    options.set_keep_alive(Duration::from_secs(cfg.keep_alive_interval.max(1)));
    options.set_clean_session(true);
    options.set_max_packet_size(16 * 1024 * 1024, 16 * 1024 * 1024);

    let lwt = LastWill::new(
        will_topic,
        cfg.will_message.as_bytes().to_vec(),
        to_qos(cfg.will_qos),
        cfg.will_retained,
    );
    options.set_last_will(lwt);

    if !cfg.user.is_empty() {
        options.set_credentials(cfg.user.clone(), cfg.password.clone());
    } else if !url.username().is_empty() {
        options.set_credentials(
            url.username().to_string(),
            url.password().unwrap_or("").to_string(),
        );
    }

    Ok(options)
}

pub fn spawn_mqtt_client(
    cfg: &MqttConfig,
    client_id: &str,
    will_topic: &str,
) -> Result<(AsyncClient, mpsc::Receiver<MqttEvent>)> {
    let options = build_mqtt_options(cfg, client_id, will_topic)?;
    info!(
        "MQTT connecting {} (clientId={client_id})",
        cfg.connection
    );

    let (client, mut eventloop) = AsyncClient::new(options, 128);
    let (tx, rx) = mpsc::channel(256);
    let reconnect_interval = cfg.reconnect_interval;

    tokio::spawn(async move {
        let mut was_connected = false;
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                    was_connected = true;
                    if tx.send(MqttEvent::Connected).await.is_err() {
                        break;
                    }
                }
                Ok(Event::Incoming(Incoming::Publish(p))) => {
                    let ev = MqttEvent::Message {
                        topic: p.topic,
                        payload: p.payload.to_vec(),
                        qos: qos_to_u8(p.qos),
                        retained: p.retain,
                    };
                    if tx.send(ev).await.is_err() {
                        break;
                    }
                }
                Ok(Event::Incoming(Incoming::Disconnect)) => {
                    if was_connected {
                        was_connected = false;
                        if tx.send(MqttEvent::Disconnected).await.is_err() {
                            break;
                        }
                    }
                }
                Ok(_) => {}
                Err(err) => {
                    warn!("MQTT connection error: {err}");
                    if was_connected {
                        was_connected = false;
                        if tx.send(MqttEvent::Disconnected).await.is_err() {
                            break;
                        }
                    }
                    if reconnect_interval == 0 {
                        warn!("MQTT reconnection disabled, exiting now");
                        let _ = tx.send(MqttEvent::FatalExit).await;
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(reconnect_interval)).await;
                }
            }
        }
    });

    Ok((client, rx))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_tcp_and_ssl_uris() {
        #[cfg(feature = "tls")]
        {
            #[allow(deprecated)]
            let _ = rustls::crypto::ring::default_provider().install_default();
        }

        let mut cfg = MqttConfig::default();
        cfg.connection = "tcp://test.mosquitto.org:1883".to_string();
        let opts = build_mqtt_options(&cfg, "cid1", "src/pi.USB0/serial2mqtt/alive").unwrap();
        assert_eq!(opts.broker_address(), ("test.mosquitto.org".to_string(), 1883));

        #[cfg(feature = "tls")]
        {
            cfg.connection = "ssl://broker.example.com:8883".to_string();
            let opts_tls =
                build_mqtt_options(&cfg, "cid2", "src/pi.USB0/serial2mqtt/alive").unwrap();
            assert_eq!(
                opts_tls.broker_address(),
                ("broker.example.com".to_string(), 8883)
            );
        }
    }
}

