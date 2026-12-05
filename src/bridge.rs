use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::Result;
use serde::Serialize;
use tokio::process::Command;
use tokio::sync::watch;
use tracing::{debug, error, info, warn};

use crate::config::{serial_port_short, system_hostname, AppConfig, ProtocolKind};
use crate::logging::ProtocolLogger;
use crate::mqtt_link::{spawn_mqtt_client, to_qos, MqttEvent};
use crate::persistence::LocalPersistence;
use crate::protocol::{format_serial_message, parse_serial_line, Cmd, SerialIncoming};
use crate::serial_link::SerialLink;

#[derive(Default, Serialize)]
#[serde(rename_all = "PascalCase")]
struct StatusReport {
    uptime: u64,
    serial_is_connected: bool,
    serial_connection_count: u64,
    serial_connection_errors: u64,
    serial_publish_messages_received: u64,
    serial_subscribe_messages_received: u64,
    serial_unsubscribe_messages_received: u64,
    serial_unknown_messages_received: u64,
    serial_log_messages_received: u64,
    serial_messages_sent: u64,
}

pub async fn run_port_bridge(
    port: String,
    cfg: AppConfig,
    proto_logger: ProtocolLogger,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let port_short = serial_port_short(&port);
    let hostname = system_hostname();
    let serial2mqtt_device = format!("{hostname}.{port_short}");
    let mut mqtt_device = serial2mqtt_device.clone();
    let mut mqtt_subscribed_to = format!("dst/{serial2mqtt_device}/#");
    let mqtt_programmer_topic = format!("dst/{serial2mqtt_device}/serial2mqtt/flash");

    let client_id = cfg
        .mqtt
        .client_id
        .clone()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("{serial2mqtt_device}{}", std::process::id()));
    let will_topic = cfg
        .mqtt
        .will_topic
        .clone()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("src/{serial2mqtt_device}/serial2mqtt/alive"));

    let mut persistence = LocalPersistence::new(
        &cfg.mqtt.local_persistence_dir,
        &port_short,
        cfg.mqtt.local_persistence_filters.clone(),
    );

    let (mqtt_client, mut mqtt_rx) = spawn_mqtt_client(&cfg.mqtt, &client_id, &will_topic)?;

    let start_time = Instant::now();
    let mut mqtt_connected = false;
    let mut serial_conn: Option<SerialLink> = None;
    let mut serial_data_received = false;

    let mut stats = StatusReport::default();

    // Initial serial connect attempt
    match connect_serial_with_replay(
        &port,
        &cfg,
        &proto_logger,
        mqtt_connected,
        &mqtt_device,
        &persistence,
        &mut stats,
    )
    .await
    {
        Ok((link, data_rx)) => {
            serial_conn = Some(link);
            serial_data_received = data_rx;
        }
        Err(err) => {
            error!("initial serial connect to '{port}' failed: {err}");
            if cfg.serial.reconnect_interval == 0 {
                warn!("serial reconnection disabled, exiting now");
                std::process::exit(1);
            }
        }
    }

    let reconnect_delay = Duration::from_millis(cfg.serial.reconnect_interval.max(1));
    let mut reconnect_sleep = Box::pin(tokio::time::sleep(reconnect_delay));

    let idle_duration = if cfg.serial.idle_timeout > 0 {
        Some(Duration::from_millis(cfg.serial.idle_timeout))
    } else {
        None
    };
    let mut idle_deadline = idle_duration.map(|d| tokio::time::Instant::now() + d);

    let mut publish_ticker = if cfg.mqtt.publish_interval > 0 {
        Some(tokio::time::interval(Duration::from_millis(
            cfg.mqtt.publish_interval,
        )))
    } else {
        None
    };

    loop {
        if *shutdown.borrow() {
            break;
        }

        let serial_is_open = serial_conn.is_some();

        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }

            // Read next line from serial / TCP when connected
            read_res = async {
                match serial_conn.as_mut() {
                    Some(link) => link.read_line().await,
                    None => std::future::pending().await,
                }
            } => {
                match read_res {
                    Ok(Some(line)) => {
                        if let Some(d) = idle_duration {
                            idle_deadline = Some(tokio::time::Instant::now() + d);
                        }
                        handle_serial_line(
                            &line,
                            &cfg,
                            &proto_logger,
                            &mqtt_client,
                            mqtt_connected,
                            &serial2mqtt_device,
                            &mut mqtt_device,
                            &mut mqtt_subscribed_to,
                            &persistence,
                            serial_conn.as_mut(),
                            &mut stats,
                            &mut serial_data_received,
                        )
                        .await;
                    }
                    Ok(None) => {
                        warn!("EOF/disconnect received on '{port}'");
                        if let Some(link) = serial_conn.take() {
                            link.close(serial_data_received);
                        }
                        stats.serial_is_connected = false;
                        if cfg.serial.reconnect_interval == 0 {
                            warn!("serial reconnection disabled, exiting now");
                            std::process::exit(1);
                        }
                        reconnect_sleep = Box::pin(tokio::time::sleep(reconnect_delay));
                    }
                    Err(err) => {
                        info!("Serial error on '{port}': {err}, disconnecting");
                        if let Some(link) = serial_conn.take() {
                            link.close(serial_data_received);
                        }
                        stats.serial_is_connected = false;
                        if cfg.serial.reconnect_interval == 0 {
                            warn!("serial reconnection disabled, exiting now");
                            std::process::exit(1);
                        }
                        reconnect_sleep = Box::pin(tokio::time::sleep(reconnect_delay));
                    }
                }
            }

            // Reconnect timer when serial is disconnected
            _ = &mut reconnect_sleep, if !serial_is_open => {
                match connect_serial_with_replay(
                    &port,
                    &cfg,
                    &proto_logger,
                    mqtt_connected,
                    &mqtt_device,
                    &persistence,
                    &mut stats,
                )
                .await
                {
                    Ok((link, data_rx)) => {
                        serial_conn = Some(link);
                        serial_data_received = data_rx;
                        if let Some(d) = idle_duration {
                            idle_deadline = Some(tokio::time::Instant::now() + d);
                        }
                    }
                    Err(err) => {
                        debug!("serial reconnect to '{port}' failed: {err}");
                        reconnect_sleep = Box::pin(tokio::time::sleep(reconnect_delay));
                    }
                }
            }

            // Idle timeout watchdog when serial is connected
            _ = async {
                match idle_deadline {
                    Some(dl) if serial_is_open => tokio::time::sleep_until(dl).await,
                    _ => std::future::pending().await,
                }
            } => {
                warn!(
                    "disconnecting serial '{port}': no new data received in {} msec",
                    cfg.serial.idle_timeout
                );
                if let Some(link) = serial_conn.take() {
                    link.close(serial_data_received);
                }
                stats.serial_is_connected = false;
                match connect_serial_with_replay(
                    &port,
                    &cfg,
                    &proto_logger,
                    mqtt_connected,
                    &mqtt_device,
                    &persistence,
                    &mut stats,
                )
                .await
                {
                    Ok((link, data_rx)) => {
                        serial_conn = Some(link);
                        serial_data_received = data_rx;
                        if let Some(d) = idle_duration {
                            idle_deadline = Some(tokio::time::Instant::now() + d);
                        }
                    }
                    Err(err) => {
                        debug!("serial immediate reconnect to '{port}' failed: {err}");
                        reconnect_sleep = Box::pin(tokio::time::sleep(reconnect_delay));
                    }
                }
            }

            // Periodic status/uptime publish
            _ = async {
                match publish_ticker.as_mut() {
                    Some(ticker) => ticker.tick().await,
                    None => std::future::pending().await,
                }
            } => {
                if mqtt_connected {
                    let uptime = start_time.elapsed().as_secs();
                    stats.uptime = uptime;
                    stats.serial_is_connected = serial_conn.is_some();

                    publish_mqtt_str(
                        &mqtt_client,
                        &cfg,
                        &format!("src/{serial2mqtt_device}/serial2mqtt/alive"),
                        "true",
                        0,
                        false,
                    )
                    .await;
                    publish_mqtt_str(
                        &mqtt_client,
                        &cfg,
                        &format!("src/{serial2mqtt_device}/system/upTime"),
                        &format!("\"{uptime}\""),
                        0,
                        false,
                    )
                    .await;
                    publish_mqtt_str(
                        &mqtt_client,
                        &cfg,
                        &format!("src/{serial2mqtt_device}/serial2mqtt/device"),
                        &format!("\"{mqtt_device}\""),
                        0,
                        false,
                    )
                    .await;
                    if let Ok(status_json) = serde_json::to_string(&stats) {
                        publish_mqtt_str(
                            &mqtt_client,
                            &cfg,
                            &format!("src/{serial2mqtt_device}/serial2mqtt/status"),
                            &status_json,
                            0,
                            false,
                        )
                        .await;
                    }
                }
            }

            // Handle MQTT events
            maybe_ev = mqtt_rx.recv() => {
                match maybe_ev {
                    Some(MqttEvent::Connected) => {
                        info!("MQTT_CONNECT_SUCCESS for '{port}'");
                        mqtt_connected = true;
                        if let Some(link) = serial_conn.as_mut() {
                            send_to_serial(
                                link,
                                &cfg,
                                &proto_logger,
                                Cmd::Connect,
                                &mqtt_device,
                                &[],
                                0,
                                false,
                                &mut stats,
                            )
                            .await;
                        }
                        if let Err(err) = mqtt_client.subscribe(&mqtt_subscribed_to, to_qos(0)).await {
                            warn!("MQTT subscribe to '{mqtt_subscribed_to}' failed: {err}");
                        } else {
                            info!("Subscribed to '{mqtt_subscribed_to}'");
                        }
                    }
                    Some(MqttEvent::Disconnected) => {
                        warn!("MQTT_DISCONNECTED for '{port}'");
                        mqtt_connected = false;
                        if let Some(link) = serial_conn.as_mut() {
                            send_to_serial(
                                link,
                                &cfg,
                                &proto_logger,
                                Cmd::Disconnect,
                                "",
                                &[],
                                0,
                                false,
                                &mut stats,
                            )
                            .await;
                        }
                    }
                    Some(MqttEvent::FatalExit) => {
                        std::process::exit(1);
                    }
                    Some(MqttEvent::Message { topic, payload, qos, retained }) => {
                        if cfg.log.mqtt {
                            info!("MQTT RXD {topic} : {}", String::from_utf8_lossy(&payload));
                        }
                        if topic == mqtt_programmer_topic {
                            info!("flash image received ({} bytes), saving to '{}'", payload.len(), cfg.programmer.file);
                            spawn_flash_programmer(
                                cfg.programmer.file.clone(),
                                cfg.programmer.exec.clone(),
                                payload,
                                cfg.log.program,
                            );
                        } else {
                            persistence.record_if_matched(&topic, &payload);
                            if let Some(link) = serial_conn.as_mut() {
                                send_to_serial(
                                    link,
                                    &cfg,
                                    &proto_logger,
                                    Cmd::Publish,
                                    &topic,
                                    &payload,
                                    qos,
                                    retained,
                                    &mut stats,
                                )
                                .await;
                            }
                        }
                    }
                    None => {
                        warn!("MQTT event channel closed for '{port}'");
                        break;
                    }
                }
            }
        }
    }

    if let Some(link) = serial_conn.take() {
        link.close(serial_data_received);
    }
    let _ = mqtt_client.disconnect().await;
    Ok(())
}

async fn connect_serial_with_replay(
    port: &str,
    cfg: &AppConfig,
    proto_logger: &ProtocolLogger,
    mqtt_connected: bool,
    mqtt_device: &str,
    persistence: &LocalPersistence,
    stats: &mut StatusReport,
) -> Result<(SerialLink, bool)> {
    stats.serial_connection_count += 1;
    stats.serial_connection_errors += 1;
    let mut link = SerialLink::connect(port, &cfg.serial).await?;
    stats.serial_connection_errors -= 1;
    stats.serial_is_connected = true;

    let data_rx = link.is_tcp();

    if mqtt_connected {
        send_to_serial(
            &mut link,
            cfg,
            proto_logger,
            Cmd::Connect,
            mqtt_device,
            &[],
            0,
            false,
            stats,
        )
        .await;
    }

    for (topic, payload) in persistence.all_messages() {
        send_to_serial(
            &mut link,
            cfg,
            proto_logger,
            Cmd::Publish,
            topic,
            payload,
            0,
            true,
            stats,
        )
        .await;
    }

    Ok((link, data_rx))
}

#[allow(clippy::too_many_arguments)]
async fn handle_serial_line(
    line: &str,
    cfg: &AppConfig,
    proto_logger: &ProtocolLogger,
    mqtt_client: &rumqttc::AsyncClient,
    mqtt_connected: bool,
    serial2mqtt_device: &str,
    mqtt_device: &mut String,
    mqtt_subscribed_to: &mut String,
    persistence: &LocalPersistence,
    mut serial_conn: Option<&mut SerialLink>,
    stats: &mut StatusReport,
    serial_data_received: &mut bool,
) {
    let (action, is_protocol_frame) =
        parse_serial_line(line, cfg.serial.protocol, cfg.serial.crc);

    if is_protocol_frame {
        proto_logger.log_rx(line);
    }

    match action {
        SerialIncoming::Publish {
            topic,
            message,
            qos,
            retained,
        } => {
            if cfg.serial.protocol == ProtocolKind::JsonObject {
                if let Some(dev) = topic.split('/').nth(1) {
                    if !dev.is_empty() && dev != mqtt_device.as_str() {
                        warn!("subscribed topic differ {dev} <> {mqtt_device}");
                        *mqtt_device = dev.to_string();
                        *mqtt_subscribed_to = format!("dst/{mqtt_device}/#");
                        if let Some(link) = serial_conn.as_deref_mut() {
                            for (p_topic, p_payload) in
                                persistence.matching_messages(mqtt_subscribed_to.as_str())
                            {
                                send_to_serial(
                                    link,
                                    cfg,
                                    proto_logger,
                                    Cmd::Publish,
                                    p_topic,
                                    p_payload,
                                    0,
                                    true,
                                    stats,
                                )
                                .await;
                            }
                        }
                        if mqtt_connected {
                            if let Err(err) = mqtt_client
                                .subscribe(mqtt_subscribed_to.as_str(), to_qos(0))
                                .await
                            {
                                warn!("MQTT subscribe '{mqtt_subscribed_to}' failed: {err}");
                            }
                        }
                    }
                }
            }
            if mqtt_connected {
                publish_mqtt_str(mqtt_client, cfg, &topic, &message, qos, retained).await;
            }
            stats.serial_publish_messages_received += 1;
            *serial_data_received = true;
        }
        SerialIncoming::Subscribe { topic } => {
            if let Some(link) = serial_conn.as_deref_mut() {
                for (p_topic, p_payload) in persistence.matching_messages(&topic) {
                    send_to_serial(
                        link,
                        cfg,
                        proto_logger,
                        Cmd::Publish,
                        p_topic,
                        p_payload,
                        0,
                        true,
                        stats,
                    )
                    .await;
                }
            }
            if mqtt_connected {
                info!("Subscribing to topic '{topic}'");
                if let Err(err) = mqtt_client.subscribe(&topic, to_qos(0)).await {
                    error!("Failed to subscribe to '{topic}': {err}");
                }
            }
            stats.serial_subscribe_messages_received += 1;
            *serial_data_received = true;
        }
        SerialIncoming::Unsubscribe { topic } => {
            if mqtt_connected {
                info!("Unsubscribing from topic '{topic}'");
                if let Err(err) = mqtt_client.unsubscribe(&topic).await {
                    error!("Failed to unsubscribe from '{topic}': {err}");
                }
            }
            stats.serial_unsubscribe_messages_received += 1;
            *serial_data_received = true;
        }
        SerialIncoming::UnknownCommand(desc) => {
            warn!("invalid command from device: {desc}");
            stats.serial_unknown_messages_received += 1;
        }
        SerialIncoming::NonProtocol => {
            proto_logger.log_debug_line(line);
            if cfg.log.mqtt && mqtt_connected {
                publish_mqtt_str(
                    mqtt_client,
                    cfg,
                    &format!("src/{serial2mqtt_device}/serial2mqtt/log"),
                    line,
                    0,
                    false,
                )
                .await;
                stats.serial_log_messages_received += 1;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_to_serial(
    link: &mut SerialLink,
    cfg: &AppConfig,
    proto_logger: &ProtocolLogger,
    cmd: Cmd,
    topic: &str,
    payload: &[u8],
    qos: u8,
    retained: bool,
    stats: &mut StatusReport,
) {
    let formatted = format_serial_message(
        cfg.serial.protocol,
        cfg.serial.crc,
        cmd,
        topic,
        payload,
        qos,
        retained,
    );
    proto_logger.log_tx(&formatted);
    debug!("To Serial: {}", formatted.trim_end());
    if let Err(err) = link.write_all(formatted.as_bytes()).await {
        warn!("serial write failed: {err}");
    } else {
        stats.serial_messages_sent += 1;
    }
}

async fn publish_mqtt_str(
    client: &rumqttc::AsyncClient,
    cfg: &AppConfig,
    topic: &str,
    message: &str,
    qos: u8,
    retained: bool,
) {
    if cfg.log.mqtt {
        info!("MQTT TXD : {topic} = {message}");
    }
    if let Err(err) = client
        .publish(topic, to_qos(qos), retained, message.as_bytes())
        .await
    {
        error!("MQTT publish to '{topic}' failed: {err}");
    }
}

fn spawn_flash_programmer(file_path: String, command: String, bytes: Vec<u8>, log_program: bool) {
    tokio::spawn(async move {
        info!("writing binary file '{file_path}'");
        if let Err(err) = tokio::fs::write(&file_path, &bytes).await {
            warn!("failed to write binary file '{file_path}': {err}");
            return;
        }
        info!("executing programming command: {command}");
        let mut cmd = if cfg!(windows) {
            let mut c = Command::new("cmd");
            c.args(["/C", &command]);
            c
        } else {
            let mut c = Command::new("sh");
            c.args(["-c", &command]);
            c
        };
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

        match cmd.output().await {
            Ok(out) => {
                if log_program || !out.status.success() {
                    let stdout = String::from_utf8_lossy(&out.stdout);
                    let stderr = String::from_utf8_lossy(&out.stderr);
                    if !stdout.is_empty() {
                        info!("programmer stdout: {stdout}");
                    }
                    if !stderr.is_empty() {
                        warn!("programmer stderr: {stderr}");
                    }
                }
                info!("programming command exited with {}", out.status);
            }
            Err(err) => {
                warn!("starting '{command}' failed: {err}");
            }
        }
    });
}
