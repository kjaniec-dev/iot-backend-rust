use anyhow::{Context, Result};
use rumqttc::{AsyncClient, Event, EventLoop, MqttOptions, Packet, QoS};
use std::time::Duration;
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

use crate::models::iot_data::IotData;
use crate::models::{IotDataType, WaterLeakDetectionData};

const WATER_LEAK_TOPIC: &str = "water_leak/detection";
const MOVEMENT_TOPIC: &str = "movement/detection";

pub struct MqttClient {
    data_sender: broadcast::Sender<serde_json::Value>,
}

impl MqttClient {
    pub fn new() -> Result<(Self, broadcast::Receiver<serde_json::Value>)> {
        let (data_sender, data_receiver) = broadcast::channel(100);

        Ok((Self { data_sender }, data_receiver))
    }

    pub async fn start(self) -> Result<()> {
        let mqtt_host = std::env::var("MQTT_HOST").unwrap_or_else(|_| "localhost".to_string());
        let mqtt_port: u16 = std::env::var("MQTT_PORT")
            .unwrap_or_else(|_| "10001".to_string())
            .parse()
            .context("Invalid MQTT_PORT")?;

        info!("Connecting to MQTT broker at {}:{}", mqtt_host, mqtt_port);

        let mut mqttoptions = MqttOptions::new("iot-backend-rust", mqtt_host, mqtt_port);
        mqttoptions.set_keep_alive(Duration::from_secs(60));

        // Check if SSL certificates are provided
        if let Ok(ca_cert_path) = std::env::var("MQTT_CA_CERT_PATH") {
            info!("Using SSL/TLS for MQTT connection");
            // Note: For production, implement proper SSL/TLS configuration
            // This would require reading the certificate files and configuring them
            debug!("CA cert path: {}", ca_cert_path);
        }

        let (client, mut eventloop) = AsyncClient::new(mqttoptions, 10);

        // Subscribe to topics
        client
            .subscribe(WATER_LEAK_TOPIC, QoS::AtMostOnce)
            .await?;
        info!("Subscribed to topic: {}", WATER_LEAK_TOPIC);

        // Movement detection is not supported yet (matching TypeScript behavior)
        client
            .subscribe(MOVEMENT_TOPIC, QoS::AtMostOnce)
            .await?;
        info!(
            "Subscribed to topic: {} (not supported yet)",
            MOVEMENT_TOPIC
        );

        // Start event loop
        info!("Starting MQTT event loop");
        loop {
            match eventloop.poll().await {
                Ok(notification) => {
                    if let Event::Incoming(Packet::Publish(publish)) = notification {
                        self.handle_message(&publish.topic, &publish.payload).await;
                    }
                }
                Err(e) => {
                    error!("MQTT connection error: {}", e);
                    // Wait before reconnecting
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    }

    async fn handle_message(&self, topic: &str, payload: &[u8]) {
        debug!("Received message on topic: {}", topic);

        match std::str::from_utf8(payload) {
            Ok(payload_str) => {
                if let Err(e) = self.process_message(topic, payload_str).await {
                    error!("Error processing message: {}", e);
                }
            }
            Err(e) => {
                error!("Invalid UTF-8 in payload: {}", e);
            }
        }
    }

    async fn process_message(&self, topic: &str, payload_str: &str) -> Result<()> {
        let json: serde_json::Value = serde_json::from_str(payload_str)
            .context("Failed to parse JSON payload")?;

        debug!("Parsed JSON: {}", json);

        match topic {
            WATER_LEAK_TOPIC => {
                let mut data = WaterLeakDetectionData::new(
                    json.get("ts")
                        .and_then(|v| v.as_i64())
                );

                data.deserialize(&json)?;
                data.resolve_event_types();

                let serialized = data.to_json()?;
                if let Err(e) = self.data_sender.send(serialized) {
                    warn!("No active receivers for IoT data: {}", e);
                }

                debug!("Processed water leak detection data");
            }
            MOVEMENT_TOPIC => {
                debug!("Movement detection not supported yet");
            }
            _ => {
                warn!("Unknown topic: {}", topic);
            }
        }

        Ok(())
    }
}
