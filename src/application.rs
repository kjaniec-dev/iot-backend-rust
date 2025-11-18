use anyhow::Result;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tracing::info;

use crate::client::MqttClient;
use crate::server::IotServer;
use crate::services::{EventsService, IotDataService, LastValueService};

const NO_DATA_TIMEOUT_SECONDS: u64 = 60; // 1 minute

pub struct Application {
    mqtt_client: MqttClient,
    iot_data_service: Arc<IotDataService>,
    events_service: Arc<EventsService>,
    last_value_service: Arc<LastValueService>,
    server: IotServer,
}

impl Application {
    pub async fn new() -> Result<Self> {
        info!("Initializing Application");

        // Create services
        let (iot_data_service, iot_data_receiver) = IotDataService::new().await?;
        let iot_data_service = Arc::new(iot_data_service);

        let (events_service, events_receiver) = EventsService::new().await?;
        let events_service = Arc::new(events_service);

        let (last_value_service, last_value_receiver) = LastValueService::new();
        let last_value_service = Arc::new(last_value_service);

        // Create MQTT client
        let (mqtt_client, mqtt_data_receiver) = MqttClient::new()?;

        // Create server
        let server = IotServer::new(
            events_service.clone(),
            last_value_service.clone(),
            last_value_service.value_sender.subscribe(),
        );

        // Wire up the data flow
        // MQTT -> IotDataService
        let iot_data_service_clone = iot_data_service.clone();
        tokio::spawn(async move {
            iot_data_service_clone.process_data(mqtt_data_receiver).await;
        });

        // IotDataService -> EventsService
        let events_service_clone = events_service.clone();
        let iot_data_receiver_for_events = iot_data_service.data_sender.subscribe();
        tokio::spawn(async move {
            events_service_clone
                .process_data(iot_data_receiver_for_events)
                .await;
        });

        // IotDataService -> LastValueService
        let last_value_service_clone = last_value_service.clone();
        let iot_data_receiver_for_last_value = iot_data_service.data_sender.subscribe();
        tokio::spawn(async move {
            last_value_service_clone
                .process_data(iot_data_receiver_for_last_value)
                .await;
        });

        // Start timeout detection worker
        let events_service_for_timeout = events_service.clone();
        let iot_data_receiver_for_timeout = iot_data_service.data_sender.subscribe();
        tokio::spawn(async move {
            timeout_worker(events_service_for_timeout, iot_data_receiver_for_timeout).await;
        });

        Ok(Self {
            mqtt_client,
            iot_data_service,
            events_service,
            last_value_service,
            server,
        })
    }

    pub async fn run(self) -> Result<()> {
        info!("Starting Application");

        let mqtt_client = self.mqtt_client;
        let server = self.server;

        // Start MQTT client in background
        tokio::spawn(async move {
            if let Err(e) = mqtt_client.start().await {
                tracing::error!("MQTT client error: {}", e);
            }
        });

        // Start HTTP/WebSocket server (this blocks until shutdown)
        server.start().await
    }
}

/// Timeout detection worker that triggers NoDataReceivedEvent after 1 minute of inactivity
async fn timeout_worker(
    events_service: Arc<EventsService>,
    mut data_receiver: broadcast::Receiver<serde_json::Value>,
) {
    info!("Starting timeout detection worker");

    loop {
        // Wait for data or timeout
        let result = tokio::time::timeout(
            Duration::from_secs(NO_DATA_TIMEOUT_SECONDS),
            data_receiver.recv(),
        )
        .await;

        match result {
            Ok(Ok(_data)) => {
                // Data received - clear no data event if present
                if let Err(e) = events_service.handle_data_received().await {
                    tracing::error!("Error handling data received: {}", e);
                }
            }
            Err(_) => {
                // Timeout - no data received for 1 minute
                info!("No data received for {} seconds", NO_DATA_TIMEOUT_SECONDS);
                if let Err(e) = events_service.handle_no_data_timeout().await {
                    tracing::error!("Error handling no data timeout: {}", e);
                }
            }
            Ok(Err(broadcast::error::RecvError::Lagged(skipped))) => {
                tracing::warn!("Timeout worker lagged, skipped {} messages", skipped);
            }
            Ok(Err(broadcast::error::RecvError::Closed)) => {
                tracing::warn!("Data channel closed, stopping timeout worker");
                break;
            }
        }
    }
}
