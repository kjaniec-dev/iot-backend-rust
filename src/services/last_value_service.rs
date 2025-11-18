use anyhow::Result;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};
use tracing::{debug, info};

use crate::models::IotDataType;

pub struct LastValueService {
    values: Arc<RwLock<HashMap<String, Value>>>,
    pub value_sender: broadcast::Sender<Value>,
}

impl LastValueService {
    pub fn new() -> (Self, broadcast::Receiver<Value>) {
        info!("Initializing LastValueService");

        let values = Arc::new(RwLock::new(HashMap::new()));
        let (value_sender, value_receiver) = broadcast::channel(100);

        (
            Self {
                values,
                value_sender,
            },
            value_receiver,
        )
    }

    pub async fn process_data(&self, mut data_receiver: broadcast::Receiver<Value>) {
        info!("Starting last value processing loop");

        while let Ok(data) = data_receiver.recv().await {
            if let Err(e) = self.on_receive(data).await {
                tracing::error!("Error processing last value: {}", e);
            }
        }
    }

    async fn on_receive(&self, data: Value) -> Result<()> {
        debug!("Received data for last value update");

        let data_type = data
            .get("type")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .to_string();

        debug!("Setting last value for type: {}", data_type);

        let mut values = self.values.write().await;
        values.insert(data_type.clone(), data.clone());
        drop(values);

        // Emit to WebSocket listeners
        if let Err(e) = self.value_sender.send(data) {
            debug!("No active receivers for last value: {}", e);
        }

        Ok(())
    }

    pub async fn get(&self, data_type: &str) -> Option<Value> {
        let values = self.values.read().await;
        values.get(data_type).cloned()
    }

    pub async fn get_all(&self) -> Vec<Value> {
        let values = self.values.read().await;
        values.values().cloned().collect()
    }
}
