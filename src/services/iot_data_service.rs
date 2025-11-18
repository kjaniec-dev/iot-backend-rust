use anyhow::Result;
use serde_json::Value;
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

use crate::common::{FileStorage, LimitedArrayCache};
use crate::models::{IotDataType, WaterLeakDetectionData};

const MAX_ITEMS: usize = 20_000;

pub struct IotDataService {
    cache: LimitedArrayCache<Value>,
    storage: FileStorage,
    pub data_sender: broadcast::Sender<Value>,
}

impl IotDataService {
    pub async fn new() -> Result<(Self, broadcast::Receiver<Value>)> {
        info!("Initializing IotDataService");

        let cache = LimitedArrayCache::new(MAX_ITEMS);
        let storage = FileStorage::new("iot")?;
        let (data_sender, data_receiver) = broadcast::channel(100);

        let service = Self {
            cache,
            storage,
            data_sender,
        };

        // Load historical data
        service.load_historical_data().await?;

        Ok((service, data_receiver))
    }

    async fn load_historical_data(&self) -> Result<()> {
        info!("Loading historical IoT data from files");

        let files = self.storage.read_dir().await?;
        let mut all_data = Vec::new();

        for file_path in files {
            if let Ok(content) = self.storage.read_file(&file_path).await {
                for line in content.lines() {
                    if let Ok(json) = serde_json::from_str::<Value>(line) {
                        all_data.push(json);
                    }
                }
            }
        }

        info!("Loaded {} historical IoT data records", all_data.len());
        self.cache.add(all_data).await;

        Ok(())
    }

    pub async fn process_data(&self, mut data_receiver: broadcast::Receiver<Value>) {
        info!("Starting IoT data processing loop");

        while let Ok(data) = data_receiver.recv().await {
            if let Err(e) = self.on_receive(data).await {
                error!("Error processing IoT data: {}", e);
            }
        }
    }

    async fn on_receive(&self, data: Value) -> Result<()> {
        debug!("Received IoT data for processing");

        // Validate data type
        let data_type = data
            .get("type")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown");

        if data_type != "waterLeakDetection" {
            warn!("Unsupported data type: {}", data_type);
            return Ok(());
        }

        // Get timestamp
        let timestamp = data.get("ts").and_then(|v| v.as_i64()).unwrap_or(0);

        // Check if this data is newer than the last received
        if let Some(last_data) = self.cache.get_last().await {
            let last_ts = last_data.get("ts").and_then(|v| v.as_i64()).unwrap_or(0);
            if timestamp <= last_ts {
                debug!(
                    "Ignoring out-of-order data. Current: {}, Last: {}",
                    timestamp, last_ts
                );
                return Ok(());
            }
        }

        // Add to cache
        self.cache.add(vec![data.clone()]).await;

        // Save to file
        let json_str = serde_json::to_string(&data)?;
        self.storage.append_file(timestamp, &json_str).await?;

        // Emit to listeners
        if let Err(e) = self.data_sender.send(data) {
            debug!("No active receivers for IoT data: {}", e);
        }

        debug!("IoT data processed successfully");
        Ok(())
    }

    pub async fn get_all_data(&self) -> Vec<Value> {
        self.cache.get_items().await
    }
}
