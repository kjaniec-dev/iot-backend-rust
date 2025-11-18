use anyhow::Result;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};
use tracing::{debug, error, info};

use crate::common::{FileStorage, LimitedArrayCache};
use crate::models::{EventType, IotDataEvent};

const MAX_EVENTS: usize = 100;

pub struct EventsService {
    event_cache: LimitedArrayCache<IotDataEvent>,
    current_events: Arc<RwLock<HashMap<EventType, IotDataEvent>>>,
    storage: FileStorage,
    event_sender: broadcast::Sender<IotDataEvent>,
    no_data_event_sender: broadcast::Sender<EventType>,
}

impl EventsService {
    pub async fn new() -> Result<(Self, broadcast::Receiver<IotDataEvent>)> {
        info!("Initializing EventsService");

        let event_cache = LimitedArrayCache::new(MAX_EVENTS);
        let current_events = Arc::new(RwLock::new(HashMap::new()));
        let storage = FileStorage::new("events")?;
        let (event_sender, event_receiver) = broadcast::channel(100);
        let (no_data_event_sender, _) = broadcast::channel(10);

        let service = Self {
            event_cache,
            current_events,
            storage,
            event_sender,
            no_data_event_sender,
        };

        // Load historical events
        service.load_historical_events().await?;

        Ok((service, event_receiver))
    }

    async fn load_historical_events(&self) -> Result<()> {
        info!("Loading historical events from files");

        let files = self.storage.read_dir().await?;
        let mut all_events = Vec::new();

        for file_path in files {
            if let Ok(content) = self.storage.read_file(&file_path).await {
                for line in content.lines() {
                    if let Ok(event) = serde_json::from_str::<IotDataEvent>(line) {
                        all_events.push(event);
                    }
                }
            }
        }

        info!("Loaded {} historical events", all_events.len());

        // Rebuild current_events map from historical data
        let mut current_events = self.current_events.write().await;
        for event in &all_events {
            if event.event_type.is_threshold_event() {
                current_events.insert(event.event_type.clone(), event.clone());
            } else if event.event_type.is_restored_event() {
                if let Some(threshold_event) = event.event_type.get_threshold_event() {
                    current_events.remove(&threshold_event);
                }
            }
        }
        drop(current_events);

        self.event_cache.add(all_events).await;

        Ok(())
    }

    pub async fn process_data(&self, mut data_receiver: broadcast::Receiver<Value>) {
        info!("Starting events processing loop");

        while let Ok(data) = data_receiver.recv().await {
            if let Err(e) = self.handle_iot_data(data).await {
                error!("Error processing event data: {}", e);
            }
        }
    }

    async fn handle_iot_data(&self, data: Value) -> Result<()> {
        debug!("Processing IoT data for events");

        // Extract event types from the data
        let event_types = data
            .get("eventTypes")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| serde_json::from_value::<EventType>(v.clone()).ok())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        debug!("Found {} event types in data", event_types.len());

        // Process each threshold event
        for event_type in &event_types {
            if event_type.is_threshold_event() {
                self.handle_threshold_event(event_type.clone(), data.clone())
                    .await?;
            }
        }

        // Check for restoration events (when thresholds are no longer exceeded)
        self.check_restoration_events(&event_types, data.clone())
            .await?;

        Ok(())
    }

    async fn handle_threshold_event(&self, event_type: EventType, data: Value) -> Result<()> {
        let mut current_events = self.current_events.write().await;

        // Only add if not already present
        if !current_events.contains_key(&event_type) {
            debug!("New threshold event detected: {:?}", event_type);

            let event = IotDataEvent::new(event_type.clone(), data);
            current_events.insert(event_type, event.clone());

            // Save to cache and storage
            self.save_event(event).await?;
        }

        Ok(())
    }

    async fn check_restoration_events(&self, event_types: &[EventType], data: Value) -> Result<()> {
        let mut current_events = self.current_events.write().await;
        let active_threshold_events: Vec<EventType> = current_events.keys().cloned().collect();

        for threshold_event in active_threshold_events {
            // If the threshold event is no longer in the current data, it's been restored
            if !event_types.contains(&threshold_event) {
                if let Some(restoration_event_type) = threshold_event.get_restoration_event() {
                    debug!(
                        "Threshold restored: {:?} -> {:?}",
                        threshold_event, restoration_event_type
                    );

                    let event = IotDataEvent::new(restoration_event_type, data.clone());
                    current_events.remove(&threshold_event);

                    // Save restoration event
                    drop(current_events);
                    self.save_event(event).await?;
                    current_events = self.current_events.write().await;
                }
            }
        }

        Ok(())
    }

    async fn save_event(&self, event: IotDataEvent) -> Result<()> {
        // Add to cache
        self.event_cache.add(vec![event.clone()]).await;

        // Get timestamp from event data
        let timestamp = event
            .data
            .get("ts")
            .and_then(|v| v.as_i64())
            .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());

        // Save to file
        let json_str = serde_json::to_string(&event)?;
        self.storage.append_file(timestamp, &json_str).await?;

        // Emit to listeners
        if let Err(e) = self.event_sender.send(event) {
            debug!("No active receivers for event: {}", e);
        }

        Ok(())
    }

    pub async fn handle_no_data_timeout(&self) -> Result<()> {
        info!("No data received timeout triggered");

        let mut current_events = self.current_events.write().await;

        if !current_events.contains_key(&EventType::NoDataReceivedEvent) {
            let event = IotDataEvent::new(
                EventType::NoDataReceivedEvent,
                serde_json::json!({
                    "ts": chrono::Utc::now().timestamp_millis(),
                    "type": "waterLeakDetection"
                }),
            );

            current_events.insert(EventType::NoDataReceivedEvent, event.clone());
            drop(current_events);

            self.save_event(event).await?;
        }

        Ok(())
    }

    pub async fn handle_data_received(&self) -> Result<()> {
        debug!("Data received - clearing no data event if present");

        let mut current_events = self.current_events.write().await;

        if current_events.contains_key(&EventType::NoDataReceivedEvent) {
            let event = IotDataEvent::new(
                EventType::DataReceived,
                serde_json::json!({
                    "ts": chrono::Utc::now().timestamp_millis(),
                    "type": "waterLeakDetection"
                }),
            );

            current_events.remove(&EventType::NoDataReceivedEvent);
            drop(current_events);

            self.save_event(event).await?;
        }

        Ok(())
    }

    pub async fn get_all_events(&self) -> Vec<IotDataEvent> {
        self.event_cache.get_items().await
    }

    pub async fn get_current_events(&self) -> Vec<IotDataEvent> {
        let current_events = self.current_events.read().await;
        current_events.values().cloned().collect()
    }
}
