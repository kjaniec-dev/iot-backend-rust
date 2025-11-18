use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EventType {
    // Threshold events
    HighHumidityEvent,
    HighTemperatureEvent,
    HighWaterLevelEvent,
    NoDataReceivedEvent,
    // Restored events
    HumidityRestoredEvent,
    TemperatureRestoredEvent,
    WaterLevelRestoredEvent,
    DataReceived,
}

impl EventType {
    pub fn is_threshold_event(&self) -> bool {
        matches!(
            self,
            EventType::HighHumidityEvent
                | EventType::HighTemperatureEvent
                | EventType::HighWaterLevelEvent
                | EventType::NoDataReceivedEvent
        )
    }

    pub fn is_restored_event(&self) -> bool {
        matches!(
            self,
            EventType::HumidityRestoredEvent
                | EventType::TemperatureRestoredEvent
                | EventType::WaterLevelRestoredEvent
                | EventType::DataReceived
        )
    }

    pub fn get_restoration_event(&self) -> Option<EventType> {
        match self {
            EventType::HighHumidityEvent => Some(EventType::HumidityRestoredEvent),
            EventType::HighTemperatureEvent => Some(EventType::TemperatureRestoredEvent),
            EventType::HighWaterLevelEvent => Some(EventType::WaterLevelRestoredEvent),
            EventType::NoDataReceivedEvent => Some(EventType::DataReceived),
            _ => None,
        }
    }

    pub fn get_threshold_event(&self) -> Option<EventType> {
        match self {
            EventType::HumidityRestoredEvent => Some(EventType::HighHumidityEvent),
            EventType::TemperatureRestoredEvent => Some(EventType::HighTemperatureEvent),
            EventType::WaterLevelRestoredEvent => Some(EventType::HighWaterLevelEvent),
            EventType::DataReceived => Some(EventType::NoDataReceivedEvent),
            _ => None,
        }
    }
}

/// Event data structure containing event type and associated IoT data
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IotDataEvent {
    #[serde(rename = "type")]
    pub event_type: EventType,
    pub data: serde_json::Value,
}

impl IotDataEvent {
    pub fn new(event_type: EventType, data: serde_json::Value) -> Self {
        Self { event_type, data }
    }
}

/// Get mapping between threshold and restoration event types
pub fn get_threshold_restoration_mapping() -> HashMap<EventType, EventType> {
    let mut map = HashMap::new();
    map.insert(
        EventType::HighHumidityEvent,
        EventType::HumidityRestoredEvent,
    );
    map.insert(
        EventType::HighTemperatureEvent,
        EventType::TemperatureRestoredEvent,
    );
    map.insert(
        EventType::HighWaterLevelEvent,
        EventType::WaterLevelRestoredEvent,
    );
    map.insert(EventType::NoDataReceivedEvent, EventType::DataReceived);
    map
}
