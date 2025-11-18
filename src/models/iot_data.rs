use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::iot_data_event::EventType;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum IotDataType {
    WaterLeakDetection,
    MovementDetection,
}

/// Trait representing generic IoT data with common functionality
pub trait IotData: Send + Sync {
    /// Get the data type
    fn get_type(&self) -> IotDataType;

    /// Get the timestamp
    fn get_timestamp(&self) -> i64;

    /// Get event types associated with this data
    fn get_event_types(&self) -> &[EventType];

    /// Deserialize data from JSON
    fn deserialize(&mut self, json: &Value) -> anyhow::Result<()>;

    /// Resolve event types based on data values
    fn resolve_event_types(&mut self);

    /// Serialize to JSON
    fn to_json(&self) -> anyhow::Result<Value>;

    /// Clone as boxed trait object
    fn clone_box(&self) -> Box<dyn IotData>;
}

/// Base structure for IoT data with common fields
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IotDataBase {
    #[serde(rename = "type")]
    pub data_type: IotDataType,
    pub ts: i64,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub event_types: Vec<EventType>,
}

impl IotDataBase {
    pub fn new(data_type: IotDataType, ts: Option<i64>) -> Self {
        let timestamp = match ts {
            Some(t) if t > 10_000_000_000 => t, // Already in milliseconds
            Some(t) => t * 1000,                 // Convert seconds to milliseconds
            None => Utc::now().timestamp_millis(),
        };

        Self {
            data_type,
            ts: timestamp,
            event_types: Vec::new(),
        }
    }
}
