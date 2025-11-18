use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::iot_data::{IotData, IotDataBase, IotDataType};
use super::iot_data_event::EventType;

// Threshold constants matching TypeScript version
const HUMIDITY_THRESHOLD: f64 = 75.0;
const WATER_LEVEL_THRESHOLD: f64 = 1.0;
const TEMPERATURE_THRESHOLD: f64 = 50.0;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WaterLeakDetectionData {
    #[serde(flatten)]
    pub base: IotDataBase,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub humidity: Option<f64>,
    #[serde(rename = "heatIndex", skip_serializing_if = "Option::is_none")]
    pub heat_index: Option<f64>,
    #[serde(rename = "waterLevel", skip_serializing_if = "Option::is_none")]
    pub water_level: Option<f64>,
}

impl WaterLeakDetectionData {
    pub fn new(ts: Option<i64>) -> Self {
        Self {
            base: IotDataBase::new(IotDataType::WaterLeakDetection, ts),
            temperature: None,
            humidity: None,
            heat_index: None,
            water_level: None,
        }
    }

    pub fn get_temperature(&self) -> Option<f64> {
        self.temperature
    }

    pub fn get_humidity(&self) -> Option<f64> {
        self.humidity
    }

    pub fn get_water_level(&self) -> Option<f64> {
        self.water_level
    }

    pub fn get_heat_index(&self) -> Option<f64> {
        self.heat_index
    }
}

impl IotData for WaterLeakDetectionData {
    fn get_type(&self) -> IotDataType {
        self.base.data_type
    }

    fn get_timestamp(&self) -> i64 {
        self.base.ts
    }

    fn get_event_types(&self) -> &[EventType] {
        &self.base.event_types
    }

    fn deserialize(&mut self, json: &Value) -> anyhow::Result<()> {
        if let Some(temp) = json.get("temperature") {
            self.temperature = temp.as_f64();
        }
        if let Some(hum) = json.get("humidity") {
            self.humidity = hum.as_f64();
        }
        if let Some(hi) = json.get("heatIndex") {
            self.heat_index = hi.as_f64();
        }
        if let Some(wl) = json.get("waterLevel") {
            self.water_level = wl.as_f64();
        }
        Ok(())
    }

    fn resolve_event_types(&mut self) {
        let mut events = Vec::new();

        // Check water level threshold
        if let Some(wl) = self.water_level {
            if wl > WATER_LEVEL_THRESHOLD {
                events.push(EventType::HighWaterLevelEvent);
            }
        }

        // Check temperature threshold
        if let Some(temp) = self.temperature {
            if temp > TEMPERATURE_THRESHOLD {
                events.push(EventType::HighTemperatureEvent);
            }
        }

        // Check humidity threshold
        if let Some(hum) = self.humidity {
            if hum > HUMIDITY_THRESHOLD {
                events.push(EventType::HighHumidityEvent);
            }
        }

        self.base.event_types = events;
    }

    fn to_json(&self) -> anyhow::Result<Value> {
        Ok(serde_json::to_value(self)?)
    }

    fn clone_box(&self) -> Box<dyn IotData> {
        Box::new(self.clone())
    }
}
