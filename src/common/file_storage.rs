use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use std::path::PathBuf;
use tokio::fs::{self, OpenOptions};
use tokio::io::AsyncWriteExt;
use tracing::{debug, error};

/// File storage for IoT data with daily rotation
#[derive(Debug, Clone)]
pub struct FileStorage {
    base_dir: PathBuf,
}

impl FileStorage {
    pub fn new(dir: &str) -> Result<Self> {
        let base_dir = std::env::current_dir()?.join(dir);
        debug!("Initializing FileStorage with base_dir: {:?}", base_dir);

        // Create directory if it doesn't exist
        std::fs::create_dir_all(&base_dir)
            .with_context(|| format!("Failed to create directory: {:?}", base_dir))?;

        Ok(Self { base_dir })
    }

    /// Get the file path for a given timestamp (daily rotation)
    fn get_file_path(&self, timestamp: i64) -> PathBuf {
        let dt = DateTime::from_timestamp_millis(timestamp)
            .unwrap_or_else(|| Utc::now());
        let date_str = dt.format("%Y-%m-%d").to_string();
        self.base_dir.join(format!("{}.jsonl", date_str))
    }

    /// Append data to a file (with newline)
    pub async fn append_file(&self, timestamp: i64, content: &str) -> Result<()> {
        let file_path = self.get_file_path(timestamp);

        match self.write_to_file(&file_path, content).await {
            Ok(_) => {
                debug!("Successfully appended to file: {:?}", file_path);
                Ok(())
            }
            Err(e) => {
                error!("Failed to append to file {:?}: {}", file_path, e);
                Err(e)
            }
        }
    }

    async fn write_to_file(&self, file_path: &PathBuf, content: &str) -> Result<()> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(file_path)
            .await
            .with_context(|| format!("Failed to open file: {:?}", file_path))?;

        file.write_all(content.as_bytes()).await?;
        file.write_all(b"\n").await?;
        file.flush().await?;

        Ok(())
    }

    /// Read all contents from a file
    pub async fn read_file(&self, file_path: &PathBuf) -> Result<String> {
        debug!("Reading file: {:?}", file_path);
        fs::read_to_string(file_path)
            .await
            .with_context(|| format!("Failed to read file: {:?}", file_path))
    }

    /// List all files in the storage directory
    pub async fn read_dir(&self) -> Result<Vec<PathBuf>> {
        debug!("Reading directory: {:?}", self.base_dir);
        let mut entries = fs::read_dir(&self.base_dir)
            .await
            .with_context(|| format!("Failed to read directory: {:?}", self.base_dir))?;

        let mut files = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            if entry.file_type().await?.is_file() {
                files.push(entry.path());
            }
        }

        files.sort();
        Ok(files)
    }

    /// Get the base directory path
    pub fn get_base_dir(&self) -> &PathBuf {
        &self.base_dir
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_file_storage_creation() {
        let storage = FileStorage::new("test_storage").unwrap();
        assert!(storage.get_base_dir().exists());

        // Cleanup
        tokio::fs::remove_dir_all("test_storage").await.ok();
    }

    #[tokio::test]
    async fn test_append_and_read() {
        let storage = FileStorage::new("test_storage").unwrap();
        let timestamp = Utc::now().timestamp_millis();

        storage
            .append_file(timestamp, r#"{"test": "data"}"#)
            .await
            .unwrap();

        let files = storage.read_dir().await.unwrap();
        assert!(!files.is_empty());

        // Cleanup
        tokio::fs::remove_dir_all("test_storage").await.ok();
    }
}
