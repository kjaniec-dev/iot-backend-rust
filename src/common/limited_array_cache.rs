use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::debug;

/// A limited-size array cache that removes half of the items when capacity is exceeded
/// This matches the behavior of the TypeScript LimitedArrayCache
#[derive(Debug, Clone)]
pub struct LimitedArrayCache<T> {
    items: Arc<RwLock<Vec<T>>>,
    size: usize,
}

impl<T: Clone> LimitedArrayCache<T> {
    pub fn new(size: usize) -> Self {
        debug!("Creating LimitedArrayCache with size: {}", size);
        Self {
            items: Arc::new(RwLock::new(Vec::new())),
            size,
        }
    }

    /// Add items to the cache
    /// When capacity is exceeded, removes the first half of existing items
    pub async fn add(&self, mut new_items: Vec<T>) {
        let mut items = self.items.write().await;

        // If adding new items would exceed capacity, remove first half
        if items.len() + new_items.len() > self.size {
            let half = items.len() / 2;
            debug!(
                "Cache capacity exceeded. Removing first {} items from cache",
                half
            );
            items.drain(0..half);
        }

        items.append(&mut new_items);
        debug!("Added items to cache. Current size: {}", items.len());
    }

    /// Get the current number of items in the cache
    pub async fn length(&self) -> usize {
        self.items.read().await.len()
    }

    /// Get all items in the cache
    pub async fn get_items(&self) -> Vec<T> {
        self.items.read().await.clone()
    }

    /// Get the last (most recent) item in the cache
    pub async fn get_last(&self) -> Option<T> {
        self.items.read().await.last().cloned()
    }

    /// Clear all items from the cache
    pub async fn clear(&self) {
        self.items.write().await.clear();
        debug!("Cache cleared");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_limited_array_cache_basic() {
        let cache = LimitedArrayCache::new(10);
        cache.add(vec![1, 2, 3]).await;
        assert_eq!(cache.length().await, 3);
    }

    #[tokio::test]
    async fn test_limited_array_cache_overflow() {
        let cache = LimitedArrayCache::new(10);
        cache.add(vec![1, 2, 3, 4, 5, 6, 7, 8]).await;
        cache.add(vec![9, 10, 11, 12]).await;

        let items = cache.get_items().await;
        // Should have removed first 4 items (half of 8), then added 4 more
        assert_eq!(items.len(), 8);
        assert_eq!(items[0], 5); // First item should be 5 (1-4 removed)
    }

    #[tokio::test]
    async fn test_get_last() {
        let cache = LimitedArrayCache::new(10);
        cache.add(vec![1, 2, 3]).await;
        assert_eq!(cache.get_last().await, Some(3));
    }
}
