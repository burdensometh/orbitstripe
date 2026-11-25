use orbitstripe::{DeviceGeometry, Store, StoreConfig};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(1);

pub struct TempStore {
    pub root: PathBuf,
}

impl TempStore {
    pub fn new(label: &str) -> Self {
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!("orbitstripe-{}-{}-{}", std::process::id(), id, label));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        Self { root }
    }

    pub fn config(&self) -> StoreConfig {
        let mut config = StoreConfig::default();
        config.geometry = DeviceGeometry { zone_count: 6, zone_capacity: 4096, block_size: 512, max_open_zones: 2 };
        config.append_policy.reserve_empty_zones = 1;
        config.reclaim_policy.minimum_dead_bytes = 1;
        config.reclaim_policy.minimum_garbage_ratio_millis = 1;
        config
    }

    pub fn create(&self) -> Store { Store::create(&self.root, self.config()).unwrap() }
}

impl Drop for TempStore {
    fn drop(&mut self) { let _ = fs::remove_dir_all(&self.root); }
}

