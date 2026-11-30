use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::RwLock;

use pipette_store::CatalogStore;

use pipette_core::benchmark::{Benchmark, with_session_entry};
use pipette_plan_types::BenchmarkId;

struct CachedState {
    catalog: Arc<HashMap<BenchmarkId, Benchmark>>,
    loaded_at: Instant,
}

/// Holds the public entries from the store and the built-in session entry.
/// The next read after `ttl` expires reloads the stored entries.
pub struct CatalogCache {
    state: RwLock<CachedState>,
    catalog_store: Arc<dyn CatalogStore>,
    ttl: Duration,
}

impl CatalogCache {
    pub fn new(
        catalog_store: Arc<dyn CatalogStore>,
        initial_catalog: HashMap<BenchmarkId, Benchmark>,
        ttl: Duration,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            state: RwLock::new(CachedState {
                catalog: Arc::new(with_session_entry(initial_catalog)?),
                loaded_at: Instant::now(),
            }),
            catalog_store,
            ttl,
        })
    }

    pub async fn get(&self) -> anyhow::Result<Arc<HashMap<BenchmarkId, Benchmark>>> {
        {
            let state = self.state.read().await;
            if state.loaded_at.elapsed() < self.ttl {
                return Ok(state.catalog.clone());
            }
        }

        let mut state = self.state.write().await;
        // Double-check: another request may have reloaded while we waited
        if state.loaded_at.elapsed() < self.ttl {
            return Ok(state.catalog.clone());
        }

        let catalog = with_session_entry(self.catalog_store.load_catalog().await?)?;
        tracing::debug!(count = catalog.len(), "reloaded benchmark catalog");
        let catalog = Arc::new(catalog);
        state.catalog = catalog.clone();
        state.loaded_at = Instant::now();
        Ok(catalog)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use pipette_core::benchmark::{SESSION_BENCHMARK_ID, session_benchmark};
    use pipette_core::config::{Config, StorageConfig};

    use super::*;

    /// The session entry is in the first catalog and in each reload: a TTL of
    /// zero reloads from the store on every read.
    #[rstest]
    #[case::first_load(Duration::from_secs(3600))]
    #[case::reload(Duration::ZERO)]
    #[tokio::test]
    async fn every_catalog_holds_the_session_entry(#[case] ttl: Duration) -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::create_dir_all(dir.path().join("benchmarks"))?;
        std::fs::write(
            dir.path().join("benchmarks/prefill_throughput_256.toml"),
            "benchmark_type = \"prefill_throughput\"\nparameter_prefill_tokens = 256",
        )?;
        let stores = pipette_store_fs::build_local_fs_stores(
            &Config {
                storage: StorageConfig::local_fs(dir.path().to_path_buf()),
                auth_storage: StorageConfig::local_fs(dir.path().to_path_buf()),
                ..Config::default()
            },
            pipette_store_testkit::no_queue(),
        )?;
        let initial = stores.catalog.load_catalog().await?;
        let cache = CatalogCache::new(stores.catalog, initial, ttl)?;

        let catalog = cache.get().await?;
        let session = catalog.get(&BenchmarkId::try_new(SESSION_BENCHMARK_ID)?);
        anyhow::ensure!(session == Some(&session_benchmark()?));
        anyhow::ensure!(catalog.contains_key(&BenchmarkId::try_new("prefill_throughput_256")?));
        anyhow::ensure!(catalog.len() == 2);
        Ok(())
    }
}
