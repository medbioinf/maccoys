// std imports
use std::rc::Rc;

// 3rd party imports
use dioxus::{document, prelude::*};
use maccoys_exchange_entities::results_api::{PsmCollection, PsmCollectionTooLarge};

/// Name of the request header with which the frontend announces its memory budget
const MAX_SIZE_HEADER: &str = "x-max-size";
/// Key of the memory budget in the browser's `localStorage`
const BUDGET_STORAGE_KEY: &str = "maccoys.psm_budget_mb";
/// Budget used if the user never chose one and the browser doesn't report its device memory
const FALLBACK_BUDGET_MB: usize = 512;
/// Number of PSM collections kept in memory. Collections can be hundreds of MB, so keep few.
const CACHE_ENTRIES: usize = 2;

/// Identifies a precursor: `(search_uuid, ms_run_name, spectrum_id, precursor_id)`, decoded.
pub type PrecursorKey = (String, String, String, String);

/// Outcome of loading a PSM collection
#[derive(Clone)]
pub enum PsmLoad {
    Ready(Rc<PsmCollection>),
    /// The collection does not fit into the memory budget
    TooLarge(PsmCollectionTooLarge),
    Error(String),
}

/// Holds the most recently used PSM collections in browser memory and the memory budget
/// (in MB) a single collection may use. Provide it once with [`use_psm_store_provider`]
/// above the router so it survives navigation.
#[derive(Clone, Copy, PartialEq)]
pub struct PsmStore {
    cache: Signal<Vec<(PrecursorKey, Rc<PsmCollection>)>>,
    budget_mb: Signal<usize>,
}

/// Creates the [`PsmStore`] and provides it as context.
pub fn use_psm_store_provider() -> PsmStore {
    use_context_provider(|| {
        let store = PsmStore {
            cache: Signal::new(Vec::new()),
            budget_mb: Signal::new(FALLBACK_BUDGET_MB),
        };
        // Browsers offer no API for the memory that is left, so the budget is a setting:
        // the stored user choice, else derived from the reported device memory (Chromium only).
        let mut budget_mb = store.budget_mb;
        spawn(async move {
            let result = document::eval(&format!(
                "const stored = parseInt(localStorage.getItem('{BUDGET_STORAGE_KEY}'));\
                 return [Number.isFinite(stored) ? stored : null, navigator.deviceMemory ?? null];"
            ))
            .await;
            if let Ok(value) = result {
                let stored = value.get(0).and_then(|v| v.as_u64());
                let device_gb = value.get(1).and_then(|v| v.as_f64());
                if let Some(stored) = stored {
                    budget_mb.set(stored as usize);
                } else if let Some(device_gb) = device_gb {
                    // an eighth of the device memory, at least the fallback
                    budget_mb.set(((device_gb * 1024.0 / 8.0) as usize).max(FALLBACK_BUDGET_MB));
                }
            }
        });
        store
    })
}

impl PsmStore {
    /// Memory budget in MB (reading it subscribes the caller).
    pub fn budget_mb(&self) -> usize {
        (self.budget_mb)()
    }

    /// Sets the memory budget in MB and remembers it in `localStorage`.
    pub fn set_budget_mb(&self, megabytes: usize) {
        let mut budget_mb = self.budget_mb;
        budget_mb.set(megabytes);
        spawn(async move {
            let _ = document::eval(&format!(
                "localStorage.setItem('{BUDGET_STORAGE_KEY}', '{megabytes}');"
            ))
            .await;
        });
    }

    /// Returns the collection of the precursor from the cache or fetches it.
    ///
    /// `url` is the precursor endpoint of the results API. The budget is sent along, the
    /// server refuses to send collections that need more memory.
    ///
    pub async fn load(&self, key: PrecursorKey, url: String) -> PsmLoad {
        let mut cache = self.cache;
        let cached_position = cache.peek().iter().position(|(k, _)| *k == key);
        if let Some(position) = cached_position {
            // move to the front (most recently used)
            let mut entries = cache.write();
            let entry = entries.remove(position);
            let collection = entry.1.clone();
            entries.insert(0, entry);
            return PsmLoad::Ready(collection);
        }

        let max_bytes = self.budget_mb.peek().saturating_mul(1024 * 1024);
        match Self::fetch(&url, max_bytes).await {
            Ok(PsmLoad::Ready(collection)) => {
                let mut entries = cache.write();
                entries.insert(0, (key, collection.clone()));
                entries.truncate(CACHE_ENTRIES);
                PsmLoad::Ready(collection)
            }
            Ok(other) => other,
            Err(err) => PsmLoad::Error(err),
        }
    }

    async fn fetch(url: &str, max_bytes: usize) -> Result<PsmLoad, String> {
        let response = reqwest::Client::new()
            .get(url)
            .header(MAX_SIZE_HEADER, max_bytes.to_string())
            .send()
            .await
            .map_err(|err| err.to_string())?;

        if response.status() == reqwest::StatusCode::PAYLOAD_TOO_LARGE {
            let too_large = response
                .json::<PsmCollectionTooLarge>()
                .await
                .map_err(|err| err.to_string())?;
            return Ok(PsmLoad::TooLarge(too_large));
        }
        if !response.status().is_success() {
            return Err(format!("server answered {}", response.status()));
        }

        let bytes = response.bytes().await.map_err(|err| err.to_string())?;
        let collection = PsmCollection::from_postcard(&bytes).map_err(|err| err.to_string())?;
        Ok(PsmLoad::Ready(Rc::new(collection)))
    }
}
