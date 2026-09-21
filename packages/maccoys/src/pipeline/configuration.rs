use std::{num::NonZeroUsize, ops::Deref, path::PathBuf, time::Duration};

use mzscoring::msamanda::score::Configuration as MsAmandaConfiguration;
use mzscoring::xcorr::configuration::Configuration as XcorrConfiguration;

pub const INDEXING_QUEUE_KEY: &str = "index";
pub const SEARCH_SPACE_GENERATION_QUEUE_KEY: &str = "search_space_generation";
pub const IDENTIFICATION_QUEUE_KEY: &str = "identification";
pub const SCORING_QUEUE_KEY: &str = "scoring";
pub const PUBLICATION_QUEUE_KEY: &str = "publication";
pub const ERROR_QUEUE_KEY: &str = "publication";

/// Search paramerter
///
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct SearchParameters {
    /// Maximum charge state to search if charge is not provided by the precursor
    pub max_charge: u8,

    /// Lower mass tolerance in ppm
    pub lower_mass_tolerance_ppm: i64,

    /// Upper mass tolerance in ppm
    pub upper_mass_tolerance_ppm: i64,

    /// Maximum number of variable modifications
    pub max_variable_modifications: usize,

    /// Number of decoys per peptide
    pub decoys_per_peptide: usize,

    /// Score threshold, everything above will be discarded
    pub score_threshold: f64,

    /// If true the FASTA files will be kept
    pub keep_fasta_files: bool,

    pub xcorr: XcorrConfiguration,

    /// Not wired into the identification task yet; defaulted so existing configs that
    /// predate this field still deserialize.
    #[serde(default)]
    pub msamanda: MsAmandaConfiguration,
}

impl SearchParameters {
    /// Create a new default search parameter
    ///
    pub fn new() -> Self {
        Self::default()
    }
}

impl Default for SearchParameters {
    fn default() -> Self {
        Self {
            max_charge: 6,
            lower_mass_tolerance_ppm: 10,
            upper_mass_tolerance_ppm: 10,
            max_variable_modifications: 3,
            decoys_per_peptide: 0,
            score_threshold: 0.1,
            keep_fasta_files: false,
            xcorr: XcorrConfiguration::default(),
            msamanda: MsAmandaConfiguration::default(),
        }
    }
}

/// General task configuration
///
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct TaskConfiguration {
    /// Number of concurrent tasks
    pub num_tasks: usize,
    /// Queue name
    pub queue_name: String,
    /// Queue capacity
    pub queue_capacity: usize,
    /// Optional URL for queues, none is in-memory (only for local runs), can be redis URL or http URL
    pub queue_url: Option<String>,
}

/// Configuration for the search
///
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct SearchSpaceGenerationTaskConfiguration {
    #[serde(flatten)]
    pub general: TaskConfiguration,

    /// Concurrent search, only applied on MultiTask search type
    pub concurrent_searches: NonZeroUsize,

    /// URL to the target database
    pub target_url: String,

    /// Optional URL to the decoy database
    pub decoy_url: Option<String>,

    /// Optional URL to the target lookup database
    pub target_lookup_url: Option<String>,

    /// Global cap on concurrently in-flight search-space-generation messages across the whole
    /// deployment (not just this process), to avoid overwhelming MaCPepDB. `None` (default)
    /// disables the limiter entirely, preserving unbounded behavior.
    #[serde(default)]
    pub max_concurrent: Option<NonZeroUsize>,

    /// Lease timeout for a slot acquired under `max_concurrent`: if a worker holding a slot
    /// dies without releasing it, the slot is reclaimed after this long. Should comfortably
    /// exceed the worst-case time to process one message (all its precursors' MaCPepDB
    /// round-trips). Only relevant when `max_concurrent` is set.
    #[serde(
        default = "default_slot_lease_timeout",
        with = "crate::utils::serde::duration_as_secs"
    )]
    pub slot_lease_timeout: Duration,
}

fn default_slot_lease_timeout() -> Duration {
    Duration::from_secs(600)
}

impl Deref for SearchSpaceGenerationTaskConfiguration {
    type Target = TaskConfiguration;

    fn deref(&self) -> &TaskConfiguration {
        &self.general
    }
}

/// Comet configuration
///
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct IdentificationTaskConfiguration {
    /// General task configuration
    #[serde(flatten)]
    pub general: TaskConfiguration,
    /// Number of threads to use
    pub threads: usize,
}

impl Deref for IdentificationTaskConfiguration {
    type Target = TaskConfiguration;

    fn deref(&self) -> &TaskConfiguration {
        &self.general
    }
}

/// Comet configuration
///
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct ScoringTaskConfiguration {
    /// General task configuration
    #[serde(flatten)]
    pub general: TaskConfiguration,
    /// Number of threads to use
    pub threads: usize,
    /// Number of neighbors to use for the LoOP scoring. Kept small (LoOP/LOF practice is
    /// typically k=10-50) since the underlying crate's memory use for the neighbor-index
    /// buffers scales with `num_psms * neighbors`.
    #[serde(default = "default_scoring_neighbors")]
    pub neighbors: usize,
    /// Fraction (0.0-1.0) of *currently available* system memory a single LoOP scoring call
    /// is allowed to use. Before scoring, the task estimates the memory a spectrum's PSM
    /// collection would need at `neighbors` neighbors (see
    /// `pipeline::tasks::scoring_task::estimate_loop_memory_bytes`) and, if that exceeds this
    /// fraction of the memory available at that moment, truncates the collection to its
    /// highest-`xcorr` rows before scoring. Unlike a fixed PSM-count cap, this scales
    /// automatically with the host's actual memory, so it doesn't need retuning as deployment
    /// hardware changes. See [`Self::effective_memory_safety_margin`] for how concurrent
    /// scoring tasks (`general.num_tasks`) factor in.
    #[serde(default = "default_scoring_memory_safety_margin")]
    pub memory_safety_margin: f64,
}

fn default_scoring_neighbors() -> usize {
    20
}

fn default_scoring_memory_safety_margin() -> f64 {
    0.5
}

impl ScoringTaskConfiguration {
    /// [`Self::memory_safety_margin`] divided by the number of scoring tasks that can run
    /// concurrently (`general.num_tasks`), since each one independently checks *currently
    /// available* memory and could otherwise all decide there's enough room for their own
    /// message at the same time.
    ///
    pub fn effective_memory_safety_margin(&self) -> f64 {
        self.memory_safety_margin / self.general.num_tasks.max(1) as f64
    }
}

impl Deref for ScoringTaskConfiguration {
    type Target = TaskConfiguration;

    fn deref(&self) -> &TaskConfiguration {
        &self.general
    }
}

/// Comet configuration
///
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct QueuingConfiguration {
    /// Directory where queued message payloads are spooled to disk
    pub data_directory: PathBuf,
    /// Message timeout, after which a message is considered failed and requeued
    #[serde(with = "crate::utils::serde::duration_as_secs")]
    pub message_timeout: Duration,
    /// Interval after
    #[serde(with = "crate::utils::serde::duration_as_secs")]
    pub reschedule_check_interval: Duration,
}

impl Default for QueuingConfiguration {
    fn default() -> Self {
        Self {
            data_directory: PathBuf::from(format!(
                "/tmp/{}-queueing-data",
                env!("CARGO_CRATE_NAME")
            )),
            message_timeout: Duration::from_secs(900),
            reschedule_check_interval: Duration::from_secs(60),
        }
    }
}

/// Configuration for the pipeline
///
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct PipelineConfiguration {
    /// Search parameters
    pub search_parameters: SearchParameters,
    /// Index task configuration
    pub index: TaskConfiguration,
    /// Search space generation task configuration
    pub search_space_generation: SearchSpaceGenerationTaskConfiguration,
    /// Identification task configuration
    pub identification: IdentificationTaskConfiguration,
    /// scoring task configuration
    pub scoring: ScoringTaskConfiguration,
    /// Publication task configuration
    pub publication: TaskConfiguration,
    /// Error task configuration
    pub error: TaskConfiguration,
    /// Storage configuration
    pub storage: PipelineStorageConfiguration,
    /// Message timeout, after which a message is considered failed and requeued
    pub queueing: QueuingConfiguration,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PipelineStorageConfiguration {
    /// Seconds after the last access to a flag after which is automatically removed.
    pub time_to_idle: u64,
    pub url: Option<String>,
}

impl PipelineConfiguration {
    /// Create a new default configuration
    ///
    pub fn new() -> Self {
        Self::default()
    }

    pub fn to_remote_entrypoint_configuration(&self) -> RemoteEntypointConfiguration {
        RemoteEntypointConfiguration {
            index: self.index.clone(),
            search_space_generation: self.search_space_generation.clone(),
            identification: self.identification.clone(),
            scoring: self.scoring.clone(),
            publication: self.publication.clone(),
            error: self.error.clone(),
            storage: self.storage.clone(),
            prometheus_base_url: "".to_string(),
            work_directory: PathBuf::new(),
            queueing: self.queueing.clone(),
        }
    }
}

impl Default for PipelineConfiguration {
    fn default() -> Self {
        Self {
            search_parameters: SearchParameters::new(),
            index: TaskConfiguration {
                num_tasks: 1,
                queue_name: INDEXING_QUEUE_KEY.to_string(),
                queue_capacity: 100,
                queue_url: None,
            },
            search_space_generation: SearchSpaceGenerationTaskConfiguration {
                general: TaskConfiguration {
                    num_tasks: 64,
                    queue_name: SEARCH_SPACE_GENERATION_QUEUE_KEY.to_string(),
                    queue_capacity: 100,
                    queue_url: None,
                },
                target_url: "".to_string(),
                concurrent_searches: NonZeroUsize::new(16).unwrap(),
                decoy_url: None,
                target_lookup_url: None,
                max_concurrent: None,
                slot_lease_timeout: default_slot_lease_timeout(),
            },
            identification: IdentificationTaskConfiguration {
                general: TaskConfiguration {
                    num_tasks: 4,
                    queue_name: IDENTIFICATION_QUEUE_KEY.to_string(),
                    queue_capacity: 100,
                    queue_url: None,
                },
                threads: 2,
            },
            scoring: ScoringTaskConfiguration {
                general: TaskConfiguration {
                    num_tasks: 2,
                    queue_name: SCORING_QUEUE_KEY.to_string(),
                    queue_capacity: 100,
                    queue_url: None,
                },
                threads: 1,
                neighbors: default_scoring_neighbors(),
                memory_safety_margin: default_scoring_memory_safety_margin(),
            },
            publication: TaskConfiguration {
                num_tasks: 1,
                queue_name: PUBLICATION_QUEUE_KEY.to_string(),
                queue_capacity: 100,
                queue_url: None,
            },
            error: TaskConfiguration {
                num_tasks: 1,
                queue_name: ERROR_QUEUE_KEY.to_string(),
                queue_capacity: 100,
                queue_url: None,
            },
            storage: PipelineStorageConfiguration {
                time_to_idle: 86_400, // 24 hours
                url: None,
            },
            queueing: QueuingConfiguration::default(),
        }
    }
}

/// Configuration for the remote entrypoint
///
#[derive(serde::Deserialize, Debug, Clone)]
pub struct RemoteEntypointConfiguration {
    /// Index task configuration
    pub index: TaskConfiguration,
    /// Search space generation task configuration
    pub search_space_generation: SearchSpaceGenerationTaskConfiguration,
    /// Identification task configuration
    pub identification: IdentificationTaskConfiguration,
    /// scoring task configuration
    pub scoring: ScoringTaskConfiguration,
    /// Publication task configuration
    pub publication: TaskConfiguration,
    /// Error task configuration
    pub error: TaskConfiguration,
    /// Storage configuration
    pub storage: PipelineStorageConfiguration,
    /// Promtheus base URL
    pub prometheus_base_url: String,
    /// Work directory
    pub work_directory: PathBuf,
    /// Message timeout, after which a message is considered failed and requeued
    pub queueing: QueuingConfiguration,
}

/// Configuration for standalone indexing
///
#[derive(serde::Deserialize, Debug, Clone)]
pub struct StandaloneIndexingConfiguration {
    /// Index task configuration
    pub index: TaskConfiguration,
    /// Search space generation task configuration
    pub search_space_generation: SearchSpaceGenerationTaskConfiguration,
    /// Error task configuration
    pub error: TaskConfiguration,
    /// Storage configuration
    pub storage: PipelineStorageConfiguration,
    /// Work directory
    pub work_directory: PathBuf,
}

/// Configuration for standalone search space generation
///
#[derive(serde::Deserialize, Debug, Clone)]
pub struct StandaloneSearchSpaceGenerationConfiguration {
    /// Search space generation task configuration
    pub search_space_generation: SearchSpaceGenerationTaskConfiguration,
    /// Comet search task configuration
    pub identification: IdentificationTaskConfiguration,
    /// Publication task configuration
    pub publication: TaskConfiguration,
    /// Error task configuration
    pub error: TaskConfiguration,
    /// Storage configuration
    pub storage: PipelineStorageConfiguration,
}

/// Configuration for standalone comet search
///
#[derive(serde::Deserialize, Debug, Clone)]
pub struct StandaloneIdentificationConfiguration {
    /// Comet search task configuration
    pub identification: IdentificationTaskConfiguration,
    /// Goodness and rescoring task configuration
    pub scoring: ScoringTaskConfiguration,
    /// Publication task configuration
    pub publication: TaskConfiguration,
    /// Error task configuration
    pub error: TaskConfiguration,
    /// Storage configuration
    pub storage: PipelineStorageConfiguration,
}

/// Configuration for the combined processing worker, which runs search space generation,
/// identification and scoring in one process. Each worker slot round-robins across the three
/// stages, skipping a stage when its outgoing queue is full, so idle capacity in one stage
/// flows to a busier one instead of sitting idle in a per-stage pool.
///
/// The `num_tasks` field inside `search_space_generation`/`identification`/`scoring` below is
/// ignored by this worker (there is no longer a separate pool per stage); only their queue
/// name/capacity/url, and where present `threads`, are used. The shared pool size comes from
/// the top-level `processing_num_tasks` TOML key instead (renamed so it doesn't collide with
/// [`StandaloneFinalizationConfiguration`]'s own top-level `num_tasks` when both structs are
/// deserialized from the same shared config file).
///
#[derive(serde::Deserialize, Debug, Clone)]
pub struct StandaloneProcessingConfiguration {
    /// Size of the worker pool shared across all three stages
    #[serde(rename = "processing_num_tasks")]
    pub num_tasks: usize,
    /// Search space generation task configuration
    pub search_space_generation: SearchSpaceGenerationTaskConfiguration,
    /// Identification task configuration
    pub identification: IdentificationTaskConfiguration,
    /// Scoring task configuration
    pub scoring: ScoringTaskConfiguration,
    /// Publication task configuration
    pub publication: TaskConfiguration,
    /// Error task configuration
    pub error: TaskConfiguration,
    /// Storage configuration
    pub storage: PipelineStorageConfiguration,
}

/// Configuration for standalone indexing
///
#[derive(serde::Deserialize, Debug, Clone)]
pub struct StandaloneScoringConfiguration {
    /// Scoring task configuration
    pub scoring: ScoringTaskConfiguration,
    /// Publication task configuration
    pub publication: TaskConfiguration,
    /// Error task configuration
    pub error: TaskConfiguration,
    /// Storage configuration
    pub storage: PipelineStorageConfiguration,
}

/// Configuration for standalone file publication
///
#[derive(serde::Deserialize, Debug, Clone)]
pub struct StandalonePublicationConfiguration {
    /// Cleanup task configuration
    pub publication: TaskConfiguration,
    /// Error task configuration
    pub error: TaskConfiguration,
    /// Storage configuration
    pub storage: PipelineStorageConfiguration,
    /// Work directory
    pub work_directory: PathBuf,
}

/// Configuration for standalone error handling
///
#[derive(serde::Deserialize, Debug, Clone)]
pub struct StandaloneErrorConfiguration {
    /// Error task configuration
    pub error: TaskConfiguration,
    /// Work directory
    pub work_directory: PathBuf,
    /// Storage configuration
    pub storage: PipelineStorageConfiguration,
}

/// Configuration for the combined finalization worker, which runs publication and error
/// handling in one process. Both are terminal stages (they write to disk, not to a further
/// pipeline queue), so each worker slot simply round-robins between the two queues, picking
/// whichever has a pending message.
///
/// The `num_tasks` field inside `publication`/`error` below is ignored by this worker (there
/// is no longer a separate pool per stage); only their queue name/capacity/url are used. The
/// shared pool size comes from the top-level `finalization_num_tasks` TOML key instead (see
/// [`StandaloneProcessingConfiguration`] for why it isn't just `num_tasks`).
///
#[derive(serde::Deserialize, Debug, Clone)]
pub struct StandaloneFinalizationConfiguration {
    /// Size of the worker pool shared across both stages
    #[serde(rename = "finalization_num_tasks")]
    pub num_tasks: usize,
    /// Publication task configuration
    pub publication: TaskConfiguration,
    /// Error task configuration
    pub error: TaskConfiguration,
    /// Storage configuration
    pub storage: PipelineStorageConfiguration,
    /// Work directory
    pub work_directory: PathBuf,
}
