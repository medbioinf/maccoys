use std::{
    borrow::Cow,
    fs,
    path::PathBuf,
    sync::{atomic::AtomicBool, Arc, Mutex},
};

use local_outlier_probabilities::{local_outlier_probabilities, PointSource};
use metrics::counter;
use mzcore::{
    quantities::Tolerance,
    system::{mass_over_charge::thomson, MassOverCharge},
};
use mzdata::{spectrum::Precursor, Spectrum};
use mzscoring::{
    msamanda::{
        deconvolution::{
            deisotope_spectrum, Spectrum as MsAmandaSpectrum, Tolerance as DeisotopeTolerance,
        },
        score::{FinalizedConfiguration as FinalizedMsAmandaConfiguration, MSAmanda},
    },
    xcorr::{
        configuration::FinalizedConfiguration as FinalizedXcorrConfiguration, fast_xcorr::FastXcorr,
    },
};
use ordered_float::OrderedFloat;
use rayon::{
    iter::{
        IndexedParallelIterator, IntoParallelIterator, IntoParallelRefIterator,
        IntoParallelRefMutIterator, ParallelIterator,
    },
    slice::ParallelSliceMut,
};
use sysinfo::System;
use tracing::{error, info};

use crate::{
    peptide_spectrum_match::PeptideSpectrumMatchCollection,
    pipeline::{
        configuration::{SearchParameters, StandaloneIdentificationConfiguration},
        errors::{identification_error::IdentificationError, pipeline_error::PipelineError},
        messages::{
            error_message::ErrorMessage, identification_message::IdentificationMessage,
            is_message::IsMessage, publication_message::PublicationMessage,
        },
        queue::{HttpPipelineQueue, PipelineQueue},
        storage::{PipelineStorage, RedisPipelineStorage},
        utils::{create_file_path_on_precursor_level, create_metrics_file_path_on_precursor_level},
    },
    search_space::search_space_generator::InMemorySearchSpace,
};

use super::task::Task;

/// Prefix for the identification counter
///
pub const COUNTER_PREFIX: &str = "maccoys_identifications";

/// Name for xcorr column
///
pub const XCORR_COL_NAME: &str = "xcorr";

/// Name for the new ions matched ratio column
///
pub const IONS_MATCHED_RATIO_COL_NAME: &str = "ions_matched_ratio";

/// Name for the new mass diff column
///
pub const MASS_ERROR_COL_NAME: &str = "mass_error";

/// Name of the MS Amanda score column
///
pub const MSAMANDA_COL_NAME: &str = "msamanda";

/// Name for the ions matched ratio column based on the MS Amanda ions matched
///
pub const MSAMANDA_IONS_MATCHED_RATIO_COL_NAME: &str = "msamanda_ions_matched_ratio";

/// Features to use for the scoring
///
/// In the past, this array was to select the feature columns from a dataframe.
/// Know it just exists to keep track of the number of features.
///
pub const FEATURES: [&str; 5] = [
    XCORR_COL_NAME,
    IONS_MATCHED_RATIO_COL_NAME,
    MASS_ERROR_COL_NAME,
    MSAMANDA_COL_NAME,
    MSAMANDA_IONS_MATCHED_RATIO_COL_NAME,
];

const LOOP_FIXED_BYTES_PER_PSM: usize =
    FEATURES.len() * std::mem::size_of::<f64>() + 3 * std::mem::size_of::<f64>() + 32;

/// Returns the metrics counter name for a search UUID. Free function mirroring
/// [`Task::get_counter_name`] for use where `IdentificationTask`'s generics aren't
/// in scope to infer.
///
pub fn get_counter_name(uuid: &str) -> String {
    format!("{}_{}", COUNTER_PREFIX, uuid)
}

/// Returns the Loki tracing label value for IdentificationTask. Free function mirroring
/// [`Task::loki_tracing_label_value`] for use where IdentificationTask's generics aren't
/// in scope to infer.
///
pub fn loki_tracing_label_value() -> &'static str {
    COUNTER_PREFIX
}

/// Task to identify the spectra
///
/// # Generics
/// * `S` - Type of the storage
/// * `I` - Type of the identification queue (this task's own queue)
/// * `C` - Type of the scoring queue
/// * `P` - Type of the publication queue
/// * `E` - Type of the error queue
///
pub struct IdentificationTask<S, I, P, E>
where
    S: PipelineStorage + Send + Sync + 'static,
    I: PipelineQueue<IdentificationMessage> + Send + Sync + 'static,
    P: PipelineQueue<PublicationMessage> + Send + Sync + 'static,
    E: PipelineQueue<ErrorMessage> + Send + Sync + 'static,
{
    storage: Arc<S>,
    identification_queue: Arc<I>,
    publication_queue: Arc<P>,
    error_queue: Arc<E>,
    stop_flag: Arc<AtomicBool>,
    /// UUID of the search the cached parameters below belong to, to avoid refetching
    /// them for every message of the same search.
    last_search_uuid: String,
    current_search_params: SearchParameters,
    neighbors: usize,
    metrics_counter_name: String,
    thread_pool: rayon::ThreadPool,
    /// Fraction of currently-available system memory this task may use for a single LoOP
    /// call, already divided by the number of concurrently running scoring tasks (see
    /// [`crate::pipeline::configuration::ScoringTaskConfiguration::effective_memory_safety_margin`]).
    memory_safety_margin: f64,
}

impl<S, I, P, E> IdentificationTask<S, I, P, E>
where
    S: PipelineStorage + Send + Sync + 'static,
    I: PipelineQueue<IdentificationMessage> + Send + Sync + 'static,
    P: PipelineQueue<PublicationMessage> + Send + Sync + 'static,
    E: PipelineQueue<ErrorMessage> + Send + Sync + 'static,
{
    /// Creates a new identification task
    ///
    /// # Arguments
    /// * `local_work_dir` -  Local work directory
    /// * `config` - Configuration for the Comet search task
    /// * `storage` - Storage to access params and PTMs
    /// * `identification_queue` - Incomming queue for the identification task
    /// * `publication_queue` - Publication queue for persisting intermediate results if needed
    /// * `error_queue` - Queue for the error task
    /// * `stop_flag` - Flag to indicate to stop once the Comet search queue is empty
    ///
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        storage: Arc<S>,
        identification_queue: Arc<I>,
        publication_queue: Arc<P>,
        error_queue: Arc<E>,
        stop_flag: Arc<AtomicBool>,
        memory_safety_margin: f64,
        neighbors: usize,
        threads: usize,
    ) -> Self {
        let thread_pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .unwrap();

        Self {
            storage,
            identification_queue,
            publication_queue,
            error_queue,
            neighbors,
            memory_safety_margin,
            stop_flag,
            thread_pool,
            last_search_uuid: String::new(),
            current_search_params: SearchParameters::new(),
            metrics_counter_name: COUNTER_PREFIX.to_string(),
        }
    }
}

/// Standalone entrypoint used by the `maccoys pipeline identification` CLI command; always
/// talks to the HTTP queue broker and Redis storage, so it's implemented for the one concrete
/// instantiation rather than the generic one used by [`super::super::local_pipeline`].
///
impl
    IdentificationTask<
        RedisPipelineStorage,
        HttpPipelineQueue<IdentificationMessage>,
        HttpPipelineQueue<PublicationMessage>,
        HttpPipelineQueue<ErrorMessage>,
    >
{
    /// Run the identification task by itself
    ///
    /// # Arguments
    /// * `work_dir` - Working directory
    /// * `config_file_path` - Path to the configuration file
    ///
    pub async fn run_standalone(config_file_path: PathBuf) -> Result<(), PipelineError> {
        let config = &fs::read_to_string(&config_file_path).map_err(|err| {
            PipelineError::FileReadError(config_file_path.to_string_lossy().to_string(), err)
        })?;

        let config: StandaloneIdentificationConfiguration =
            toml::from_str(config).map_err(|err| {
                PipelineError::ConfigDeserializationError(
                    config_file_path.to_string_lossy().to_string(),
                    err,
                )
            })?;

        let identification_queue = Arc::new(
            HttpPipelineQueue::<IdentificationMessage>::new(&config.identification).await?,
        );

        let publication_queue =
            Arc::new(HttpPipelineQueue::<PublicationMessage>::new(&config.publication).await?);

        let error_queue = Arc::new(HttpPipelineQueue::<ErrorMessage>::new(&config.error).await?);

        let storage = Arc::new(RedisPipelineStorage::new(&config.storage).await?);

        let stop_flag = Arc::new(AtomicBool::new(false));

        let handles: Vec<tokio::task::JoinHandle<()>> = (0..config.identification.num_tasks)
            .map(|_| {
                tokio::spawn(
                    IdentificationTask::new(
                        storage.clone(),
                        identification_queue.clone(),
                        publication_queue.clone(),
                        error_queue.clone(),
                        stop_flag.clone(),
                        config.identification.effective_memory_safety_margin(),
                        config.identification.neighbors,
                        config.identification.threads,
                    )
                    .run(),
                )
            })
            .collect();

        for handle in handles {
            handle.await?;
        }

        Ok(())
    }
}

impl<S, I, P, E> IdentificationTask<S, I, P, E>
where
    S: PipelineStorage + Send + Sync + 'static,
    I: PipelineQueue<IdentificationMessage> + Send + Sync + 'static,
    P: PipelineQueue<PublicationMessage> + Send + Sync + 'static,
    E: PipelineQueue<ErrorMessage> + Send + Sync + 'static,
{
    /// Reports a deterministic failure of this message (e.g. a precursor or a feature the
    /// scoring cannot handle) and removes it from the identification queue.
    ///
    /// The message must be acknowledged: otherwise the queue server redelivers it after the
    /// message timeout, it fails the same way again, and the poison message permanently
    /// occupies a slot of the (capacity-bound) identification queue, eventually blocking search
    /// space generation. Failures which may be transient (e.g. fetching the search parameters)
    /// must not use this and stay unacknowledged for redelivery.
    ///
    /// # Arguments
    /// * `message_id` - ID of the identification message in the identification queue
    /// * `error_message` - Error message to forward to the error queue
    ///
    async fn fail_message(&self, message_id: &str, error_message: ErrorMessage) {
        Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
        Self::ack_message(message_id, self.identification_queue.as_ref()).await;
    }
}

impl<S, I, P, E> Task for IdentificationTask<S, I, P, E>
where
    S: PipelineStorage + Send + Sync + 'static,
    I: PipelineQueue<IdentificationMessage> + Send + Sync + 'static,
    P: PipelineQueue<PublicationMessage> + Send + Sync + 'static,
    E: PipelineQueue<ErrorMessage> + Send + Sync + 'static,
{
    type Message = IdentificationMessage;
    type Queue = I;

    fn get_counter_prefix() -> &'static str {
        COUNTER_PREFIX
    }

    fn queue(&self) -> &Arc<I> {
        &self.identification_queue
    }

    fn stop_flag(&self) -> &Arc<AtomicBool> {
        &self.stop_flag
    }

    async fn process_message(&mut self, message_id: String, mut message: IdentificationMessage) {
        info!(
            "[identification] Got message {}/{}/{} with {} candidate peptide(s)",
            message.uuid(),
            message.ms_run_name(),
            message.spectrum_id(),
            message.search_space().len()
        );

        if self.last_search_uuid != *message.uuid() {
            self.current_search_params =
                match self.storage.get_search_parameters(message.uuid()).await {
                    Ok(Some(params)) => params,
                    Ok(None) => {
                        let error_message = message.to_error_message(
                            IdentificationError::SearchParametersNotFoundError().into(),
                        );
                        error!("{}", &error_message);
                        Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
                        return;
                    }
                    Err(e) => {
                        let error_message = message.to_error_message(
                            IdentificationError::GetSearchParametersError(e).into(),
                        );
                        error!("{}", &error_message);
                        Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
                        return;
                    }
                };

            self.last_search_uuid = message.uuid().clone();
            self.metrics_counter_name = Self::get_counter_name(message.uuid());
        }

        let precursor = match message.precursor() {
            Ok(precursor) => precursor.clone(),
            Err(e) => {
                let error_message =
                    message.to_error_message(IdentificationError::InvalidPrecursor(e).into());
                error!("{}", &error_message);
                self.fail_message(&message_id, error_message).await;
                return;
            }
        };

        let relative_psms_path = match message.precursor() {
            Ok(precursor) => create_file_path_on_precursor_level(
                message.uuid(),
                message.ms_run_name(),
                message.spectrum_id(),
                precursor,
                "parquet",
            ),
            Err(e) => {
                let error_message =
                    message.to_error_message(IdentificationError::InvalidPrecursor(e).into());
                error!("{}", &error_message);
                Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
                return;
            }
        };

        let now = std::time::Instant::now();

        let search_space = message.take_search_space();
        let peptides_len = search_space.len();

        let mut psms = match run_identification(
            &FinalizedXcorrConfiguration::from(self.current_search_params.xcorr.clone()),
            &FinalizedMsAmandaConfiguration::from(self.current_search_params.msamanda.clone()),
            message.spectrum_id(),
            message.spectrum(),
            &precursor,
            search_space,
            Some(self.current_search_params.score_threshold),
            &self.thread_pool,
        ) {
            Ok(psms) => psms,
            Err(e) => {
                let error_message = message.to_error_message(e.into());
                error!("{}", &error_message);
                self.fail_message(&message_id, error_message).await;
                return;
            }
        };

        if let Err(err) = run_loop_score(
            &mut psms,
            self.neighbors,
            self.memory_safety_margin,
            &self.thread_pool,
            Some((&message_id, &message)),
        ) {
            let error_message = message.to_error_message(err.into());
            error!("{}", &error_message);
            self.fail_message(&message_id, error_message).await;
            return;
        }

        let elapsed = now.elapsed();

        info!(
            "[identification] Took {:.4}s to process message {}/{}/{} with {} candidate peptide(s)",
            elapsed.as_secs_f32(),
            message.uuid(),
            message.ms_run_name(),
            message.spectrum_id(),
            peptides_len
        );

        // create metric messages
        let ident_time_metric_message = message.into_publication_message(
            create_metrics_file_path_on_precursor_level(
                message.uuid(),
                message.ms_run_name(),
                message.spectrum_id(),
                &precursor,
                "identification.time",
            ),
            elapsed.as_millis().to_string().into_bytes(),
        );
        let ident_len_metric_message = message.into_publication_message(
            create_metrics_file_path_on_precursor_level(
                message.uuid(),
                message.ms_run_name(),
                message.spectrum_id(),
                &precursor,
                "identification.len",
            ),
            psms.len().to_string().into_bytes(),
        );

        let message_uuid = message.uuid().clone();

        // Publish and ack
        let publication_message = match message
            .into_final_publication_message(relative_psms_path, psms)
            .await
        {
            Ok(publication_message) => publication_message,
            Err((message, err)) => {
                let error_message = message.to_error_message(err.into());
                error!("{}", &error_message);
                self.fail_message(&message_id, error_message).await;
                return;
            }
        };

        Self::enqueue_message(publication_message, self.publication_queue.as_ref()).await;
        Self::ack_message(&message_id, self.identification_queue.as_ref()).await;

        // Increase counter
        counter!(self.metrics_counter_name.clone()).increment(1);
        if let Err(e) = self
            .storage
            .increase_stage_count(COUNTER_PREFIX, &message_uuid)
            .await
        {
            error!("Error increasing identification stage count: {:?}", e);
        }

        // sending metrics
        Self::enqueue_message(ident_time_metric_message, self.publication_queue.as_ref()).await;
        Self::enqueue_message(ident_len_metric_message, self.publication_queue.as_ref()).await;
    }
}

/// Bridges `mzcore`'s `Tolerance<MassOverCharge>` (the type of a finalized MS Amanda
/// configuration's `fragment_tolerance`) to the crate-local `Tolerance` trait
/// `mzscoring::msamanda::deconvolution::deisotope_spectrum` expects. Mirrors the
/// (test-only, unexported) adapter `mzscoring` itself uses for the same purpose.
///
struct FragmentToleranceAdapter<'a>(&'a Tolerance<MassOverCharge>);

impl DeisotopeTolerance for FragmentToleranceAdapter<'_> {
    fn calculate_lower_bound(&self, mass: OrderedFloat<f64>) -> OrderedFloat<f64> {
        let (lower, _) = self
            .0
            .bounds(MassOverCharge::new::<thomson>(mass.into_inner()));
        OrderedFloat(lower.value)
    }

    fn calculate_upper_bound(&self, mass: OrderedFloat<f64>) -> OrderedFloat<f64> {
        let (_, upper) = self
            .0
            .bounds(MassOverCharge::new::<thomson>(mass.into_inner()));
        OrderedFloat(upper.value)
    }
}

/// Runs Xcorr and MS Amanda search with the given parameters.
///
/// # Arguments
/// * `xcorr_config` - Finalized Xcorr configuration
/// * `msamanda_config` - Finalized MS Amanda configuration
/// * `scan_id` - Scan ID
/// * `spectrum` - The experimental spectrum to score against (must carry exactly one precursor
///   with exactly one selected ion reporting a charge)
/// * `precursor` - The spectrum's precursor, used to seed the PSM collection's metadata
/// * `peptides` - Peptides to search
/// * `threads` - Number of threads to use
/// * `score_threshold` - xcorr needs to be equals or above this threshold to be reported. MS
///   Amanda is only scored for candidates that already passed this xcorr threshold.
///
#[allow(clippy::too_many_arguments)]
pub fn run_identification(
    xcorr_config: &FinalizedXcorrConfiguration,
    msamanda_config: &FinalizedMsAmandaConfiguration,
    scan_id: &str,
    spectrum: &Spectrum,
    precursor: &Precursor,
    search_space: InMemorySearchSpace,
    score_threshold: Option<f64>,
    thread_pool: &rayon::ThreadPool,
) -> Result<PeptideSpectrumMatchCollection, IdentificationError> {
    let score_threshold = score_threshold.unwrap_or(f64::NEG_INFINITY);
    let peptides = search_space.into_single_peptide_arena();

    let mut psm_collection = PeptideSpectrumMatchCollection::with_capacity(
        scan_id.to_string(),
        precursor.clone(),
        peptides,
    );

    let xcorrer = FastXcorr::new(xcorr_config, spectrum)
        .map_err(|e| IdentificationError::XcorrError(Box::new(e)))?;

    let mut msamanda_spectrum = MsAmandaSpectrum::from_mzdata_spectrum(spectrum)
        .map_err(|e| IdentificationError::MsAmanda(Box::new(e)))?;
    deisotope_spectrum(
        &mut msamanda_spectrum,
        &FragmentToleranceAdapter(&msamanda_config.fragment_tolerance),
    );
    let msamandaer = MSAmanda::new(msamanda_config, msamanda_spectrum)
        .map_err(|e| IdentificationError::MsAmanda(Box::new(e)))?;

    let errors: Mutex<Vec<IdentificationError>> = Mutex::new(Vec::new());

    let (
        peptides_iter,
        xcorr_col,
        ions_total_col,
        ions_matched_col,
        theoretical_mass_col,
        second_theoretical_mass_col,
        msamanda_col,
        msamanda_ions_matched_col,
    ) = psm_collection.peptides_and_columns_mut();

    // Materialized once
    let peptide_refs: Vec<&str> = peptides_iter.collect();

    // Every iteration writes straight into its own column slot
    thread_pool.install(|| {
        (
            peptide_refs,
            xcorr_col,
            ions_total_col,
            ions_matched_col,
            theoretical_mass_col,
            second_theoretical_mass_col,
            msamanda_col,
            msamanda_ions_matched_col,
        )
            .into_par_iter()
            .for_each(
                |(
                    peptide,
                    xcorr,
                    ions_total,
                    ions_matched,
                    theoretical_mass,
                    second_theoretical_mass,
                    msamanda,
                    msamanda_ions_matched,
                )| {
                    match xcorrer.xcorr_peptide(peptide, None) {
                        Ok(scoring_result) if scoring_result.score >= score_threshold => {
                            *xcorr = scoring_result.score;
                            *ions_total = scoring_result.ions_total as u64;
                            *ions_matched = scoring_result.ions_matched as u64;
                            *theoretical_mass = scoring_result.min_theoretical_mass;
                            *second_theoretical_mass = if scoring_result.min_theoretical_mass
                                == scoring_result.max_theoretical_mass
                            {
                                f64::NAN
                            } else {
                                scoring_result.max_theoretical_mass
                            };

                            match msamandaer.score_peptide(peptide, None) {
                                Ok(msamanda_result) => {
                                    *msamanda = msamanda_result.score;
                                    *msamanda_ions_matched = msamanda_result.ions_matched as u64;
                                }
                                Err(e) => {
                                    errors
                                        .lock()
                                        .unwrap()
                                        .push(IdentificationError::MsAmanda(Box::new(e)));
                                }
                            }
                        }
                        Ok(_) => {}
                        Err(e) => {
                            errors
                                .lock()
                                .unwrap()
                                .push(IdentificationError::XcorrError(Box::new(e)));
                        }
                    }
                },
            );
    });

    let errors = errors
        .into_inner()
        .map_err(|_| IdentificationError::MutexLockError("Errors".to_string()))?;

    if errors.is_empty() {
        psm_collection.retain_scored();
        // PSMs without any matched ion (xcorr or MS Amanda) carry no evidence and would only
        // blow up the LoOP neighbourhood, so they are dropped before the LoOP scoring.
        psm_collection.retain_with_matched_ions();
        Ok(psm_collection)
    } else {
        error!("Errors occurred during XCorr search:");
        for e in errors.iter() {
            error!("{}", e);
        }
        Err(errors.into_iter().next().unwrap())
    }
}

pub fn run_loop_score(
    psms: &mut PeptideSpectrumMatchCollection,
    neighbors: usize,
    memory_safety_margin: f64,
    thread_pool: &rayon::ThreadPool,
    identification_message: Option<(&str, &IdentificationMessage)>,
) -> Result<(), IdentificationError> {
    let mut system = System::new();
    system.refresh_memory();
    let available_bytes = system.available_memory() as usize;
    let budget_bytes = (available_bytes as f64 * memory_safety_margin) as usize;
    let estimated_bytes = estimate_loop_memory_bytes(psms.len(), neighbors);

    if estimated_bytes > budget_bytes {
        let original_len = psms.len();
        // Never truncate below what LoOP itself needs (`neighbors` neighbors + the point
        // itself), even if the memory budget is so tight the math above would ask for less.
        let max_len = max_psms_for_memory_budget(budget_bytes, neighbors).max(neighbors + 1);
        psms.truncate_to_top_by_xcorr(max_len);
        if let Some((message_id, message)) = identification_message {
            tracing::warn!(
                "[{}] {} / {} / {} / {:?} had {} PSMs, estimated at {} bytes to LoOP-score with \
                {} neighbors, exceeding the memory budget of {} bytes ({:.0}% of {} bytes \
                available); truncated to {} highest-xcorr PSMs",
                message_id,
                message.uuid(),
                message.ms_run_name(),
                message.spectrum_id(),
                message.precursor(),
                original_len,
                estimated_bytes,
                neighbors,
                budget_bytes,
                memory_safety_margin * 100.0,
                available_bytes,
                psms.len()
            );
        } else {
            tracing::warn!(
                "{} PSMs, estimated at {} bytes to LoOP-score with \
                {} neighbors, exceeding the memory budget of {} bytes ({:.0}% of {} bytes \
                available); truncated to {} highest-xcorr PSMs",
                original_len,
                estimated_bytes,
                neighbors,
                budget_bytes,
                memory_safety_margin * 100.0,
                available_bytes,
                psms.len()
            );
        }
    }

    let scaled_feature_buffer = thread_pool.install(|| {
        ScaledFeatureBuffer::new(&[
            psms.xcorr_col(),
            // ions matched ratio
            &psms
                .ions_matched_col()
                .par_iter()
                .zip(psms.ions_total_col())
                .map(|(matched, total)| *matched as f64 / *total as f64)
                .collect::<Vec<_>>(),
            // mass_error (absolute, the sign carries no information about the match quality)
            &psms
                .theoretical_mass_col()
                .par_iter()
                .map(|theoretical_mass| (theoretical_mass - psms.experimental_mass()).abs())
                .collect::<Vec<_>>(),
            psms.msamanda_col(),
            // MS Amanda ions matched ratio (ions total is identical to the xcorr one)
            &psms
                .msamanda_ions_matched_col()
                .par_iter()
                .zip(psms.ions_total_col())
                .map(|(matched, total)| *matched as f64 / *total as f64)
                .collect::<Vec<_>>(),
        ])
    })?;

    let loop_score = thread_pool
        .install(|| local_outlier_probabilities(&scaled_feature_buffer, neighbors, 3, None))?;

    psms.set_loop_score_col(loop_score);

    Ok(())
}

/// Rough upper bound on the additional heap memory needed to LoOP-score `num_psms` PSMs with
/// `neighbors` neighbors each. Dominated by the `local_outlier_probabilities` crate's internal
/// neighbor-index buffers: it keeps one `num_psms * neighbors`-length `Vec<usize>` of neighbor
/// indices, and while filling it a same-sized transient buffer briefly coexists, so that pair
/// peaks at roughly `2 * num_psms * neighbors * size_of::<usize>()` bytes. Everything else
/// scales with `num_psms` alone; see [`LOOP_FIXED_BYTES_PER_PSM`].
///
fn estimate_loop_memory_bytes(num_psms: usize, neighbors: usize) -> usize {
    2 * num_psms * neighbors * std::mem::size_of::<usize>() + num_psms * LOOP_FIXED_BYTES_PER_PSM
}

/// Inverse of [`estimate_loop_memory_bytes`]: the largest `num_psms` that fits within
/// `budget_bytes` for the given `neighbors`.
///
fn max_psms_for_memory_budget(budget_bytes: usize, neighbors: usize) -> usize {
    let bytes_per_psm = 2 * neighbors * std::mem::size_of::<usize>() + LOOP_FIXED_BYTES_PER_PSM;
    budget_bytes / bytes_per_psm
}

struct ScaledFeatureBuffer {
    /// Number of features
    dim: usize,
    /// Number of points
    len: usize,
    buffer: Vec<f64>,
}

impl ScaledFeatureBuffer {
    /// Creates the flat buffer with the given features and applies robust scaling (median, irq) to each features.
    /// Features without any spread are scaled to zero instead of failing (see [`Self::robust_scaling`]).
    /// Some of the underlaying methods using Rayon to parralelize operation.
    ///
    pub fn new(features: &[&[f64]]) -> Result<Self, IdentificationError> {
        if !features.iter().all(|f| f.len() == features[0].len()) {
            return Err(IdentificationError::FeatureLengthMismatch);
        }

        let dim = features.len();
        let len = features[0].len();
        if len == 0 {
            return Err(IdentificationError::NoPsms);
        }
        let mut buffer = vec![f64::NAN; features.len() * len];

        for (feature_offset, feature) in features.iter().enumerate() {
            let scaled_feature: Vec<f64> =
                Self::robust_scaling(feature).ok_or(IdentificationError::RobustScaling)?;

            scaled_feature
                .into_iter()
                .zip((feature_offset..buffer.len()).step_by(dim))
                .for_each(|(scaled_value, i)| buffer[i] = scaled_value);
        }

        Ok(Self { buffer, len, dim })
    }

    fn quartiles(data: &mut [f64]) -> Option<(f64, f64, f64)> {
        if data.is_empty() {
            return None;
        }

        // Sort the vector (f64 doesn't implement Ord, so we use partial_cmp)
        data.par_sort_unstable_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

        let quantile = |q: f64| -> f64 {
            let idx = q * (data.len() - 1) as f64;
            let lhs = idx.floor() as usize;
            let rhs = idx.ceil() as usize;

            if lhs == rhs {
                data[lhs]
            } else {
                let weight = idx - lhs as f64;
                data[lhs] * (1.0 - weight) + data[rhs] * weight
            }
        };

        Some((quantile(0.25), quantile(0.50), quantile(0.75)))
    }

    /// Scales by `(x - median) / IQR`. If the IQR is 0 the mean absolute deviation from the median
    /// is used instead, and a constant feature is scaled to all zeros. Returns `None` only for
    /// empty data.
    ///
    fn robust_scaling(data: &[f64]) -> Option<Vec<f64>> {
        let mut data_clone = data.to_vec();

        let (q1, median, q3) = Self::quartiles(&mut data_clone)?;
        let mut scale = q3 - q1;

        if scale == 0.0 {
            // More than half of the values are identical (e.g. a ratio which is 0 for most PSMs),
            // so the IQR collapses. Fall back to the mean absolute deviation from the median,
            // which still reflects the outliers.
            scale = data.par_iter().map(|v| (v - median).abs()).sum::<f64>() / data.len() as f64;
        }
        if scale == 0.0 {
            // Constant feature: carries no information, centers to 0 for every point.
            scale = 1.0;
        }

        data.par_iter()
            .zip(data_clone.par_iter_mut())
            .for_each(|(value, target)| *target = (value - median) / scale);

        Some(data_clone)
    }
}

impl PointSource<f64> for ScaledFeatureBuffer {
    fn len(&self) -> usize {
        self.len
    }

    fn dim(&self) -> usize {
        self.dim
    }

    fn point(
        &self,
        idx: usize,
    ) -> Result<Cow<'_, [f64]>, local_outlier_probabilities::error::Error> {
        Ok(Cow::Borrowed(
            &self.buffer[idx * self.dim..idx * self.dim + self.dim],
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_scaled_feature_buffer_zero_iqr() {
        // IQR is 0 (most values identical) -> falls back to mean absolute deviation
        let skewed = vec![0.0, 0.0, 0.0, 0.0, 4.0];
        // Constant feature -> all zeros
        let constant = vec![2.0; 5];
        let other = vec![1.0, 2.0, 3.0, 4.0, 5.0];

        let buffer =
            ScaledFeatureBuffer::new(&[skewed.as_slice(), constant.as_slice(), other.as_slice()])
                .unwrap();

        assert!(buffer.buffer.iter().all(|v| v.is_finite()));
        // skewed: mad = 0.8 -> outlier at 5.0, rest 0
        assert_eq!(buffer.point(0).unwrap()[0], 0.0);
        assert!((buffer.point(4).unwrap()[0] - 5.0).abs() < 1e-12);
        for i in 0..5 {
            assert_eq!(buffer.point(i).unwrap()[1], 0.0);
        }
    }

    #[test]
    fn test_scaled_feature_buffer_empty() {
        let empty: Vec<f64> = Vec::new();
        assert!(matches!(
            ScaledFeatureBuffer::new(&[empty.as_slice()]),
            Err(IdentificationError::NoPsms)
        ));
    }

    #[test]
    fn test_scaled_feature_buffer() {
        let feature1 = vec![1.0, 2.0, 3.0, 4.0];
        let feature2 = vec![40.0, 30.0, 60.1, 10.0];
        let feature3 = vec![5.1, 2.3, 4.1, 20.7];

        let features = vec![
            feature1.as_slice(),
            feature2.as_slice(),
            feature3.as_slice(),
        ];

        let sclaed_feature_buffer = ScaledFeatureBuffer::new(&features).unwrap();

        let expected_buffer: &[f64] = &[
            -1.0,
            0.24968789013732837,
            0.09345794392523364,
            -0.3333333333333333,
            -0.24968789013732837,
            -0.4299065420560747,
            0.3333333333333333,
            1.2534332084893884,
            -0.09345794392523364,
            1.0,
            -1.2484394506866419,
            3.0093457943925235,
        ];

        // Round to avoid floating point precision errors
        assert_eq!(
            sclaed_feature_buffer
                .buffer
                .iter()
                .map(|x| (x * 100.0).round() / 100.0)
                .collect::<Vec<_>>(),
            expected_buffer
                .iter()
                .map(|x| (x * 100.0).round() / 100.0)
                .collect::<Vec<_>>(),
        );

        let expected_point: &[f64] = &[
            -0.3333333333333333,
            -0.24968789013732837,
            -0.4299065420560747,
        ];

        // Round to avoud floating point precision errors
        assert_eq!(
            sclaed_feature_buffer
                .point(1)
                .unwrap()
                .iter()
                .map(|x| (x * 100.0).round() / 100.0)
                .collect::<Vec<_>>(),
            expected_point
                .iter()
                .map(|x| (x * 100.0).round() / 100.0)
                .collect::<Vec<_>>(),
        );
    }
}
