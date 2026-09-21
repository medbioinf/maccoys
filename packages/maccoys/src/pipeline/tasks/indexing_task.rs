use std::{
    fs::{self},
    path::PathBuf,
    sync::{atomic::AtomicBool, Arc},
};

use metrics::counter;
use mzdata::{
    io::{MZFileReader, SpectrumSource},
    meta::SpectrumType,
    spectrum::{Precursor, SpectrumLike},
    MZReader,
};
use tracing::{debug, error};

use crate::pipeline::{
    configuration::StandaloneIndexingConfiguration,
    errors::{indexing_error::IndexingError, pipeline_error::PipelineError},
    messages::{
        error_message::ErrorMessage, indexing_message::IndexingMessage, is_message::IsMessage,
        search_space_generation_message::SearchSpaceGenerationMessage,
    },
    queue::{HttpPipelineQueue, PipelineQueue},
    storage::{PipelineStorage, RedisPipelineStorage},
    utils::{get_ms_run_index_path, get_ms_run_mzml_path},
};

use super::task::Task;

/// Prefix for the indexing counter
///
pub const COUNTER_PREFIX: &str = "maccoys_indexings";

/// Zstd compression level used for the ms-run index file.
/// Near-max ratio without the steep cost of the top levels (22).
const COMPRESSION_LEVEL: i32 = 19;

/// Returns the metrics counter name for a search UUID. Free function mirroring
/// [`Task::get_counter_name`] for use where `IndexingTask`'s queue/storage generics
/// aren't in scope to infer.
///
pub fn get_counter_name(uuid: &str) -> String {
    format!("{}_{}", COUNTER_PREFIX, uuid)
}

/// Returns the Loki tracing label value for IndexingTask. Free function mirroring
/// [`Task::loki_tracing_label_value`] for use where IndexingTask's generics aren't
/// in scope to infer.
///
pub fn loki_tracing_label_value() -> &'static str {
    COUNTER_PREFIX
}

/// Task to index and split up the mzML file
///
/// # Generics
/// * `Q` - Type of the indexing queue (this task's own queue)
/// * `S` - Type of the search space generation queue
/// * `E` - Type of the error queue
/// * `T` - Type of the storage
///
pub struct IndexingTask<Q, S, E, T>
where
    Q: PipelineQueue<IndexingMessage> + Send + Sync + 'static,
    S: PipelineQueue<SearchSpaceGenerationMessage> + Send + Sync + 'static,
    E: PipelineQueue<ErrorMessage> + Send + Sync + 'static,
    T: PipelineStorage + Send + Sync + 'static,
{
    work_dir: PathBuf,
    indexing_queue: Arc<Q>,
    search_space_generation_queue: Arc<S>,
    error_queue: Arc<E>,
    storage: Arc<T>,
    stop_flag: Arc<AtomicBool>,
}

impl<Q, S, E, T> IndexingTask<Q, S, E, T>
where
    Q: PipelineQueue<IndexingMessage> + Send + Sync + 'static,
    S: PipelineQueue<SearchSpaceGenerationMessage> + Send + Sync + 'static,
    E: PipelineQueue<ErrorMessage> + Send + Sync + 'static,
    T: PipelineStorage + Send + Sync + 'static,
{
    /// Creates a new indexing task
    ///
    /// # Arguments
    /// * `work_dir` - Work directory where the results are stored
    /// * `indexing_queue` - Queue for the indexing task
    /// * `search_space_generation_queue` - Queue for the search space_generation task
    /// * `error_queue` - Queue for the error task
    /// * `storage` - Storage for the indexing task
    /// * `stop_flag` - Flag to indicate to stop once the index queue is empty
    ///
    pub fn new(
        work_dir: PathBuf,
        indexing_queue: Arc<Q>,
        search_space_generation_queue: Arc<S>,
        error_queue: Arc<E>,
        storage: Arc<T>,
        stop_flag: Arc<AtomicBool>,
    ) -> Self {
        Self {
            work_dir,
            indexing_queue,
            search_space_generation_queue,
            error_queue,
            storage,
            stop_flag,
        }
    }
}

/// Standalone entrypoint used by the `maccoys pipeline index` CLI command; always talks to
/// the HTTP queue broker and Redis storage, so it's implemented for the one concrete
/// instantiation of `IndexingTask` rather than the generic one used by [`super::super::local_pipeline`].
///
impl
    IndexingTask<
        HttpPipelineQueue<IndexingMessage>,
        HttpPipelineQueue<SearchSpaceGenerationMessage>,
        HttpPipelineQueue<ErrorMessage>,
        RedisPipelineStorage,
    >
{
    /// Run the indexing task by itself
    ///
    /// # Arguments
    /// * `config_file_path` - Path to the configuration file
    ///
    pub async fn run_standalone(config_file_path: PathBuf) -> Result<(), PipelineError> {
        let config = &fs::read_to_string(&config_file_path).map_err(|err| {
            PipelineError::FileReadError(config_file_path.to_string_lossy().to_string(), err)
        })?;

        let config: StandaloneIndexingConfiguration = toml::from_str(config).map_err(|err| {
            PipelineError::ConfigDeserializationError(
                config_file_path.to_string_lossy().to_string(),
                err,
            )
        })?;

        let indexing_queue =
            Arc::new(HttpPipelineQueue::<IndexingMessage>::new(&config.index).await?);

        let search_space_generation_queue = Arc::new(
            HttpPipelineQueue::<SearchSpaceGenerationMessage>::new(&config.search_space_generation)
                .await?,
        );

        let error_queue = Arc::new(HttpPipelineQueue::<ErrorMessage>::new(&config.error).await?);

        let storage = Arc::new(RedisPipelineStorage::new(&config.storage).await?);

        let stop_flag = Arc::new(AtomicBool::new(false));

        let handles: Vec<tokio::task::JoinHandle<()>> = (0..config.index.num_tasks)
            .map(|_| {
                tokio::spawn(
                    IndexingTask::new(
                        config.work_directory.clone(),
                        indexing_queue.clone(),
                        search_space_generation_queue.clone(),
                        error_queue.clone(),
                        storage.clone(),
                        stop_flag.clone(),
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

impl<Q, S, E, T> Task for IndexingTask<Q, S, E, T>
where
    Q: PipelineQueue<IndexingMessage> + Send + Sync + 'static,
    S: PipelineQueue<SearchSpaceGenerationMessage> + Send + Sync + 'static,
    E: PipelineQueue<ErrorMessage> + Send + Sync + 'static,
    T: PipelineStorage + Send + Sync + 'static,
{
    type Message = IndexingMessage;
    type Queue = Q;

    fn get_counter_prefix() -> &'static str {
        COUNTER_PREFIX
    }

    fn queue(&self) -> &Arc<Q> {
        &self.indexing_queue
    }

    fn stop_flag(&self) -> &Arc<AtomicBool> {
        &self.stop_flag
    }

    async fn process_message(&mut self, message_id: String, message: IndexingMessage) {
        let search_params = match self.storage.get_search_parameters(message.uuid()).await {
            Ok(Some(params)) => params,
            Ok(None) => {
                let error_message =
                    message.to_error_message(IndexingError::SearchParametersNotFoundError().into());
                error!("{}", &error_message);
                Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
                return;
            }
            Err(e) => {
                let error_message =
                    message.to_error_message(IndexingError::GetSearchParametersError(e).into());
                error!("{}", &error_message);
                Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
                return;
            }
        };

        let metrics_counter_name = Self::get_counter_name(message.uuid());

        let ms_run_names = message.ms_run_names().clone();

        for ms_run_name in ms_run_names.into_iter() {
            let relative_ms_run_mzml_path = get_ms_run_mzml_path(message.uuid(), &ms_run_name);
            let absolulte_ms_run_mzml_path = self.work_dir.join(&relative_ms_run_mzml_path);

            let mut mz_reader = match MZReader::open_path(&absolulte_ms_run_mzml_path) {
                Ok(reader) => reader,
                Err(e) => {
                    let error_message =
                        message.to_error_message(IndexingError::MsRunMzMlIoError(e).into());
                    error!("{}", &error_message);
                    Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
                    return;
                }
            };

            let index = match &mut mz_reader {
                MZReader::MzML(ref mut mzml) => {
                    mzml.build_index();
                    Some(mzml.get_index())
                }
                MZReader::MGF(ref mut mgf) => {
                    mgf.build_index();
                    Some(mgf.get_index())
                }
                _ => None,
            };

            let relative_index_file_path = get_ms_run_index_path(message.uuid(), &ms_run_name);
            let absolute_index_file_path = self.work_dir.join(&relative_index_file_path);

            if let Some(index) = index {
                let index_postcard = match postcard::to_allocvec(&index) {
                    Ok(index_postcard) => index_postcard,
                    Err(e) => {
                        let error_message =
                            message.to_error_message(IndexingError::IndexToPostcard(e).into());
                        error!("{}", &error_message);
                        Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
                        return;
                    }
                };

                let index_postcard_compressed =
                    match zstd::encode_all(index_postcard.as_slice(), COMPRESSION_LEVEL) {
                        Ok(compressed) => compressed,
                        Err(e) => {
                            let error_message =
                                message.to_error_message(IndexingError::IndexCompression(e).into());
                            error!("{}", &error_message);
                            Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
                            return;
                        }
                    };

                match fs::write(&absolute_index_file_path, index_postcard_compressed) {
                    Ok(_) => (),
                    Err(e) => {
                        let error_message =
                            message.to_error_message(IndexingError::IndexWriteError(e).into());
                        error!("{}", &error_message);
                        Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
                        return;
                    }
                }
            }

            'spec_id_loop: for mut spectrum in mz_reader {
                if spectrum.spectrum_type() != Some(SpectrumType::MSnSpectrum) {
                    tracing::warn!(
                        "Spectrum {} is not an MSn spectrum, skipping",
                        spectrum.id()
                    );
                    continue 'spec_id_loop;
                }

                if spectrum.ms_level() != 2 {
                    tracing::warn!(
                        "Spectrum {} is not an MS2 spectrum, skipping",
                        spectrum.id()
                    );
                    continue 'spec_id_loop;
                }

                if spectrum.precursor_count() == 0 {
                    tracing::warn!("Spectrum {} has no precursor, skipping", spectrum.id());
                    continue 'spec_id_loop;
                }

                let mut precursors: Vec<Precursor> = Vec::with_capacity(spectrum.precursor_count());
                while spectrum.precursor_count() > 0 {
                    precursors.push(spectrum.remove_precursor(0));
                }

                // Flatten the precursors by selected ions. If a selected ion has no charge state, it is expanded to all charge states from 2 to max_charge.
                precursors
                    .into_iter()
                    .filter(|precursor| !precursor.ions.is_empty())
                    .for_each(|mut precursor| {
                        let ions = std::mem::take(&mut precursor.ions);

                        ions.into_iter()
                            .flat_map(|ion| {
                                if ion.charge.is_some() {
                                    Box::new(std::iter::once(ion))
                                        as Box<dyn Iterator<Item = mzdata::spectrum::SelectedIon>>
                                } else {
                                    Box::new((2..=search_params.max_charge).map(move |charge| {
                                        let mut new_ion = ion.clone();
                                        new_ion.charge = Some(charge as i32);
                                        new_ion
                                    }))
                                        as Box<dyn Iterator<Item = mzdata::spectrum::SelectedIon>>
                                }
                            })
                            .for_each(|ion| {
                                let mut new_precursor = precursor.clone();
                                new_precursor.ions = vec![ion];
                                spectrum.add_precursor(new_precursor);
                            });
                    });

                if spectrum.precursor_count() == 0 {
                    tracing::warn!(
                        "Spectrum {} has no precursor after untangling, skipping",
                        spectrum.id()
                    );
                    continue 'spec_id_loop;
                }

                // This increases the total spectrum count in the storage by one.
                // The speach space generation task will increase the count further if the spectrum
                // has multiple precursors or charge states.
                match self
                    .storage
                    .increase_total_spectrum_count(message.uuid())
                    .await
                {
                    Ok(_) => {}
                    Err(e) => {
                        let error_message = message.to_error_message(e.into());
                        error!("{}", &error_message);
                        Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
                        return;
                    }
                }

                let search_space_generation_message = match message
                    .into_search_space_generation_message(
                        ms_run_name.clone(),
                        spectrum.id().to_string(),
                        spectrum,
                    ) {
                    Ok(msg) => msg,
                    Err(e) => {
                        let error_message = message.to_error_message(e.into());
                        error!("{}", &error_message);
                        Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
                        return;
                    }
                };

                Self::enqueue_message(
                    search_space_generation_message,
                    self.search_space_generation_queue.as_ref(),
                )
                .await;
            }
        }

        match self.storage.set_search_fully_enqueued(message.uuid()).await {
            Ok(_) => {}
            Err(e) => {
                let error_message = message.to_error_message(e.into());
                error!("{}", &error_message);
                Self::enqueue_message(error_message, self.error_queue.as_ref()).await;
                return;
            }
        }
        Self::ack_message(&message_id, self.indexing_queue.as_ref()).await;
        debug!("[{}] ack", &message_id);
        counter!(metrics_counter_name.clone()).increment(1);
    }
}
