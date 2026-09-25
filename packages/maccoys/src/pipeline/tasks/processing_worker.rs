use std::{
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use signal_hook::{consts::SIGINT, iterator::Signals};
use tracing::info;

use crate::pipeline::{
    configuration::StandaloneProcessingConfiguration,
    errors::pipeline_error::PipelineError,
    messages::{
        error_message::ErrorMessage, identification_message::IdentificationMessage,
        publication_message::PublicationMessage,
        search_space_generation_message::SearchSpaceGenerationMessage,
    },
    queue::{HttpPipelineQueue, PipelineQueue},
    storage::{PipelineStorage, RedisPipelineStorage},
    tasks::{
        identification_task::IdentificationTask,
        search_space_generation_task::SearchSpaceGenerationTask,
        task::Task,
    },
};

/// Label used for Loki tracing, identifying this process as the combined processing worker.
/// Free function mirroring the per-task `loki_tracing_label_value` functions, since this
/// module runs multiple task types rather than implementing [`Task`] itself.
///
pub fn loki_tracing_label_value() -> &'static str {
    "maccoys_processing"
}

/// Runs search space generation and identification (incl. scoring) in one process, as two
/// independent task pools: search space generation is I/O-bound (waiting on MaCPepDB) while
/// identification is CPU-bound, so search space generation keeps the identification queue
/// filled without taking away identification slots. Standalone entrypoint used by the `maccoys pipeline processing` CLI
/// command; always talks to the HTTP queue broker and Redis storage, mirroring each individual
/// stage's own `run_standalone`.
///
/// # Arguments
/// * `config_file_path` - Path to the configuration file
///
pub async fn run_standalone(config_file_path: PathBuf) -> Result<(), PipelineError> {
    let config = &fs::read_to_string(&config_file_path).map_err(|err| {
        PipelineError::FileReadError(config_file_path.to_string_lossy().to_string(), err)
    })?;

    let config: StandaloneProcessingConfiguration = toml::from_str(config).map_err(|err| {
        PipelineError::ConfigDeserializationError(
            config_file_path.to_string_lossy().to_string(),
            err,
        )
    })?;

    let search_space_generation_queue = Arc::new(
        HttpPipelineQueue::<SearchSpaceGenerationMessage>::new(&config.search_space_generation)
            .await?,
    );
    let identification_queue =
        Arc::new(HttpPipelineQueue::<IdentificationMessage>::new(&config.identification).await?);
    let publication_queue =
        Arc::new(HttpPipelineQueue::<PublicationMessage>::new(&config.publication).await?);
    let error_queue = Arc::new(HttpPipelineQueue::<ErrorMessage>::new(&config.error).await?);

    let storage = Arc::new(RedisPipelineStorage::new(&config.storage).await?);

    let search_space_generation_config = Arc::new(config.search_space_generation.clone());

    let mut signals = Signals::new([SIGINT]).map_err(PipelineError::SignalHandlerError)?;

    let stop_flag = Arc::new(AtomicBool::new(false));

    let signal_stop_flag = stop_flag.clone();
    std::thread::spawn(move || {
        for sig in signals.forever() {
            if sig == SIGINT {
                info!("Gracefully stopping.");
                signal_stop_flag.store(true, Ordering::Relaxed);
            }
        }
    });

    let search_space_generation_handles = (0..config.search_space_generation.num_tasks).map(|_| {
        tokio::spawn(
            SearchSpaceGenerationTask::new(
                search_space_generation_config.clone(),
                storage.clone(),
                search_space_generation_queue.clone(),
                identification_queue.clone(),
                publication_queue.clone(),
                error_queue.clone(),
                stop_flag.clone(),
            )
            .run_with_slot_limit(),
        )
    });

    let identification_handles = (0..config.num_tasks).map(|_| {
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
    });

    let handles: Vec<tokio::task::JoinHandle<()>> = search_space_generation_handles
        .chain(identification_handles)
        .collect();

    for handle in handles {
        handle.await?;
    }

    Ok(())
}
