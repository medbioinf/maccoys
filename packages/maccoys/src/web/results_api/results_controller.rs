use std::{path::PathBuf, sync::Arc};

use crate::{
    pipeline::utils::{get_ms_run_index_path, get_ms_run_mzml_path},
    web::web_error::WebError,
};
use anyhow::Result;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use maccoys_exchange_entities::results_api::{
    MsRun as MsRunResponse, Search as SearchResponse, Spectrum as SpectrumResponse,
};
use mzdata::{
    io::{MZFileReader, OffsetIndex, SpectrumSource},
    spectrum::SpectrumLike,
    MZReader,
};

pub struct ResultController;

impl ResultController {
    pub async fn show_search(
        State(results_dir): State<Arc<PathBuf>>,
        Path(uuid): Path<String>,
    ) -> Result<Response, WebError> {
        let search_dir = results_dir.join(&uuid);

        if !search_dir.exists() {
            return Ok((
                StatusCode::NOT_FOUND,
                serde_json::to_string(&SearchResponse::empty())?,
            )
                .into_response());
        }

        let ms_runs: Vec<String> = search_dir
            .read_dir()?
            .filter_map(|entry| {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(err) => return Some(Err(err.into())),
                };
                match entry.file_type() {
                    Ok(file_type) => {
                        if file_type.is_dir() {
                            Some(Ok(entry.file_name().to_string_lossy().to_string()))
                        } else {
                            None
                        }
                    }
                    Err(err) => Some(Err(err.into())),
                }
            })
            .collect::<Result<Vec<String>>>()?;

        Ok((
            StatusCode::NOT_FOUND,
            serde_json::to_string(&SearchResponse::new(uuid, ms_runs))?,
        )
            .into_response())
    }

    pub async fn show_ms_run(
        State(results_dir): State<Arc<PathBuf>>,
        Path((uuid, ms_run)): Path<(String, String)>,
    ) -> Result<Response, WebError> {
        let search_dir = results_dir.join(&uuid);

        if !search_dir.exists() {
            return Ok((
                StatusCode::NOT_FOUND,
                serde_json::to_string(&MsRunResponse::empty())?,
            )
                .into_response());
        }

        let ms_run_dir = search_dir.join(&ms_run);

        if !ms_run_dir.exists() {
            return Ok((
                StatusCode::NOT_FOUND,
                serde_json::to_string(&MsRunResponse::empty())?,
            )
                .into_response());
        }

        let ms_run_index_compressed =
            tokio::fs::read(results_dir.join(get_ms_run_index_path(&uuid, &ms_run))).await?;
        let ms_run_index_postcard = zstd::decode_all(ms_run_index_compressed.as_slice())?;
        let ms_run_index = postcard::from_bytes::<OffsetIndex>(&ms_run_index_postcard)?;

        Ok((
            StatusCode::NOT_FOUND,
            serde_json::to_string(&MsRunResponse::new(
                uuid,
                ms_run,
                ms_run_index
                    .keys()
                    .map(|s| s.to_string())
                    .collect::<Vec<String>>(),
            ))?,
        )
            .into_response())
    }

    pub async fn show_spectrum(
        State(results_dir): State<Arc<PathBuf>>,
        Path((uuid, ms_run, spectrum_id)): Path<(String, String, String)>,
    ) -> Result<Response, WebError> {
        let spectrum_id = urlencoding::decode(&spectrum_id)
            .map_err(|err| {
                WebError::new(
                    StatusCode::BAD_REQUEST,
                    format!("Failed to decode spectrum id: {}", err),
                )
            })?
            .to_string();

        let ms_run_index_path = results_dir.join(get_ms_run_index_path(&uuid, &ms_run));
        let run_mzml_path = get_ms_run_mzml_path(&uuid, &ms_run);

        if !ms_run_index_path.exists() {
            return Err(WebError::new(
                StatusCode::NOT_FOUND,
                "MS run index file not found".to_string(),
            ));
        }

        if !run_mzml_path.exists() {
            return Err(WebError::new(
                StatusCode::NOT_FOUND,
                "MS run mzML file not found".to_string(),
            ));
        }

        // Get spectrum from mzML file
        let ms_run_index_compressed = tokio::fs::read(&ms_run_index_path).await?;
        let ms_run_index_postcard = zstd::decode_all(ms_run_index_compressed.as_slice())?;
        let ms_run_index = postcard::from_bytes::<OffsetIndex>(&ms_run_index_postcard)?;

        let mut mzml_file = match MZReader::open_path(&run_mzml_path) {
            Ok(reader) => reader,
            Err(err) => {
                return Err(WebError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to open mzML file: {}", err),
                ))
            }
        };
        mzml_file.set_index(ms_run_index);

        let spectrum = match mzml_file.get_spectrum_by_id(&spectrum_id) {
            Some(spectrum) => spectrum,
            None => {
                return Err(WebError::new(
                    StatusCode::NOT_FOUND,
                    "Spectrum not found in ms run".to_string(),
                ))
            }
        };

        let (mz, intensity): (Vec<f64>, Vec<f64>) = spectrum
            .peaks()
            .iter()
            .map(|peak| (peak.mz, peak.intensity as f64))
            .unzip();

        let response = SpectrumResponse::new(uuid, ms_run, spectrum_id, mz, intensity);

        Ok((StatusCode::OK, serde_json::to_string(&response)?).into_response())
    }
}
