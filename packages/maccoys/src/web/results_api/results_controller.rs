use std::{path::PathBuf, sync::Arc};

use crate::{
    peptide_spectrum_match::{Error as PsmError, PeptideSpectrumMatchCollection},
    pipeline::utils::{
        create_dir_path_on_spectrum_level, decode_path_component, get_ms_run_index_path,
        get_ms_run_mzml_path, precursor_mz_and_charge,
    },
};
use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use maccoys_exchange_entities::psm_columns::PsmView;
use maccoys_exchange_entities::results_api::{
    MsRun as MsRunResponse, PsmCollection as PsmCollectionResponse, PsmCollectionTooLarge,
    PsmRow as PsmRowResponse, ScoreHit as ScoreHitResponse, ScoreHits as ScoreHitsResponse,
    ScoreKind, Search as SearchResponse, Spectrum as SpectrumResponse,
    SpectrumPeaks as SpectrumPeaksResponse,
};
use mzdata::{
    io::{MZFileReader, OffsetIndex, SpectrumSource},
    spectrum::{bindata::ArrayRetrievalError, SpectrumLike},
    MZReader,
};

/// Request header with which a client announces how many bytes of (uncompressed) PSM data it
/// is willing to hold in memory. `show_precursor` answers `413 Payload Too Large` if the
/// collection needs more.
pub const MAX_SIZE_HEADER: &str = "x-max-size";

/// Query params for `download_precursor`, e.g. `?format=parquet`.
#[derive(serde::Deserialize)]
pub struct DownloadQuery {
    format: DownloadFormat,
}

#[derive(serde::Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
pub enum DownloadFormat {
    Json,
    Parquet,
}

/// JSON download representation of a PSM collection: one object per PSM.
#[derive(serde::Serialize)]
struct PsmDownload {
    scan_id: String,
    mz: f64,
    charge: i32,
    experimental_mass: f64,
    rows: Vec<PsmRowResponse>,
}

/// `limit` used by `score_hits` when the client doesn't specify one.
const DEFAULT_SCORE_HITS_LIMIT: usize = 500;
/// LoOP score above which precursors are reported by `score_hits` when no threshold is given.
const DEFAULT_SCORE_HITS_THRESHOLD: f64 = 0.95;

/// Query params for `score_hits`, e.g. `?score=xcorr&threshold=2.5&limit=100`. `score` defaults
/// to `loop_score`; `threshold` defaults to 0.95 for it and 0 for the other scores.
#[derive(serde::Deserialize)]
pub struct ScoreHitsQuery {
    score: Option<ScoreKind>,
    threshold: Option<f64>,
    limit: Option<usize>,
}

/// Errors that can occur while handling results API endpoints.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("failed to decode spectrum id: {0}")]
    SpectrumIdDecode(#[from] std::string::FromUtf8Error),
    #[error("search not found")]
    SearchNotFound,
    #[error("background task failed: {0}")]
    Join(#[from] tokio::task::JoinError),
    #[error("spectrum not found")]
    SpectrumNotFound,
    #[error("precursor not found")]
    PrecursorNotFound,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Postcard(#[from] postcard::Error),
    #[error(transparent)]
    PeptideSpectrumMatch(#[from] PsmError),
    #[error(transparent)]
    ArrayRetrieval(#[from] ArrayRetrievalError),
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = match &self {
            Self::SpectrumIdDecode(_) => StatusCode::BAD_REQUEST,
            Self::SearchNotFound | Self::SpectrumNotFound | Self::PrecursorNotFound => {
                StatusCode::NOT_FOUND
            }
            Self::Io(_)
            | Self::Join(_)
            | Self::Json(_)
            | Self::Postcard(_)
            | Self::PeptideSpectrumMatch(_)
            | Self::ArrayRetrieval(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, self.to_string()).into_response()
    }
}

pub struct ResultController;

impl ResultController {
    /// Reads and decodes the `OffsetIndex` persisted by the indexing stage for a given ms-run.
    #[allow(clippy::ptr_arg)]
    async fn load_ms_run_index(
        results_dir: &PathBuf,
        uuid: &str,
        ms_run: &str,
    ) -> Result<OffsetIndex, Error> {
        let ms_run_index_compressed =
            tokio::fs::read(results_dir.join(get_ms_run_index_path(uuid, ms_run))).await?;
        let ms_run_index_postcard = zstd::decode_all(ms_run_index_compressed.as_slice())?;
        Ok(postcard::from_bytes::<OffsetIndex>(&ms_run_index_postcard)?)
    }

    pub async fn show_search(
        State(results_dir): State<Arc<PathBuf>>,
        Path(uuid): Path<String>,
    ) -> Result<Response, Error> {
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
                    Err(err) => return Some(Err(err)),
                };
                match entry.file_type() {
                    Ok(file_type) => {
                        if file_type.is_dir() {
                            Some(Ok(decode_dir_name(&entry.file_name().to_string_lossy())))
                        } else {
                            None
                        }
                    }
                    Err(err) => Some(Err(err)),
                }
            })
            .collect::<Result<Vec<String>, std::io::Error>>()?;

        Ok((
            StatusCode::OK,
            serde_json::to_string(&SearchResponse::new(uuid, ms_runs))?,
        )
            .into_response())
    }

    /// Lists precursors of a search whose best PSM has the selected `score` (default LoOP)
    /// above `threshold`, best first. Scans every precursor parquet of the search, reading
    /// only the score stats from the parquet footer.
    pub async fn score_hits(
        State(results_dir): State<Arc<PathBuf>>,
        Path(uuid): Path<String>,
        Query(query): Query<ScoreHitsQuery>,
    ) -> Result<Response, Error> {
        let search_dir = results_dir.join(&uuid);
        if !search_dir.is_dir() {
            return Err(Error::SearchNotFound);
        }
        let score_kind = query.score.unwrap_or_default();
        let threshold = query.threshold.unwrap_or(match score_kind {
            ScoreKind::LoopScore => DEFAULT_SCORE_HITS_THRESHOLD,
            _ => 0.0,
        });
        let limit = query.limit.unwrap_or(DEFAULT_SCORE_HITS_LIMIT);

        let mut hits =
            tokio::task::spawn_blocking(move || -> Result<Vec<ScoreHitResponse>, Error> {
                let mut hits = Vec::new();
                for ms_run_entry in search_dir.read_dir()? {
                    let ms_run_entry = ms_run_entry?;
                    if !ms_run_entry.file_type()?.is_dir() {
                        continue;
                    }
                    let ms_run_name = decode_dir_name(&ms_run_entry.file_name().to_string_lossy());
                    for spectrum_entry in ms_run_entry.path().read_dir()? {
                        let spectrum_entry = spectrum_entry?;
                        if !spectrum_entry.file_type()?.is_dir() {
                            continue;
                        }
                        let spectrum_id =
                            decode_dir_name(&spectrum_entry.file_name().to_string_lossy());
                        for precursor_entry in spectrum_entry.path().read_dir()? {
                            let path = precursor_entry?.path();
                            if path.extension().and_then(|ext| ext.to_str()) != Some("parquet") {
                                continue;
                            }
                            let Some(precursor_id) = path.file_stem() else {
                                continue;
                            };
                            // Footer-only read, no column data is decoded.
                            let stats = match PeptideSpectrumMatchCollection::read_score_stats(
                                std::fs::File::open(&path)?,
                            ) {
                                Ok(Some(stats)) => stats,
                                Ok(None) => {
                                    tracing::warn!("skipping {}: no score stats", path.display());
                                    continue;
                                }
                                Err(err) => {
                                    tracing::warn!("skipping {}: {}", path.display(), err);
                                    continue;
                                }
                            };
                            let range = match score_kind {
                                ScoreKind::LoopScore => stats.loop_score,
                                ScoreKind::Xcorr => stats.xcorr,
                                ScoreKind::Msamanda => stats.msamanda,
                            };
                            let max_score = range.map(|range| range.max);
                            if let Some(score) = max_score.filter(|score| *score > threshold) {
                                hits.push(ScoreHitResponse::new(
                                    ms_run_name.clone(),
                                    spectrum_id.clone(),
                                    precursor_id.to_string_lossy().to_string(),
                                    score,
                                ));
                            }
                        }
                    }
                }
                Ok(hits)
            })
            .await??;

        hits.sort_by(|a, b| b.get_max_score().total_cmp(&a.get_max_score()));
        let truncated = hits.len() > limit;
        hits.truncate(limit);

        Ok((
            StatusCode::OK,
            serde_json::to_string(&ScoreHitsResponse::new(
                uuid, score_kind, threshold, truncated, hits,
            ))?,
        )
            .into_response())
    }

    pub async fn show_ms_run(
        State(results_dir): State<Arc<PathBuf>>,
        Path((uuid, ms_run)): Path<(String, String)>,
    ) -> Result<Response, Error> {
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

        let ms_run_index = Self::load_ms_run_index(&results_dir, &uuid, &ms_run).await?;

        Ok((
            StatusCode::OK,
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
    ) -> Result<Response, Error> {
        let spectrum_id = urlencoding::decode(&spectrum_id)?.to_string();

        let spectrum_dir = results_dir.join(create_dir_path_on_spectrum_level(
            &uuid,
            &ms_run,
            &spectrum_id,
        ));

        if !spectrum_dir.exists() {
            return Err(Error::SpectrumNotFound);
        }

        let precursors: Vec<String> = spectrum_dir
            .read_dir()?
            .filter_map(|entry| -> Option<Result<String, std::io::Error>> {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(err) => return Some(Err(err)),
                };
                match entry.file_type() {
                    Ok(file_type) if file_type.is_file() => {
                        let path = entry.path();
                        (path.extension().and_then(|ext| ext.to_str()) == Some("parquet"))
                            .then(|| path.file_stem().map(|s| s.to_string_lossy().to_string()))
                            .flatten()
                            .map(Ok)
                    }
                    Ok(_) => None,
                    Err(err) => Some(Err(err)),
                }
            })
            .collect::<Result<Vec<String>, std::io::Error>>()?;

        let response = SpectrumResponse::new(uuid, ms_run, spectrum_id, precursors);

        Ok((StatusCode::OK, serde_json::to_string(&response)?).into_response())
    }

    pub async fn show_spectrum_peaks(
        State(results_dir): State<Arc<PathBuf>>,
        Path((uuid, ms_run, spectrum_id)): Path<(String, String, String)>,
    ) -> Result<Response, Error> {
        let spectrum_id = urlencoding::decode(&spectrum_id)?.to_string();

        let ms_run_index = Self::load_ms_run_index(&results_dir, &uuid, &ms_run).await?;

        let mzml_path = results_dir.join(get_ms_run_mzml_path(&uuid, &ms_run));
        let mut mz_reader = MZReader::open_path(&mzml_path)?;
        mz_reader.set_index(ms_run_index);

        let spectrum = mz_reader
            .get_spectrum_by_id(&spectrum_id)
            .ok_or(Error::SpectrumNotFound)?;

        let (mz, intensity) = match spectrum.raw_arrays() {
            Some(arrays) => (
                arrays.mzs()?.into_owned(),
                arrays.intensities()?.into_owned(),
            ),
            None => (Vec::new(), Vec::new()),
        };

        let response = SpectrumPeaksResponse::new(mz, intensity);

        Ok((StatusCode::OK, serde_json::to_string(&response)?).into_response())
    }

    /// Locates the parquet file of a precursor, or `PrecursorNotFound`.
    async fn precursor_path(
        results_dir: &std::path::Path,
        uuid: &str,
        ms_run: &str,
        spectrum_id: &str,
        precursor_id: &str,
    ) -> Result<PathBuf, Error> {
        let spectrum_id = urlencoding::decode(spectrum_id)?.to_string();
        let precursor_id = urlencoding::decode(precursor_id)?.to_string();

        let precursor_path = results_dir
            .join(create_dir_path_on_spectrum_level(
                uuid,
                ms_run,
                &spectrum_id,
            ))
            .join(format!("{}.parquet", precursor_id));

        if !precursor_path.exists() {
            return Err(Error::PrecursorNotFound);
        }
        Ok(precursor_path)
    }

    /// Returns the whole PSM collection of a precursor, postcard encoded (and compressed by
    /// the compression layer, if the client accepts it).
    ///
    /// If the client sent an `X-Max-Size` header and the collection's in-memory size exceeds
    /// it, a `413` with a [`PsmCollectionTooLarge`] JSON body is returned instead.
    ///
    pub async fn show_precursor(
        State(results_dir): State<Arc<PathBuf>>,
        Path((uuid, ms_run, spectrum_id, precursor_id)): Path<(String, String, String, String)>,
        headers: HeaderMap,
    ) -> Result<Response, Error> {
        let precursor_path =
            Self::precursor_path(&results_dir, &uuid, &ms_run, &spectrum_id, &precursor_id).await?;

        let max_size = headers
            .get(MAX_SIZE_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<usize>().ok());

        let psms =
            PeptideSpectrumMatchCollection::read_parquet(std::fs::File::open(&precursor_path)?)
                .await?;

        let required_bytes = psms.columns().size();
        if let Some(max_bytes) = max_size {
            if required_bytes > max_bytes {
                return Ok((
                    StatusCode::PAYLOAD_TOO_LARGE,
                    serde_json::to_string(&PsmCollectionTooLarge {
                        total_rows: psms.len(),
                        required_bytes,
                        max_bytes,
                    })?,
                )
                    .into_response());
            }
        }

        let (mz, charge) = precursor_mz_and_charge(psms.precursor());
        let scan_id = psms.scan_id().to_string();
        let experimental_mass = psms.experimental_mass();

        let response =
            PsmCollectionResponse::new(scan_id, mz, charge, experimental_mass, psms.into_columns());

        Ok((
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/octet-stream")],
            response.to_postcard()?,
        )
            .into_response())
    }

    /// Downloads the complete, unfiltered PSM collection of a precursor as JSON (one object
    /// per PSM) or as the stored parquet file.
    ///
    pub async fn download_precursor(
        State(results_dir): State<Arc<PathBuf>>,
        Path((uuid, ms_run, spectrum_id, precursor_id)): Path<(String, String, String, String)>,
        Query(query): Query<DownloadQuery>,
    ) -> Result<Response, Error> {
        let precursor_path =
            Self::precursor_path(&results_dir, &uuid, &ms_run, &spectrum_id, &precursor_id).await?;
        let file_stem = format!("{}_{}", urlencoding::decode(&spectrum_id)?, precursor_id)
            .replace(['/', '\\', '"'], "_");

        match query.format {
            DownloadFormat::Parquet => {
                let file = tokio::fs::File::open(&precursor_path).await?;
                let length = file.metadata().await?.len();
                Ok((
                    StatusCode::OK,
                    [
                        (
                            header::CONTENT_TYPE,
                            "application/vnd.apache.parquet".to_string(),
                        ),
                        (
                            header::CONTENT_DISPOSITION,
                            format!("attachment; filename=\"{file_stem}.parquet\""),
                        ),
                        (header::CONTENT_LENGTH, length.to_string()),
                        // Parquet is already zstd compressed, skip the compression layer.
                        (header::CONTENT_ENCODING, "identity".to_string()),
                    ],
                    Body::from_stream(tokio_util::io::ReaderStream::new(file)),
                )
                    .into_response())
            }
            DownloadFormat::Json => {
                let psms = PeptideSpectrumMatchCollection::read_parquet(std::fs::File::open(
                    &precursor_path,
                )?)
                .await?;
                let (mz, charge) = precursor_mz_and_charge(psms.precursor());
                let experimental_mass = psms.experimental_mass();
                let columns = psms.columns();
                let view = PsmView::new(columns);
                let rows = (0..columns.len())
                    .map(|idx| view.row(columns, experimental_mass, idx))
                    .collect();
                let body = serde_json::to_vec(&PsmDownload {
                    scan_id: psms.scan_id().to_string(),
                    mz,
                    charge,
                    experimental_mass,
                    rows,
                })?;
                Ok((
                    StatusCode::OK,
                    [
                        (header::CONTENT_TYPE, "application/json".to_string()),
                        (
                            header::CONTENT_DISPOSITION,
                            format!("attachment; filename=\"{file_stem}.json\""),
                        ),
                    ],
                    body,
                )
                    .into_response())
            }
        }
    }
}

/// Decodes a result directory name back to the original ms-run name / spectrum ID, falling back
/// to the raw directory name if it is not a valid encoding.
fn decode_dir_name(dir_name: &str) -> String {
    decode_path_component(dir_name).unwrap_or_else(|_| dir_name.to_string())
}

#[cfg(test)]
mod tests {
    use std::env::temp_dir;

    use maccoys_exchange_entities::results_api::SpectrumPeaks;

    use super::*;

    /// Verifies `show_spectrum_peaks` end-to-end against a real mzML file: builds and persists
    /// an `OffsetIndex` the same way the indexing stage does, then reads it back through the
    /// handler and confirms the returned mz/intensity arrays are non-empty and equal length.
    #[tokio::test]
    async fn test_show_spectrum_peaks() {
        let uuid = "test-uuid";
        let ms_run = "test_run";
        let spectrum_id = "controllerType=0 controllerNumber=1 scan=14391";

        let results_dir = temp_dir().join("maccoys.tests.results_controller.spectrum_peaks");

        let mzml_path = results_dir.join(get_ms_run_mzml_path(uuid, ms_run));
        std::fs::create_dir_all(mzml_path.parent().unwrap()).unwrap();
        std::fs::copy(
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .unwrap()
                .parent()
                .unwrap()
                .join("test_files")
                .join("LFQ_Orbitrap_DDA_Condition_A_Sample_Alpha_01.20random.mzML"),
            &mzml_path,
        )
        .unwrap();

        let mut mz_reader = MZReader::open_path(&mzml_path).unwrap();
        let index = match &mut mz_reader {
            MZReader::MzML(ref mut mzml) => {
                mzml.build_index();
                mzml.get_index().clone()
            }
            _ => panic!("expected an MzML reader"),
        };
        let index_postcard = postcard::to_allocvec(&index).unwrap();
        let index_postcard_compressed = zstd::encode_all(index_postcard.as_slice(), 3).unwrap();
        std::fs::write(
            results_dir.join(get_ms_run_index_path(uuid, ms_run)),
            index_postcard_compressed,
        )
        .unwrap();

        let response = ResultController::show_spectrum_peaks(
            State(Arc::new(results_dir)),
            Path((
                uuid.to_string(),
                ms_run.to_string(),
                spectrum_id.to_string(),
            )),
        )
        .await
        .unwrap();

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let peaks: SpectrumPeaks = serde_json::from_slice(&body).unwrap();

        assert!(!peaks.get_mz().is_empty());
        assert_eq!(peaks.get_mz().len(), peaks.get_intensity().len());
    }
}

/// Decodes a result directory name back to the original ms-run name / spectrum ID, falling back
/// to the raw directory name if it is not a valid encoding.
fn decode_dir_name(dir_name: &str) -> String {
    decode_path_component(dir_name).unwrap_or_else(|_| dir_name.to_string())
}
