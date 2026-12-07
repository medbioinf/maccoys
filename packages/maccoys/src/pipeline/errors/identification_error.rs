use thiserror::Error;

use super::{precursor_error::PrecursorValidationError, storage_error::StorageError};

#[derive(Error, Debug)]
pub enum IdentificationError {
    #[error("Could not get search parameters:\n\t{0}")]
    GetSearchParametersError(StorageError),
    #[error("Feature length mismatch")]
    FeatureLengthMismatch,
    #[error("Invalid precursor:\n\t{0}")]
    InvalidPrecursor(PrecursorValidationError),
    #[error("Error in LoOP calculation:\n\t{0}")]
    LoOPError(#[from] local_outlier_probabilities::error::Error),
    #[error("Error during msamanda scoring:\n\t{0}")]
    MsAmanda(Box<mzscoring::msamanda::score::Error>),
    #[error("Could not get {0} from mutex.")]
    MutexLockError(String),
    #[error("Unable to convert PSMs to parquet file: {0}")]
    ParquetConversionError(Box<crate::peptide_spectrum_match::Error>),
    #[error("No PSMs left to score (e.g. all PSMs were below the score threshold)")]
    NoPsms,
    #[error("Scaling feature is empty")]
    RobustScaling,
    #[error("Search parameters not found in storage.")]
    SearchParametersNotFoundError(),
    #[error("Error during xcorring:\n\t{0}")]
    XcorrError(Box<mzscoring::xcorr::error::Error>),
}
