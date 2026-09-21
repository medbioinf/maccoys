use std::{fmt::Display, io::Cursor};

use mzdata::spectrum::{IonProperties, Precursor, PrecursorSelection};
use serde::{Deserialize, Serialize};

use crate::pipeline::errors::pipeline_error::PipelineError;

use super::is_message::IsMessage;

const ID_PREFIX: &str = "maccoys_error_message";

/// Best-effort `mz:charge` formatting of a precursor's selected ion, for diagnostics only.
///
/// Unlike other places that carry a `Precursor` (which can assume search-space-generation's
/// exactly-one-ion-with-charge invariant), an `ErrorMessage`'s precursor may be exactly the
/// invalid one a `PrecursorValidationError` was raised about - so this must not panic on a
/// missing/ambiguous ion or a missing charge, and reports "n/a" instead.
///
fn format_precursor_ion(precursor: &Precursor) -> String {
    match precursor.ion() {
        Some(ion) => format!(
            "{}:{}",
            ion.mz(),
            ion.charge()
                .map(|charge| charge.to_string())
                .unwrap_or_else(|| "n/a".to_string())
        ),
        None => "n/a".to_string(),
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ErrorMessage {
    /// Search uuid
    uuid: String,
    /// MS run
    ms_run_name: Option<String>,
    /// spectrum id
    spectrum_id: Option<String>,
    /// Precursor (m/z, charge)
    precursor: Option<Precursor>,
    /// Error message
    error: String,
}

impl ErrorMessage {
    pub fn new(
        uuid: String,
        ms_run_name: Option<String>,
        spectrum_id: Option<String>,
        precursor: Option<Precursor>,
        error: PipelineError,
    ) -> Self {
        let error = format!("{}", error);
        Self {
            uuid,
            ms_run_name,
            spectrum_id,
            precursor,
            error,
        }
    }

    /// Get the search uuid
    ///
    pub fn uuid(&self) -> &String {
        &self.uuid
    }

    /// Get the MS run name
    ///
    pub fn ms_run_name(&self) -> &Option<String> {
        &self.ms_run_name
    }

    /// Get the spectrum ID
    ///
    pub fn spectrum_id(&self) -> &Option<String> {
        &self.spectrum_id
    }

    /// Get the precursor
    ///
    pub fn precursor(&self) -> &Option<Precursor> {
        &self.precursor
    }

    /// Get the error message
    ///
    pub fn error(&self) -> &String {
        &self.error
    }
}

impl IsMessage for ErrorMessage {
    fn to_error_message(&self, error: PipelineError) -> Self {
        Self::new(
            self.uuid.clone(),
            self.ms_run_name.clone(),
            self.spectrum_id.clone(),
            self.precursor.clone(),
            error,
        )
    }

    fn get_id(&self) -> String {
        let mut cursor = Cursor::new(self.error.as_bytes());
        format!(
            "{}_{}_{}_{}_{}_{}",
            ID_PREFIX,
            self.uuid,
            self.ms_run_name.as_deref().unwrap_or(""),
            self.spectrum_id.as_deref().unwrap_or(""),
            self.precursor()
                .as_ref()
                .map(format_precursor_ion)
                .unwrap_or_default(),
            murmur3::murmur3_x64_128(&mut cursor, 0).unwrap_or(self.error.len() as u128),
        )
    }
}

impl Display for ErrorMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut location = self.uuid.clone();
        if let Some(ms_run) = &self.ms_run_name {
            location.push_str(&format!(" / {}", ms_run));
        }
        if let Some(spectrum_id) = &self.spectrum_id {
            location.push_str(&format!(" / {}", spectrum_id));
        }
        if let Some(precursor) = &self.precursor {
            location.push_str(&format!(" / ({})", format_precursor_ion(precursor)));
        }
        write!(f, "[{}] {}", location, self.error)
    }
}
