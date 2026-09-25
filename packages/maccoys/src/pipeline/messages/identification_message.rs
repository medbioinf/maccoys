use std::path::PathBuf;

use mzdata::{
    spectrum::{IonProperties, Precursor, PrecursorSelection, SpectrumLike},
    Spectrum,
};
use serde::{Deserialize, Serialize};

use crate::{
    peptide_spectrum_match::PeptideSpectrumMatchCollection,
    pipeline::errors::{
        identification_error::IdentificationError,
        pipeline_error::PipelineError,
        precursor_error::{require_single_precursor, PrecursorValidationError},
    },
    search_space::search_space_generator::InMemorySearchSpace,
};

use super::{
    error_message::ErrorMessage, is_message::IsMessage, publication_message::PublicationMessage,
};

const ID_PREFIX: &str = "maccoys_itentification_message";

/// Indexing message
///
#[derive(Debug, Serialize, Deserialize)]
pub struct IdentificationMessage {
    /// Search uuid
    uuid: String,
    /// MS run name
    ms_run_name: String,
    /// Spectrum ID
    spectrum_id: String,
    /// Spectrum
    spectrum: Spectrum,
    /// peptide candidates in ProForma format
    search_space: InMemorySearchSpace,
}

impl IdentificationMessage {
    /// Create a new search space generation message
    ///
    pub fn new(
        uuid: String,
        ms_run_name: String,
        spectrum_id: String,
        spectrum: Spectrum,
        search_space: InMemorySearchSpace,
    ) -> Self {
        Self {
            uuid,
            ms_run_name,
            spectrum_id,
            spectrum,
            search_space,
        }
    }

    /// Get the search uuid
    ///
    pub fn uuid(&self) -> &String {
        &self.uuid
    }

    /// Get the MS run name
    ///
    pub fn ms_run_name(&self) -> &String {
        &self.ms_run_name
    }

    /// Get the spectrum ID
    pub fn spectrum_id(&self) -> &String {
        &self.spectrum_id
    }

    pub fn spectrum(&self) -> &Spectrum {
        &self.spectrum
    }

    /// Returns the message's single precursor, or an error if the spectrum doesn't carry
    /// exactly one (it should always by the time an `IdentificationMessage` exists -
    /// search-space-generation reduces every spectrum down to one precursor - so this is the
    /// validation boundary for that invariant).
    ///
    pub fn precursor(&self) -> Result<&Precursor, PrecursorValidationError> {
        require_single_precursor(&self.spectrum)
    }

    /// Same as [`Self::precursor`], but trusts the invariant instead of propagating a
    /// `Result`, for callers that must stay infallible (`IsMessage`'s trait methods).
    ///
    fn expect_precursor(&self) -> &Precursor {
        self.spectrum
            .precursor()
            .expect("IdentificationMessage always carries exactly one precursor, set by search-space-generation")
    }

    /// Get the peptide candidates in ProForma format
    ///
    pub fn search_space(&self) -> &InMemorySearchSpace {
        &self.search_space
    }

    /// Takes and returns search_space, leaving an empty vector in its place
    ///
    pub fn take_search_space(&mut self) -> InMemorySearchSpace {
        std::mem::take(&mut self.search_space)
    }

    /// Creates a publication message for non result publication
    ///
    /// # Arguments
    /// * `file_path` - The relative path to the file to write content to
    /// * `content` - The content of the CSV file
    ///
    pub fn into_publication_message(
        &self,
        file_path: PathBuf,
        content: Vec<u8>,
    ) -> PublicationMessage {
        PublicationMessage::new(
            self.uuid.clone(),
            self.ms_run_name.clone(),
            self.spectrum_id.clone(),
            file_path,
            false,
            content,
        )
    }

    /// Create publication message for the PSMs
    ///
    /// # Arguments
    /// * `file_path` - The relative path to the file to write content to
    /// * `psms` - The PSMs to write to the Parquet file
    ///
    pub async fn into_final_publication_message(
        self,
        file_path: PathBuf,
        psms: PeptideSpectrumMatchCollection,
    ) -> Result<PublicationMessage, (Self, IdentificationError)> {
        // Lets assume the Parquet file has roughly half the same size as the PSMs due to compression
        let mut content: Vec<u8> = Vec::with_capacity(psms.size() / 2);

        if let Err(err) = psms.write_parquet(&mut content).await {
            return Err((
                self,
                IdentificationError::ParquetConversionError(Box::new(err)),
            ));
        }

        Ok(PublicationMessage::new(
            self.uuid,
            self.ms_run_name,
            self.spectrum_id,
            file_path,
            true,
            content,
        ))
    }
}

impl IsMessage for IdentificationMessage {
    fn to_error_message(&self, error: PipelineError) -> ErrorMessage {
        ErrorMessage::new(
            self.uuid.clone(),
            Some(self.ms_run_name.clone()),
            Some(self.spectrum_id.clone()),
            Some(self.expect_precursor().clone()),
            error,
        )
    }

    fn get_id(&self) -> String {
        let ion = self.expect_precursor().ion().expect(
            "exactly one selected ion with a charge, guaranteed since search-space-generation",
        );
        format!(
            "{}_{}_{}_{}_{}_{}",
            ID_PREFIX,
            self.uuid,
            self.ms_run_name,
            self.spectrum_id,
            ion.mz(),
            ion.charge().expect(
                "exactly one selected ion with a charge, guaranteed since search-space-generation"
            ),
        )
    }
}
