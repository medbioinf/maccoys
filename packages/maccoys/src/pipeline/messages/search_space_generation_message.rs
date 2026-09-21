use std::{io::Cursor, path::PathBuf};

use mzdata::{
    spectrum::{IonProperties, Precursor, PrecursorSelection, SpectrumLike},
    Spectrum,
};
use serde::{Deserialize, Serialize};

use crate::{
    pipeline::{
        errors::pipeline_error::PipelineError, messages::publication_message::PublicationMessage,
    },
    search_space::search_space_generator::InMemorySearchSpace,
};

use super::{
    error_message::ErrorMessage, identification_message::IdentificationMessage,
    is_message::IsMessage,
};

const ID_PREFIX: &str = "maccoys_search_space_generation_message";

/// Search space generation message
///
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchSpaceGenerationMessage {
    /// Search uuid
    uuid: String,
    /// MS run name
    ms_run_name: String,
    /// Spectrum ID
    spectrum_id: String,
    /// Spectrum
    spectrum: Spectrum,
}

impl SearchSpaceGenerationMessage {
    /// Create a new search space generation message
    ///
    pub fn new(uuid: String, ms_run_name: String, spectrum_id: String, spectrum: Spectrum) -> Self {
        Self {
            uuid,
            ms_run_name,
            spectrum_id,
            spectrum,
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

    /// Converts this into a IdenitificationMessage
    ///
    /// # Arguments
    /// * `precursor` - Precursor (m/z, charge) used for generating the search space
    /// * `peptides` - peptide candidates in ProForma format
    ///
    pub fn into_identification_message(
        &self,
        precursor: Precursor,
        search_space: InMemorySearchSpace,
    ) -> IdentificationMessage {
        let mut spectrum = self.spectrum().clone();
        spectrum.description.precursor.clear();
        spectrum.add_precursor(precursor);

        IdentificationMessage::new(
            self.uuid.clone(),
            self.ms_run_name.clone(),
            self.spectrum_id.clone(),
            spectrum,
            search_space,
        )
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

    /// Converts this into a Error message with precursor
    ///
    /// # Arguments
    /// * `error` - Error
    /// * `precursor` - Precursor (m/z, charge) used for generating the search space
    ///
    pub fn to_error_message_with_precursor(
        &self,
        error: PipelineError,
        precursor: Precursor,
    ) -> ErrorMessage {
        ErrorMessage::new(
            self.uuid.clone(),
            Some(self.ms_run_name.clone()),
            Some(self.spectrum_id.clone()),
            Some(precursor),
            error,
        )
    }
}

impl IsMessage for SearchSpaceGenerationMessage {
    fn to_error_message(&self, error: PipelineError) -> ErrorMessage {
        ErrorMessage::new(
            self.uuid.clone(),
            Some(self.ms_run_name.clone()),
            Some(self.spectrum_id.clone()),
            None,
            error,
        )
    }

    fn get_id(&self) -> String {
        let spectrum_characteristics_string = format!(
            "{}|{}|{}",
            self.spectrum
                .peaks()
                .iter()
                .map(|p| format!("{}", p.mz))
                .collect::<Vec<String>>()
                .join(","),
            self.spectrum
                .peaks()
                .iter()
                .map(|p| format!("{}", p.intensity))
                .collect::<Vec<String>>()
                .join(","),
            self.spectrum
                .precursor_iter()
                .map(|p| match p.ion() {
                    Some(ion) => format!("{}:{}", ion.mz(), ion.charge().unwrap_or_default()),
                    None => String::new(),
                })
                .collect::<Vec<String>>()
                .join(","),
        );

        let mut cursor = Cursor::new(&spectrum_characteristics_string);
        format!(
            "{}_{}_{}_{}_{}",
            ID_PREFIX,
            self.uuid,
            self.ms_run_name,
            self.spectrum_id,
            murmur3::murmur3_x64_128(&mut cursor, 0).unwrap_or(self.uuid.len() as u128),
        )
    }
}
