use mzdata::spectrum::{IonProperties, Precursor, SelectedIon, SpectrumLike};
use thiserror::Error;

/// Error validating that a [`Precursor`] (or a spectrum's precursor list) satisfies the
/// single-ion, charge-known invariant the pipeline expects downstream of indexing's charge-state
/// untangling (see `indexing_task.rs`).
///
#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrecursorValidationError {
    #[error("spectrum has {0} precursors, expected exactly 1")]
    WrongPrecursorCount(usize),
    #[error("precursor has {0} selected ions, expected exactly 1")]
    WrongSelectedIonCount(usize),
    #[error("precursor's selected ion has no charge")]
    MissingCharge,
}

/// Validates that `precursor` has exactly one selected ion and that ion reports a charge.
///
/// Called once, where search-space-generation reduces a spectrum's (possibly several)
/// precursors down to individual (precursor, search space) pairs.
///
pub fn require_single_ion_with_charge(
    precursor: &Precursor,
) -> Result<(&SelectedIon, i32), PrecursorValidationError> {
    match precursor.ions.as_slice() {
        [ion] => ion
            .charge()
            .ok_or(PrecursorValidationError::MissingCharge)
            .map(|charge| (ion, charge)),
        ions => Err(PrecursorValidationError::WrongSelectedIonCount(ions.len())),
    }
}

/// Validates that `spectrum` carries exactly one precursor.
///
/// Called once, by `IdentificationMessage::precursor()` - the point where the pipeline needs
/// "the" precursor of a spectrum that search-space-generation has already reduced to one.
///
pub fn require_single_precursor<S: SpectrumLike>(
    spectrum: &S,
) -> Result<&Precursor, PrecursorValidationError> {
    match spectrum.precursor_count() {
        1 => Ok(spectrum.precursor().unwrap()),
        n => Err(PrecursorValidationError::WrongPrecursorCount(n)),
    }
}
