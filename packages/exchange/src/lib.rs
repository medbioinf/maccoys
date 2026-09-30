// Include readme in doc
#![doc = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/README.md"))]

/// Entites for the results API
pub mod results_api;

/// Arena-backed accumulator for peptide sequences
pub mod peptide_arena;
/// Column-oriented PSM storage shared by the pipeline, the web API and the frontend
pub mod psm_columns;
