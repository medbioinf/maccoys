use std::{borrow::Cow, io::Write, sync::Arc};

use macpepdb::mass::mass_to_charge_to_dalton;
use mzdata::spectrum::{IonProperties, Precursor, PrecursorSelection};
use parquet::{
    basic::{Compression, ZstdLevel},
    column::reader::ColumnReaderImpl,
    data_type::{ByteArray, ByteArrayType, DataType, DoubleType, Int64Type},
    file::{
        metadata::KeyValue,
        properties::WriterProperties,
        reader::{ChunkReader, FileReader, RowGroupReader, SerializedFileReader},
        writer::SerializedFileWriter,
    },
    schema::parser::parse_message_type,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use maccoys_exchange_entities::{peptide_arena::PeptideArena, psm_columns::PsmColumns};

/// Key under which the [`PsmCollectionMetadata`] is stored in the parquet file's
/// key-value metadata (footer), since `scan_id`/`precursor`/`experimental_mass`
/// are not part of the columnar `values` DataFrame.
///
const PSM_METADATA_KEY: &str = "maccoys.psm_collection";

/// Parquet schema for the per-PSM columns of a [`PeptideSpectrumMatchCollection`].
/// Column order here fixes the column index used by both [`PeptideSpectrumMatchCollection::write_parquet`]
/// and [`PeptideSpectrumMatchCollection::read_parquet`].
///
const PSM_PARQUET_SCHEMA: &str = "
    message psm_collection {
        REQUIRED BYTE_ARRAY peptide (UTF8);
        REQUIRED DOUBLE xcorr;
        REQUIRED INT64 ions_total;
        REQUIRED INT64 ions_matched;
        REQUIRED DOUBLE theoretical_mass;
        OPTIONAL DOUBLE second_theoretical_mass;
        OPTIONAL DOUBLE loop_score;
        REQUIRED DOUBLE msamanda;
        REQUIRED INT64 msamanda_ions_matched;
    }
";

/// Errors that can occur while reading/writing a [`PeptideSpectrumMatchCollection`]
/// to/from a parquet file.
///
#[derive(Debug, Error)]
pub enum Error {
    #[error("Failed to read parquet input:\n\t{0}")]
    Io(#[from] std::io::Error),
    #[error("Parquet error:\n\t{0}")]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error("Failed to (de)serialize PSM collection metadata:\n\t{0}")]
    Metadata(#[from] serde_json::Error),
    #[error("Parquet file is missing metadata")]
    MissingMetadata,
    #[error("Parquet file is missing the `{PSM_METADATA_KEY}` key-value metadata entry")]
    MissingPsmMetadata,
    #[error("Parquet file is missing the `{PSM_METADATA_KEY}` key-value metadata value")]
    MissingPsmMetadataValue,
    #[error("Parquet file is missing column `{0}` or it has an unexpected data type")]
    InvalidColumn(&'static str),
    #[error("Peptide (incl. ProForma modification annotations) is too long:\n\t{0}")]
    PeptideTooLong(#[from] crate::peptide_arena::SequenceTooLongError),
}

/// Scalar attributes of a [`PeptideSpectrumMatchCollection`] that are shared by
/// every row and therefore stored once as parquet file-level metadata instead of
/// as columns.
///
#[derive(Serialize, Deserialize)]
struct PsmCollectionMetadata {
    scan_id: String,
    precursor: Precursor,
    experimental_mass: f64,
    /// Absent in files written before score stats were introduced.
    #[serde(default)]
    score_stats: Option<ScoreStats>,
}

/// Minimum and maximum of a score column, ignoring NaN.
///
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct MinMax {
    pub min: f64,
    pub max: f64,
}

impl MinMax {
    fn from_values(values: &[f64]) -> Option<Self> {
        values
            .iter()
            .copied()
            .filter(|value| !value.is_nan())
            .fold(None, |acc, value| match acc {
                None => Some(Self {
                    min: value,
                    max: value,
                }),
                Some(acc) => Some(Self {
                    min: acc.min.min(value),
                    max: acc.max.max(value),
                }),
            })
    }
}

/// Summary of the score columns, stored in the parquet footer so that filters can skip
/// files without reading any column data. A `None` range means the column is empty or unscored.
///
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ScoreStats {
    pub psm_count: u64,
    pub xcorr: Option<MinMax>,
    pub loop_score: Option<MinMax>,
    pub msamanda: Option<MinMax>,
}

impl ScoreStats {
    fn from_columns(columns: &PsmColumns) -> Self {
        Self {
            psm_count: columns.xcorr_col().len() as u64,
            xcorr: MinMax::from_values(columns.xcorr_col()),
            loop_score: columns.loop_score_col().and_then(MinMax::from_values),
            msamanda: MinMax::from_values(columns.msamanda_col()),
        }
    }
}

/// Reads and deserializes the [`PsmCollectionMetadata`] from the parquet footer.
///
fn read_psm_metadata<R: ChunkReader + 'static>(
    file_reader: &SerializedFileReader<R>,
) -> Result<PsmCollectionMetadata, Error> {
    let metadata_json = file_reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .ok_or(Error::MissingMetadata)?
        .iter()
        .find(|kv| kv.key == PSM_METADATA_KEY)
        .ok_or(Error::MissingPsmMetadata)?
        .value
        .as_ref()
        .ok_or(Error::MissingPsmMetadataValue)?;
    Ok(serde_json::from_str(metadata_json)?)
}

/// Struct representing a peptide-spectrum match (PSM)
///
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PeptideSpectrumMatch<'a> {
    /// Scan ID
    scan_id: Cow<'a, str>,
    /// Amino acid sequence of the peptide in ProForma format
    peptide: Cow<'a, str>,
    /// Precursor
    #[serde(flatten)]
    precursor: Cow<'a, Precursor>,
    /// Experimental mass of the precursor
    experimental_mass: f64,
    /// Xcorr
    xcorr: f64,
    /// Ions in the theoretical spectrum
    ions_total: u64,
    /// Ions matched between theoretical and observed spectrum
    ions_matched: u64,
    /// Theoretical mass of the peptide
    theoretical_mass: f64,
    /// Second theoretical mass of the peptide, occused if the molecule is ambiguous
    second_theoretical_mass: Option<f64>,
    /// Loop score
    loop_score: Option<f64>,
}

impl<'a> PeptideSpectrumMatch<'a> {
    /// Returns the scan ID
    pub fn scan_id(&self) -> &str {
        &self.scan_id
    }

    /// Returns the peptide in ProForma format
    pub fn peptide(&self) -> &str {
        &self.peptide
    }

    /// Returns the Xcorr score
    pub fn xcorr(&self) -> f64 {
        self.xcorr
    }

    /// Returns the total number of ions in the theoretical spectrum
    pub fn ions_total(&self) -> u64 {
        self.ions_total
    }

    /// Returns the number of matched ions between theoretical and observed spectrum
    pub fn ions_matched(&self) -> u64 {
        self.ions_matched
    }

    /// Returns the minimal theoretical mass of the peptide
    pub fn min_theoretical_mass(&self) -> f64 {
        self.theoretical_mass
    }

    /// Returns the maximal theoretical mass of the peptide
    pub fn max_theoretical_mass(&self) -> Option<f64> {
        self.second_theoretical_mass
    }

    /// Returns the loop score
    pub fn loop_score(&self) -> Option<f64> {
        self.loop_score
    }
}

/// Collection of peptide-spectrum matches (PSMs) for a single spectrum/precursor.
/// `scan_id`, `precursor` and `experimental_mass` are identical for every PSM in the
/// collection (one collection == one spectrum), so they're stored once instead of once
/// per row. The per-PSM attributes live column-wise in [`PsmColumns`], which is shared
/// with the results API and the frontend.
///
#[derive(Debug, Deserialize, Serialize)]
pub struct PeptideSpectrumMatchCollection {
    scan_id: String,
    precursor: Precursor,
    experimental_mass: f64,
    columns: PsmColumns,
}

impl PartialEq for PeptideSpectrumMatchCollection {
    fn eq(&self, other: &Self) -> bool {
        self.scan_id == other.scan_id
            && self.precursor == other.precursor
            && self.experimental_mass == other.experimental_mass
            && self.columns == other.columns
    }
}

impl PeptideSpectrumMatchCollection {
    /// Creates a new, empty collection for the given scan/precursor with preallocated capacity.
    ///
    /// # Arguments
    /// * `scan_id` - Scan ID shared by every PSM in this collection
    /// * `precursor` - Precursor shared by every PSM in this collection
    /// * `peptides` - Peptides to preallocate space for
    ///
    pub fn with_capacity(scan_id: String, precursor: Precursor, peptides: PeptideArena) -> Self {
        let ion = precursor.ion().expect(
            "exactly one selected ion with a charge, guaranteed since search-space-generation",
        );
        let charge = ion.charge().expect(
            "exactly one selected ion with a charge, guaranteed since search-space-generation",
        ) as u8;
        let experimental_mass = mass_to_charge_to_dalton(ion.mz(), charge);
        Self {
            scan_id,
            precursor,
            experimental_mass,
            columns: PsmColumns::with_capacity(peptides),
        }
    }

    /// See [`PsmColumns::peptides_and_columns_mut`].
    ///
    #[allow(clippy::type_complexity)]
    pub(crate) fn peptides_and_columns_mut(
        &mut self,
    ) -> (
        impl Iterator<Item = &str>,
        &mut [f64],
        &mut [u64],
        &mut [u64],
        &mut [f64],
        &mut [f64],
        &mut [f64],
        &mut [u64],
    ) {
        self.columns.peptides_and_columns_mut()
    }

    /// See [`PsmColumns::retain_scored`]. Callers that only conditionally write a row's
    /// columns (as `run_xcorr_search` does) must call this before returning/publishing the
    /// collection, or every unwritten candidate ends up in the result as a bogus
    /// all-NaN/all-zero row.
    ///
    pub fn retain_scored(&mut self) {
        self.columns.retain_scored();
    }

    /// See [`PsmColumns::retain_with_matched_ions`]. Must be called before
    /// [`Self::set_loop_score_col`].
    ///
    pub fn retain_with_matched_ions(&mut self) {
        self.columns.retain_with_matched_ions();
    }

    /// See [`PsmColumns::truncate_to_top_by_xcorr`]. Bounds how many candidates ever reach
    /// LoOP scoring for a single spectrum (defense-in-depth against a pathologically large
    /// search space).
    ///
    pub fn truncate_to_top_by_xcorr(&mut self, max_len: usize) {
        self.columns.truncate_to_top_by_xcorr(max_len);
    }

    pub fn len(&self) -> usize {
        self.columns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    pub fn scan_id(&self) -> &str {
        &self.scan_id
    }

    pub fn precursor(&self) -> &Precursor {
        &self.precursor
    }

    pub fn experimental_mass(&self) -> f64 {
        self.experimental_mass
    }

    /// The column-wise PSM data.
    pub fn columns(&self) -> &PsmColumns {
        &self.columns
    }

    /// Consumes the collection and returns the column-wise PSM data.
    pub fn into_columns(self) -> PsmColumns {
        self.columns
    }

    /// Returns the peptide of the `idx`-th PSM in the collection.
    ///
    /// O(idx); prefer [`Self::peptides`] over calling this in a loop.
    ///
    pub fn peptide(&self, idx: usize) -> &str {
        self.columns.peptide(idx)
    }

    /// Returns an iterator over the peptides of every PSM in the collection, in
    /// order. O(n) total, unlike calling [`Self::peptide`] in a loop.
    ///
    pub fn peptides(&self) -> impl Iterator<Item = &str> {
        self.columns.peptides()
    }

    pub fn xcorr_col(&self) -> &[f64] {
        self.columns.xcorr_col()
    }

    pub fn ions_total_col(&self) -> &[u64] {
        self.columns.ions_total_col()
    }

    pub fn ions_matched_col(&self) -> &[u64] {
        self.columns.ions_matched_col()
    }

    pub fn theoretical_mass_col(&self) -> &[f64] {
        self.columns.theoretical_mass_col()
    }

    /// Returns the raw second-theoretical-mass column, using `f64::NAN` as the
    /// "no second mass" sentinel (see [`Self::second_theoretical_mass`] for the
    /// `Option<f64>` view of a single row).
    pub fn second_theoretical_mass_col(&self) -> &[f64] {
        self.columns.second_theoretical_mass_col()
    }

    /// Returns the second theoretical mass of the `idx`-th PSM, or `None` if the
    /// peptide's mass is unambiguous.
    pub fn second_theoretical_mass(&self, idx: usize) -> Option<f64> {
        self.columns.second_theoretical_mass(idx)
    }

    pub fn msamanda_col(&self) -> &[f64] {
        self.columns.msamanda_col()
    }

    pub fn msamanda_ions_matched_col(&self) -> &[u64] {
        self.columns.msamanda_ions_matched_col()
    }

    pub fn loop_score_col(&self) -> Option<&[f64]> {
        self.columns.loop_score_col()
    }

    pub fn set_loop_score_col(&mut self, loop_score_col: Vec<f64>) {
        self.columns.set_loop_score_col(loop_score_col);
    }

    pub fn size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.scan_id.capacity()
            + std::mem::size_of::<Precursor>()
            + self.columns.size()
    }

    pub async fn write_parquet<W: Write + Send>(&self, writer: W) -> Result<(), Error> {
        let metadata = PsmCollectionMetadata {
            scan_id: self.scan_id.clone(),
            precursor: self.precursor.clone(),
            experimental_mass: self.experimental_mass,
            score_stats: Some(ScoreStats::from_columns(&self.columns)),
        };

        let schema = Arc::new(parse_message_type(PSM_PARQUET_SCHEMA)?);
        let properties = Arc::new(
            WriterProperties::builder()
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    PSM_METADATA_KEY.to_string(),
                    serde_json::to_string(&metadata)?,
                )]))
                .set_compression(Compression::ZSTD(ZstdLevel::default()))
                .build(),
        );

        let mut file_writer = SerializedFileWriter::new(writer, schema, properties)?;
        let mut row_group_writer = file_writer.next_row_group()?;

        let mut column_writer = row_group_writer
            .next_column()?
            .expect("psm_collection schema should have a `peptide` column");
        let peptide_values: Vec<ByteArray> = self.peptides().map(ByteArray::from).collect();
        column_writer
            .typed::<ByteArrayType>()
            .write_batch(&peptide_values, None, None)?;
        column_writer.close()?;

        let mut column_writer = row_group_writer
            .next_column()?
            .expect("psm_collection schema should have an `xcorr` column");
        column_writer
            .typed::<DoubleType>()
            .write_batch(self.columns.xcorr_col(), None, None)?;
        column_writer.close()?;

        let mut column_writer = row_group_writer
            .next_column()?
            .expect("psm_collection schema should have an `ions_total` column");
        let ions_total_values: Vec<i64> = self
            .columns
            .ions_total_col()
            .iter()
            .map(|value| *value as i64)
            .collect();
        column_writer
            .typed::<Int64Type>()
            .write_batch(&ions_total_values, None, None)?;
        column_writer.close()?;

        let mut column_writer = row_group_writer
            .next_column()?
            .expect("psm_collection schema should have an `ions_matched` column");
        let ions_matched_values: Vec<i64> = self
            .columns
            .ions_matched_col()
            .iter()
            .map(|value| *value as i64)
            .collect();
        column_writer
            .typed::<Int64Type>()
            .write_batch(&ions_matched_values, None, None)?;
        column_writer.close()?;

        let mut column_writer = row_group_writer
            .next_column()?
            .expect("psm_collection schema should have a `theoretical_mass` column");
        column_writer.typed::<DoubleType>().write_batch(
            self.columns.theoretical_mass_col(),
            None,
            None,
        )?;
        column_writer.close()?;

        let mut column_writer = row_group_writer
            .next_column()?
            .expect("psm_collection schema should have a `second_theoretical_mass` column");
        let mut second_mass_values = Vec::new();
        let mut second_mass_def_levels = Vec::with_capacity(self.len());
        for &value in self.columns.second_theoretical_mass_col() {
            if value.is_nan() {
                second_mass_def_levels.push(0i16);
            } else {
                second_mass_values.push(value);
                second_mass_def_levels.push(1i16);
            }
        }
        column_writer.typed::<DoubleType>().write_batch(
            &second_mass_values,
            Some(&second_mass_def_levels),
            None,
        )?;
        column_writer.close()?;

        let mut column_writer = row_group_writer
            .next_column()?
            .expect("psm_collection schema should have a `loop_score` column");
        match self.columns.loop_score_col() {
            Some(loop_score_col) => {
                let def_levels = vec![1i16; loop_score_col.len()];
                column_writer.typed::<DoubleType>().write_batch(
                    loop_score_col,
                    Some(&def_levels),
                    None,
                )?;
            }
            None => {
                let def_levels = vec![0i16; self.len()];
                column_writer
                    .typed::<DoubleType>()
                    .write_batch(&[], Some(&def_levels), None)?;
            }
        }
        column_writer.close()?;

        let mut column_writer = row_group_writer
            .next_column()?
            .expect("psm_collection schema should have a `msamanda` column");
        column_writer
            .typed::<DoubleType>()
            .write_batch(self.columns.msamanda_col(), None, None)?;
        column_writer.close()?;

        let mut column_writer = row_group_writer
            .next_column()?
            .expect("psm_collection schema should have a `msamanda_ions_matched` column");
        let msamanda_ions_matched_values: Vec<i64> = self
            .columns
            .msamanda_ions_matched_col()
            .iter()
            .map(|value| *value as i64)
            .collect();
        column_writer.typed::<Int64Type>().write_batch(
            &msamanda_ions_matched_values,
            None,
            None,
        )?;
        column_writer.close()?;

        row_group_writer.close()?;
        file_writer.close()?;

        Ok(())
    }

    pub async fn read_parquet<R: ChunkReader + 'static>(reader: R) -> Result<Self, Error> {
        let file_reader = SerializedFileReader::new(reader)?;

        let metadata = read_psm_metadata(&file_reader)?;

        let row_group_reader = file_reader.get_row_group(0)?;
        let num_rows = row_group_reader.metadata().num_rows() as usize;
        let row_group_reader = row_group_reader.as_ref();

        let mut peptide_values = Vec::with_capacity(num_rows);
        Self::typed_column_reader::<ByteArrayType>(row_group_reader, 0, "peptide")?.read_records(
            num_rows,
            None,
            None,
            &mut peptide_values,
        )?;
        let mut peptides = PeptideArena::with_capacity(num_rows);
        for value in peptide_values {
            peptides.try_push(value.as_utf8()?)?;
        }

        let mut xcorr_col = Vec::with_capacity(num_rows);
        Self::typed_column_reader::<DoubleType>(row_group_reader, 1, "xcorr")?.read_records(
            num_rows,
            None,
            None,
            &mut xcorr_col,
        )?;

        let mut ions_total_raw = Vec::with_capacity(num_rows);
        Self::typed_column_reader::<Int64Type>(row_group_reader, 2, "ions_total")?.read_records(
            num_rows,
            None,
            None,
            &mut ions_total_raw,
        )?;
        let ions_total_col: Vec<u64> = ions_total_raw
            .into_iter()
            .map(|value| value as u64)
            .collect();

        let mut ions_matched_raw = Vec::with_capacity(num_rows);
        Self::typed_column_reader::<Int64Type>(row_group_reader, 3, "ions_matched")?.read_records(
            num_rows,
            None,
            None,
            &mut ions_matched_raw,
        )?;
        let ions_matched_col: Vec<u64> = ions_matched_raw
            .into_iter()
            .map(|value| value as u64)
            .collect();

        let mut theoretical_mass_col = Vec::with_capacity(num_rows);
        Self::typed_column_reader::<DoubleType>(row_group_reader, 4, "theoretical_mass")?
            .read_records(num_rows, None, None, &mut theoretical_mass_col)?;

        let mut second_mass_values = Vec::new();
        let mut second_mass_def_levels = Vec::with_capacity(num_rows);
        Self::typed_column_reader::<DoubleType>(row_group_reader, 5, "second_theoretical_mass")?
            .read_records(
                num_rows,
                Some(&mut second_mass_def_levels),
                None,
                &mut second_mass_values,
            )?;
        let mut second_mass_values = second_mass_values.into_iter();
        let second_theoretical_mass_col: Vec<f64> = second_mass_def_levels
            .into_iter()
            .map(|def_level| {
                if def_level == 1 {
                    second_mass_values
                        .next()
                        .expect("second_theoretical_mass column value/level count mismatch")
                } else {
                    f64::NAN
                }
            })
            .collect();

        let mut loop_score_values = Vec::new();
        let mut loop_score_def_levels = Vec::with_capacity(num_rows);
        Self::typed_column_reader::<DoubleType>(row_group_reader, 6, "loop_score")?.read_records(
            num_rows,
            Some(&mut loop_score_def_levels),
            None,
            &mut loop_score_values,
        )?;
        let loop_score_col = if loop_score_def_levels
            .iter()
            .all(|&def_level| def_level == 0)
        {
            None
        } else {
            let mut loop_score_values = loop_score_values.into_iter();
            Some(
                loop_score_def_levels
                    .into_iter()
                    .map(|_| {
                        loop_score_values
                            .next()
                            .expect("loop_score column value/level count mismatch")
                    })
                    .collect(),
            )
        };

        let mut msamanda_col = Vec::with_capacity(num_rows);
        Self::typed_column_reader::<DoubleType>(row_group_reader, 7, "msamanda")?.read_records(
            num_rows,
            None,
            None,
            &mut msamanda_col,
        )?;

        let mut msamanda_ions_matched_raw = Vec::with_capacity(num_rows);
        Self::typed_column_reader::<Int64Type>(row_group_reader, 8, "msamanda_ions_matched")?
            .read_records(num_rows, None, None, &mut msamanda_ions_matched_raw)?;
        let msamanda_ions_matched_col: Vec<u64> = msamanda_ions_matched_raw
            .into_iter()
            .map(|value| value as u64)
            .collect();

        Ok(Self {
            scan_id: metadata.scan_id,
            precursor: metadata.precursor,
            experimental_mass: metadata.experimental_mass,
            columns: PsmColumns::from_parts(
                peptides,
                xcorr_col,
                ions_total_col,
                ions_matched_col,
                theoretical_mass_col,
                second_theoretical_mass_col,
                loop_score_col,
                msamanda_col,
                msamanda_ions_matched_col,
            ),
        })
    }

    /// Reads only the parquet footer and returns the stored [`ScoreStats`], or `None` for files
    /// written before the stats were introduced. No column data is read.
    pub fn read_score_stats<R: ChunkReader + 'static>(
        reader: R,
    ) -> Result<Option<ScoreStats>, Error> {
        let file_reader = SerializedFileReader::new(reader)?;
        Ok(read_psm_metadata(&file_reader)?.score_stats)
    }

    /// Returns the column reader for the `index`-th leaf column of the row group as `T`, or
    /// [`Error::InvalidColumn`] if the column is missing or has an unexpected physical type.
    ///
    fn typed_column_reader<T: DataType>(
        row_group_reader: &dyn RowGroupReader,
        index: usize,
        column_name: &'static str,
    ) -> Result<ColumnReaderImpl<T>, Error> {
        T::get_column_reader(row_group_reader.get_column_reader(index)?)
            .ok_or(Error::InvalidColumn(column_name))
    }
}

#[cfg(test)]
mod tests {
    use std::{env::temp_dir, fs::File};

    use mzdata::spectrum::SelectedIon;
    use mzscoring::xcorr::scoring_result::ScoringResult;

    use super::*;

    /// Builds a `Precursor` with a single selected ion, mirroring what
    /// search-space-generation hands downstream (mzdata's `Precursor` has no `::new(mz,
    /// charge)` convenience of its own).
    fn test_precursor(mz: f64, charge: i32) -> Precursor {
        Precursor {
            ions: vec![SelectedIon {
                mz,
                charge: Some(charge),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn scoring_result(
        score: f64,
        ions_total: usize,
        ions_matched: usize,
        min_theoretical_mass: f64,
        max_theoretical_mass: f64,
    ) -> ScoringResult {
        ScoringResult {
            score,
            ions_total,
            ions_matched,
            min_theoretical_mass,
            max_theoretical_mass,
        }
    }

    /// Test helper mirroring the direct-column-write pattern `run_xcorr_search` uses via
    /// [`PeptideSpectrumMatchCollection::peptides_and_columns_mut`].
    fn set_scoring_result_at_index(
        psms: &mut PeptideSpectrumMatchCollection,
        idx: usize,
        scoring_result: ScoringResult,
        msamanda_score: f64,
    ) {
        let (
            _,
            xcorr_col,
            ions_total_col,
            ions_matched_col,
            theoretical_mass_col,
            second_theoretical_mass_col,
            msamanda_col,
            msamanda_ions_matched_col,
        ) = psms.peptides_and_columns_mut();
        xcorr_col[idx] = scoring_result.score;
        ions_total_col[idx] = scoring_result.ions_total as u64;
        ions_matched_col[idx] = scoring_result.ions_matched as u64;
        theoretical_mass_col[idx] = scoring_result.min_theoretical_mass;
        msamanda_col[idx] = msamanda_score;
        msamanda_ions_matched_col[idx] = (scoring_result.ions_matched as u64).saturating_sub(1);
        second_theoretical_mass_col[idx] =
            if scoring_result.min_theoretical_mass == scoring_result.max_theoretical_mass {
                f64::NAN
            } else {
                scoring_result.max_theoretical_mass
            };
    }

    #[test]
    fn test_retain_scored() {
        let mut peptide_arena = PeptideArena::new();
        peptide_arena.push("PASSES_1");
        peptide_arena.push("BELOW_THRESHOLD"); // never written -> stays NaN placeholder
        peptide_arena.push("PASSES_2");
        peptide_arena.push("ERRORED"); // never written -> stays NaN placeholder

        let mut psms = PeptideSpectrumMatchCollection::with_capacity(
            "scan_1".to_string(),
            test_precursor(500.25, 2),
            peptide_arena,
        );
        // Mirrors `run_xcorr_search`: only indices that passed the score threshold get
        // written; below-threshold and erroring candidates (indices 1 and 3) are left
        // untouched at their `with_capacity` NaN/0 sentinel.
        set_scoring_result_at_index(
            &mut psms,
            0,
            scoring_result(1.23, 10, 7, 999.5, 999.9),
            12.3,
        );
        set_scoring_result_at_index(&mut psms, 2, scoring_result(2.5, 8, 4, 800.0, 800.0), 25.0);

        psms.retain_scored();

        assert_eq!(psms.len(), 2);
        assert_eq!(
            psms.peptides().collect::<Vec<_>>(),
            vec!["PASSES_1", "PASSES_2"]
        );
        assert_eq!(psms.xcorr_col(), &[1.23, 2.5]);
        assert_eq!(psms.ions_total_col(), &[10, 8]);
        assert_eq!(psms.ions_matched_col(), &[7, 4]);
        assert_eq!(psms.theoretical_mass_col(), &[999.5, 800.0]);
        assert_eq!(psms.msamanda_col(), &[12.3, 25.0]);
        assert_eq!(psms.msamanda_ions_matched_col(), &[6, 3]);
        // Row 0 was ambiguous-mass, row 1 (originally index 2) was unambiguous —
        // confirms `second_theoretical_mass_col` stayed aligned after filtering.
        assert_eq!(psms.second_theoretical_mass(0), Some(999.9));
        assert_eq!(psms.second_theoretical_mass(1), None);
    }

    #[test]
    fn test_retain_scored_all_below_threshold() {
        let mut peptide_arena = PeptideArena::new();
        peptide_arena.push("BELOW_THRESHOLD_1");
        peptide_arena.push("BELOW_THRESHOLD_2");

        let mut psms = PeptideSpectrumMatchCollection::with_capacity(
            "scan_2".to_string(),
            test_precursor(500.25, 2),
            peptide_arena,
        );
        // Nothing written -> every row stays a NaN placeholder.

        psms.retain_scored();

        assert_eq!(psms.len(), 0);
        assert!(psms.is_empty());
    }

    fn psms_with_xcorr(xcorr_values: &[f64]) -> PeptideSpectrumMatchCollection {
        let mut peptide_arena = PeptideArena::new();
        for (idx, _) in xcorr_values.iter().enumerate() {
            peptide_arena.push(format!("PEPTIDE{idx}"));
        }

        let mut psms = PeptideSpectrumMatchCollection::with_capacity(
            "scan_1".to_string(),
            test_precursor(500.25, 2),
            peptide_arena,
        );
        for (idx, &xcorr) in xcorr_values.iter().enumerate() {
            set_scoring_result_at_index(
                &mut psms,
                idx,
                scoring_result(xcorr, 10, 5, 999.5, 999.5),
                xcorr * 10.0,
            );
        }
        psms
    }

    #[test]
    fn test_truncate_to_top_by_xcorr_noop_under_cap() {
        let mut psms = psms_with_xcorr(&[3.0, 1.0, 2.0]);
        psms.truncate_to_top_by_xcorr(10);
        assert_eq!(psms.len(), 3);
        assert_eq!(psms.xcorr_col(), &[3.0, 1.0, 2.0]);
    }

    #[test]
    fn test_truncate_to_top_by_xcorr_keeps_highest() {
        let mut psms = psms_with_xcorr(&[3.0, 1.0, 4.0, 1.5, 5.0]);
        psms.truncate_to_top_by_xcorr(2);

        assert_eq!(psms.len(), 2);
        assert_eq!(psms.xcorr_col(), &[4.0, 5.0]);
        assert_eq!(
            psms.peptides().collect::<Vec<_>>(),
            vec!["PEPTIDE2", "PEPTIDE4"]
        );
        // Every column stayed aligned with the kept rows, not just xcorr.
        assert_eq!(psms.ions_total_col(), &[10, 10]);
        assert_eq!(psms.ions_matched_col(), &[5, 5]);
    }

    #[test]
    fn test_truncate_to_top_by_xcorr_ties_at_threshold_are_all_kept() {
        let mut psms = psms_with_xcorr(&[1.0, 2.0, 2.0, 2.0]);
        psms.truncate_to_top_by_xcorr(2);

        // All three rows tied at the cut-off value (2.0) are kept, so the result can
        // exceed max_len; the below-threshold row (1.0) must not be.
        assert_eq!(psms.len(), 3);
        assert!(psms.xcorr_col().iter().all(|&x| x == 2.0));
    }

    #[test]
    fn test_truncate_to_top_by_xcorr_zero_keeps_nothing() {
        let mut psms = psms_with_xcorr(&[1.0, 2.0, 3.0]);
        psms.truncate_to_top_by_xcorr(0);

        assert_eq!(psms.len(), 0);
        assert!(psms.is_empty());
    }

    #[tokio::test]
    async fn test_psm_collection_parquet_roundtrip() {
        let mut peptide_arena = PeptideArena::new();
        peptide_arena.push("PEPTIDE");
        peptide_arena.push("PEPTIDEK");

        let mut psms = PeptideSpectrumMatchCollection::with_capacity(
            "scan_1".to_string(),
            test_precursor(500.25, 2),
            peptide_arena,
        );
        // Ambiguous mass -> `second_theoretical_mass_col` entry is `Some(_)`
        set_scoring_result_at_index(
            &mut psms,
            0,
            scoring_result(1.23, 10, 7, 999.5, 999.9),
            12.3,
        );
        // Unambiguous mass -> `second_theoretical_mass_col` entry is `None`
        set_scoring_result_at_index(
            &mut psms,
            1,
            scoring_result(0.98, 12, 9, 1000.1, 1000.1),
            9.8,
        );
        psms.set_loop_score_col(vec![0.1, 0.2]);

        let path = temp_dir()
            .join("maccoys.tests.peptide_spectrum_match.psm_collection_roundtrip.parquet");
        psms.write_parquet(File::create(&path).unwrap())
            .await
            .unwrap();
        let read_back = PeptideSpectrumMatchCollection::read_parquet(File::open(&path).unwrap())
            .await
            .unwrap();
        std::fs::remove_file(&path).ok();

        assert_eq!(psms, read_back);
    }

    #[tokio::test]
    async fn test_psm_collection_parquet_roundtrip_without_loop_score() {
        let mut peptide_arena = PeptideArena::new();
        peptide_arena.push("SEQVENCE");
        peptide_arena.push("PEPTIDEK");
        let mut psms = PeptideSpectrumMatchCollection::with_capacity(
            "scan_2".to_string(),
            test_precursor(600.5, 3),
            peptide_arena,
        );
        set_scoring_result_at_index(&mut psms, 0, scoring_result(2.5, 8, 4, 800.0, 800.0), 25.0);

        let path = temp_dir().join(
            "maccoys.tests.peptide_spectrum_match.psm_collection_roundtrip_without_loop_score.parquet",
        );
        psms.write_parquet(File::create(&path).unwrap())
            .await
            .unwrap();
        let read_back = PeptideSpectrumMatchCollection::read_parquet(File::open(&path).unwrap())
            .await
            .unwrap();
        std::fs::remove_file(&path).ok();

        assert_eq!(read_back.loop_score_col(), None);
        assert_eq!(psms, read_back);
    }

    #[tokio::test]
    async fn test_read_score_stats() {
        let mut psms = psms_with_xcorr(&[3.0, 1.0, 2.0]);
        let path = temp_dir().join("maccoys.tests.peptide_spectrum_match.score_stats.parquet");

        // Without loop score: range is `None`.
        psms.write_parquet(File::create(&path).unwrap())
            .await
            .unwrap();
        let stats = PeptideSpectrumMatchCollection::read_score_stats(File::open(&path).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(stats.psm_count, 3);
        assert_eq!(stats.xcorr, Some(MinMax { min: 1.0, max: 3.0 }));
        assert_eq!(
            stats.msamanda,
            Some(MinMax {
                min: 10.0,
                max: 30.0
            })
        );
        assert_eq!(stats.loop_score, None);

        // With loop score.
        psms.set_loop_score_col(vec![0.5, 0.1, 0.9]);
        psms.write_parquet(File::create(&path).unwrap())
            .await
            .unwrap();
        let stats = PeptideSpectrumMatchCollection::read_score_stats(File::open(&path).unwrap())
            .unwrap()
            .unwrap();
        std::fs::remove_file(&path).ok();
        assert_eq!(stats.loop_score, Some(MinMax { min: 0.1, max: 0.9 }));
    }

    #[test]
    fn test_metadata_without_score_stats_deserializes() {
        let metadata = PsmCollectionMetadata {
            scan_id: "scan".to_string(),
            precursor: test_precursor(500.25, 2),
            experimental_mass: 1.0,
            score_stats: None,
        };
        let mut json: serde_json::Value = serde_json::to_value(&metadata).unwrap();
        json.as_object_mut().unwrap().remove("score_stats");
        let legacy: PsmCollectionMetadata = serde_json::from_value(json).unwrap();
        assert!(legacy.score_stats.is_none());
    }

    /// TEMPORARY: rebuilds a PSM parquet written before the `msamanda_ions_matched` column existed.
    /// Re-scores the stored peptides against the original spectrum (MS Amanda ions matched), applies
    /// the absolute mass error and recomputes the LoOP score. Writes `<name>.fixed.parquet`.
    /// Run with `cargo test -p maccoys tmp_fix_old_parquet -- --ignored --nocapture`.
    #[tokio::test]
    #[ignore]
    async fn tmp_fix_old_parquet() {
        use mzdata::{
            io::{MZFileReader, SpectrumSource},
            spectrum::SpectrumLike,
            MZReader,
        };
        use mzscoring::{
            msamanda::score::FinalizedConfiguration as FinalizedMsAmandaConfiguration,
            xcorr::configuration::FinalizedConfiguration as FinalizedXcorrConfiguration,
        };
        use parquet::file::reader::FileReader;

        use crate::{
            pipeline::{
                configuration::SearchParameters,
                tasks::identification_task::{run_identification, run_loop_score},
            },
            search_space::search_space_generator::{InMemorySearchSpace, IsSearchSpace},
        };

        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let old_path = root.join("495.893396431067_3.parquet");
        let fixed_path = root.join("495.893396431067_3.fixed.parquet");
        let mzml_path = root.join("LFQ_Orbitrap_DDA_Condition_A_Sample_Alpha_01.mzML");
        let scan_id = "controllerType=0 controllerNumber=1 scan=8825";
        let search_params: SearchParameters =
            toml::from_str(&std::fs::read_to_string(root.join("search_params.toml")).unwrap())
                .unwrap();

        // Read the old file: footer metadata + peptide, xcorr and msamanda columns (indices of the old schema)
        let file_reader = SerializedFileReader::new(File::open(&old_path).unwrap()).unwrap();
        let metadata = read_psm_metadata(&file_reader).unwrap();
        assert_eq!(metadata.scan_id, scan_id);
        let row_group = file_reader.get_row_group(0).unwrap();
        let num_rows = row_group.metadata().num_rows() as usize;
        let mut peptide_values = Vec::with_capacity(num_rows);
        PeptideSpectrumMatchCollection::typed_column_reader::<ByteArrayType>(
            row_group.as_ref(),
            0,
            "peptide",
        )
        .unwrap()
        .read_records(num_rows, None, None, &mut peptide_values)
        .unwrap();
        let mut old_xcorr = Vec::with_capacity(num_rows);
        PeptideSpectrumMatchCollection::typed_column_reader::<DoubleType>(
            row_group.as_ref(),
            1,
            "xcorr",
        )
        .unwrap()
        .read_records(num_rows, None, None, &mut old_xcorr)
        .unwrap();
        let mut old_msamanda = Vec::with_capacity(num_rows);
        PeptideSpectrumMatchCollection::typed_column_reader::<DoubleType>(
            row_group.as_ref(),
            7,
            "msamanda",
        )
        .unwrap()
        .read_records(num_rows, None, None, &mut old_msamanda)
        .unwrap();

        let mut search_space = InMemorySearchSpace::new();
        for value in &peptide_values {
            search_space
                .add_target(value.as_utf8().unwrap().to_string())
                .await
                .unwrap();
        }

        // Spectrum with the precursor (incl. charge) stored in the old file
        let mut reader = MZReader::open_path(&mzml_path).unwrap();
        let mut spectrum = reader.get_spectrum_by_id(scan_id).unwrap();
        while spectrum.precursor_count() > 0 {
            spectrum.remove_precursor(0);
        }
        spectrum.add_precursor(metadata.precursor.clone());

        let thread_pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let mut psms = crate::pipeline::tasks::identification_task::run_identification(
            &FinalizedXcorrConfiguration::from(search_params.xcorr.clone()),
            &FinalizedMsAmandaConfiguration::from(search_params.msamanda.clone()),
            scan_id,
            &spectrum,
            &metadata.precursor,
            search_space,
            None,
            &thread_pool,
        )
        .unwrap();
        let _ = run_identification; // imported for clarity only

        // Sanity check: the re-score must reproduce the stored scores
        assert_eq!(psms.len(), num_rows);
        let max_xcorr_diff = psms
            .xcorr_col()
            .iter()
            .zip(&old_xcorr)
            .map(|(a, b)| (a - b).abs())
            .fold(0.0, f64::max);
        let max_msamanda_diff = psms
            .msamanda_col()
            .iter()
            .zip(&old_msamanda)
            .map(|(a, b)| (a - b).abs())
            .fold(0.0, f64::max);
        println!("max |xcorr diff| = {max_xcorr_diff}, max |msamanda diff| = {max_msamanda_diff}");

        run_loop_score(
            &mut psms,
            crate::pipeline::configuration::DEFAULT_SCORING_NEIGHBORS,
            0.5,
            &thread_pool,
            None,
        )
        .unwrap();

        psms.write_parquet(File::create(&fixed_path).unwrap())
            .await
            .unwrap();
        println!("wrote {}", fixed_path.display());

        for (suffix, drop_only_if_both_zero) in
            [("zero-filtered", true), ("single-zero-filtered", false)]
        {
            // Filtered variants, then recompute LoOP on the remaining PSMs only:
            // * zero-filtered: drop PSMs where xcorr AND MS Amanda matched no ion
            // * single-zero-filtered: drop PSMs where xcorr OR MS Amanda matched no ion
            let zero_filtered_path = root.join(format!("495.893396431067_3.{suffix}.parquet"));
            let keep: Vec<usize> = (0..psms.len())
                .filter(|&i| {
                    let xcorr_matched = psms.ions_matched_col()[i] != 0;
                    let msamanda_matched = psms.msamanda_ions_matched_col()[i] != 0;
                    if drop_only_if_both_zero {
                        xcorr_matched || msamanda_matched
                    } else {
                        xcorr_matched && msamanda_matched
                    }
                })
                .collect();
            let mut kept_peptides = PeptideArena::new();
            let all_peptides: Vec<&str> = psms.peptides().collect();
            for &i in &keep {
                kept_peptides.push(all_peptides[i]);
            }
            let mut filtered = PeptideSpectrumMatchCollection::with_capacity(
                scan_id.to_string(),
                metadata.precursor.clone(),
                kept_peptides,
            );
            {
                let xcorr = psms.xcorr_col().to_vec();
                let total = psms.ions_total_col().to_vec();
                let matched = psms.ions_matched_col().to_vec();
                let mass = psms.theoretical_mass_col().to_vec();
                let second_mass: Vec<f64> = psms.columns.second_theoretical_mass_col().to_vec();
                let msamanda = psms.msamanda_col().to_vec();
                let msamanda_matched = psms.msamanda_ions_matched_col().to_vec();
                let (
                    _,
                    f_xcorr,
                    f_total,
                    f_matched,
                    f_mass,
                    f_second_mass,
                    f_msamanda,
                    f_msamanda_matched,
                ) = filtered.peptides_and_columns_mut();
                for (j, &i) in keep.iter().enumerate() {
                    f_xcorr[j] = xcorr[i];
                    f_total[j] = total[i];
                    f_matched[j] = matched[i];
                    f_mass[j] = mass[i];
                    f_second_mass[j] = second_mass[i];
                    f_msamanda[j] = msamanda[i];
                    f_msamanda_matched[j] = msamanda_matched[i];
                }
            }
            println!("{suffix}: {} -> {} PSMs", psms.len(), filtered.len());
            run_loop_score(
                &mut filtered,
                crate::pipeline::configuration::DEFAULT_SCORING_NEIGHBORS,
                0.5,
                &thread_pool,
                None,
            )
            .unwrap();
            filtered
                .write_parquet(File::create(&zero_filtered_path).unwrap())
                .await
                .unwrap();
            println!("wrote {}", zero_filtered_path.display());
            for (idx, peptide) in filtered.peptides().enumerate() {
                if peptide.contains("YHTVNGHNCEVR") || peptide.contains("YCASVGINVGIDA") {
                    println!(
                        "[{suffix}] {peptide}: xcorr {:.4} loop {:.4}",
                        filtered.xcorr_col()[idx],
                        filtered.loop_score_col().unwrap()[idx],
                    );
                }
            }

            for (idx, peptide) in psms.peptides().enumerate() {
                if peptide.contains("YHTVNGHNCEVR") || peptide.contains("YCASVGINVGIDA") {
                    println!(
                        "{peptide}: xcorr {:.4} msamanda {:.4} ions {}/{} msamanda ions {} mass_err {:.6} loop {:.4}",
                        psms.xcorr_col()[idx],
                        psms.msamanda_col()[idx],
                        psms.ions_matched_col()[idx],
                        psms.ions_total_col()[idx],
                        psms.msamanda_ions_matched_col()[idx],
                        psms.theoretical_mass_col()[idx] - psms.experimental_mass(),
                        psms.loop_score_col().unwrap()[idx],
                    );
                }
            }
        }
    }
}
