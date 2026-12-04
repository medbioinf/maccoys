use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

use crate::{peptide_arena::PeptideArena, results_api::PsmRow};

/// Column-oriented storage of the per-PSM attributes of one spectrum/precursor. Each
/// attribute that varies between peptide candidates is stored in its own column (Vec);
/// peptides live in a [`PeptideArena`] rather than as `Vec<String>`, so at up to ~1M rows
/// this avoids one heap allocation per peptide.
///
/// `second_theoretical_mass_col` uses `f64::NAN` as a sentinel for "no second mass"
/// instead of `Option<f64>`, which has no niche for `f64` and so costs 16 bytes/row
/// instead of 8.
///
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct PsmColumns {
    peptides: PeptideArena,
    xcorr_col: Vec<f64>,
    ions_total_col: Vec<u64>,
    ions_matched_col: Vec<u64>,
    theoretical_mass_col: Vec<f64>,
    second_theoretical_mass_col: Vec<f64>,
    loop_score_col: Option<Vec<f64>>,
    msamanda_col: Vec<f64>,
    msamanda_ions_matched_col: Vec<u64>,
}

impl PartialEq for PsmColumns {
    fn eq(&self, other: &Self) -> bool {
        // `xcorr_col`/`theoretical_mass_col`/`second_theoretical_mass_col` are seeded
        // with the `f64::NAN` sentinel (`with_capacity`) for "no result yet"/"no second
        // mass", and a computed `loop_score` could in principle also be `NaN`; `NaN !=
        // NaN` under `==`, so compare bit patterns instead everywhere an `f64` column
        // is involved.
        fn f64_cols_eq(a: &[f64], b: &[f64]) -> bool {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.to_bits() == b.to_bits())
        }

        self.peptides == other.peptides
            && f64_cols_eq(&self.xcorr_col, &other.xcorr_col)
            && self.ions_total_col == other.ions_total_col
            && self.ions_matched_col == other.ions_matched_col
            && self.msamanda_ions_matched_col == other.msamanda_ions_matched_col
            && f64_cols_eq(&self.theoretical_mass_col, &other.theoretical_mass_col)
            && f64_cols_eq(
                &self.second_theoretical_mass_col,
                &other.second_theoretical_mass_col,
            )
            && f64_cols_eq(&self.msamanda_col, &other.msamanda_col)
            && match (&self.loop_score_col, &other.loop_score_col) {
                (Some(a), Some(b)) => f64_cols_eq(a, b),
                (None, None) => true,
                _ => false,
            }
    }
}

impl PsmColumns {
    /// Creates columns with one "no result yet" row per peptide.
    ///
    pub fn with_capacity(peptides: PeptideArena) -> Self {
        Self {
            xcorr_col: vec![f64::NAN; peptides.len()],
            ions_total_col: vec![0; peptides.len()],
            ions_matched_col: vec![0; peptides.len()],
            theoretical_mass_col: vec![f64::NAN; peptides.len()],
            second_theoretical_mass_col: vec![f64::NAN; peptides.len()],
            loop_score_col: None,
            msamanda_col: vec![f64::NAN; peptides.len()],
            msamanda_ions_matched_col: vec![0; peptides.len()],
            peptides,
        }
    }

    /// Assembles columns read from a storage format. All columns must have one entry per
    /// peptide.
    ///
    #[allow(clippy::too_many_arguments)]
    pub fn from_parts(
        peptides: PeptideArena,
        xcorr_col: Vec<f64>,
        ions_total_col: Vec<u64>,
        ions_matched_col: Vec<u64>,
        theoretical_mass_col: Vec<f64>,
        second_theoretical_mass_col: Vec<f64>,
        loop_score_col: Option<Vec<f64>>,
        msamanda_col: Vec<f64>,
        msamanda_ions_matched_col: Vec<u64>,
    ) -> Self {
        Self {
            peptides,
            xcorr_col,
            ions_total_col,
            ions_matched_col,
            theoretical_mass_col,
            second_theoretical_mass_col,
            loop_score_col,
            msamanda_col,
            msamanda_ions_matched_col,
        }
    }

    /// Returns an iterator over the peptides (O(n) total, via [`PeptideArena::iter`])
    /// together with mutable slices into every scoring-result column, for callers that
    /// want to fill in scores directly by index (e.g. from a parallel iterator).
    ///
    #[allow(clippy::type_complexity)]
    pub fn peptides_and_columns_mut(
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
        (
            self.peptides.iter(),
            &mut self.xcorr_col,
            &mut self.ions_total_col,
            &mut self.ions_matched_col,
            &mut self.theoretical_mass_col,
            &mut self.second_theoretical_mass_col,
            &mut self.msamanda_col,
            &mut self.msamanda_ions_matched_col,
        )
    }

    /// Drops every row whose `xcorr_col` entry is still the `f64::NAN` "no result yet"
    /// sentinel (see [`Self::with_capacity`]). Keeps the relative order of the remaining
    /// rows.
    ///
    /// Must be called before [`Self::set_loop_score_col`]; panics (in debug builds)
    /// if `loop_score_col` is already set, since this method doesn't filter it.
    ///
    pub fn retain_scored(&mut self) {
        debug_assert!(
            self.loop_score_col.is_none(),
            "retain_scored must be called before set_loop_score_col"
        );

        let keep: Vec<bool> = self.xcorr_col.iter().map(|x| !x.is_nan()).collect();
        self.retain_by_keep_mask(&keep);
    }

    /// Drops every row for which xcorr or MS Amanda matched no theoretical ion (either
    /// `ions_matched_col` or `msamanda_ions_matched_col` is 0). Keeps the relative order of
    /// the remaining rows.
    ///
    /// Must be called before [`Self::set_loop_score_col`], like [`Self::retain_scored`].
    ///
    pub fn retain_with_matched_ions(&mut self) {
        debug_assert!(
            self.loop_score_col.is_none(),
            "retain_with_matched_ions must be called before set_loop_score_col"
        );

        let keep: Vec<bool> = self
            .ions_matched_col
            .iter()
            .zip(&self.msamanda_ions_matched_col)
            .map(|(xcorr_matched, msamanda_matched)| *xcorr_matched > 0 && *msamanda_matched > 0)
            .collect();
        self.retain_by_keep_mask(&keep);
    }

    /// Keeps only the `max_len` rows with the highest `xcorr`, dropping the rest. No-op if
    /// there are already `max_len` rows or fewer.
    ///
    /// Ties at the cut-off `xcorr` value are all kept, so the result can be slightly larger
    /// than `max_len`.
    ///
    /// Must be called before [`Self::set_loop_score_col`], like [`Self::retain_scored`].
    ///
    pub fn truncate_to_top_by_xcorr(&mut self, max_len: usize) {
        debug_assert!(
            self.loop_score_col.is_none(),
            "truncate_to_top_by_xcorr must be called before set_loop_score_col"
        );

        if self.len() <= max_len {
            return;
        }

        if max_len == 0 {
            self.retain_by_keep_mask(&vec![false; self.len()]);
            return;
        }

        let mut sorted_xcorr = self.xcorr_col.clone();
        sorted_xcorr.select_nth_unstable_by(max_len - 1, |a, b| b.total_cmp(a));
        let threshold = sorted_xcorr[max_len - 1];

        let keep: Vec<bool> = self.xcorr_col.iter().map(|x| *x >= threshold).collect();
        self.retain_by_keep_mask(&keep);
    }

    /// Filters `peptides` and every plain-`Vec` column in lockstep with `keep`, keeping the
    /// relative order of the retained rows.
    ///
    fn retain_by_keep_mask(&mut self, keep: &[bool]) {
        self.peptides.retain(keep);

        fn retain_by_mask<T>(col: &mut Vec<T>, keep: &[bool]) {
            debug_assert_eq!(keep.len(), col.len());
            let mut keep_iter = keep.iter();
            col.retain(|_| *keep_iter.next().unwrap());
        }

        retain_by_mask(&mut self.xcorr_col, keep);
        retain_by_mask(&mut self.ions_total_col, keep);
        retain_by_mask(&mut self.ions_matched_col, keep);
        retain_by_mask(&mut self.theoretical_mass_col, keep);
        retain_by_mask(&mut self.second_theoretical_mass_col, keep);
        retain_by_mask(&mut self.msamanda_col, keep);
        retain_by_mask(&mut self.msamanda_ions_matched_col, keep);
    }

    pub fn len(&self) -> usize {
        self.peptides.len()
    }

    pub fn is_empty(&self) -> bool {
        self.peptides.is_empty()
    }

    /// Returns the peptide of the `idx`-th PSM.
    ///
    /// O(idx); prefer [`Self::peptides`] or a [`PsmView`] over calling this in a loop.
    ///
    pub fn peptide(&self, idx: usize) -> &str {
        self.peptides.get(idx)
    }

    /// Returns an iterator over the peptides of every PSM, in order. O(n) total.
    ///
    pub fn peptides(&self) -> impl Iterator<Item = &str> {
        self.peptides.iter()
    }

    pub fn peptide_arena(&self) -> &PeptideArena {
        &self.peptides
    }

    pub fn xcorr_col(&self) -> &[f64] {
        &self.xcorr_col
    }

    pub fn ions_total_col(&self) -> &[u64] {
        &self.ions_total_col
    }

    pub fn ions_matched_col(&self) -> &[u64] {
        &self.ions_matched_col
    }

    pub fn theoretical_mass_col(&self) -> &[f64] {
        &self.theoretical_mass_col
    }

    /// Returns the raw second-theoretical-mass column, using `f64::NAN` as the
    /// "no second mass" sentinel (see [`Self::second_theoretical_mass`] for the
    /// `Option<f64>` view of a single row).
    pub fn second_theoretical_mass_col(&self) -> &[f64] {
        &self.second_theoretical_mass_col
    }

    /// Returns the second theoretical mass of the `idx`-th PSM, or `None` if the
    /// peptide's mass is unambiguous.
    pub fn second_theoretical_mass(&self, idx: usize) -> Option<f64> {
        let value = self.second_theoretical_mass_col[idx];
        if value.is_nan() {
            None
        } else {
            Some(value)
        }
    }

    pub fn msamanda_col(&self) -> &[f64] {
        &self.msamanda_col
    }

    pub fn msamanda_ions_matched_col(&self) -> &[u64] {
        &self.msamanda_ions_matched_col
    }

    pub fn loop_score_col(&self) -> Option<&[f64]> {
        self.loop_score_col.as_deref()
    }

    pub fn set_loop_score_col(&mut self, loop_score_col: Vec<f64>) {
        self.loop_score_col = Some(loop_score_col);
    }

    /// Heap bytes used by the columns, for size accounting.
    ///
    pub fn size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.peptides.size()
            + self.xcorr_col.capacity() * std::mem::size_of::<f64>()
            + self.ions_total_col.capacity() * std::mem::size_of::<u64>()
            + self.ions_matched_col.capacity() * std::mem::size_of::<u64>()
            + self.theoretical_mass_col.capacity() * std::mem::size_of::<f64>()
            + self.second_theoretical_mass_col.capacity() * std::mem::size_of::<f64>()
            + self.msamanda_col.capacity() * std::mem::size_of::<f64>()
            + self.msamanda_ions_matched_col.capacity() * std::mem::size_of::<u64>()
            + self
                .loop_score_col
                .as_ref()
                .map_or(0, |col| col.capacity() * std::mem::size_of::<f64>())
    }
}

/// Columns a [`PsmView`] can be sorted by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PsmColumn {
    Peptide,
    Xcorr,
    IonsTotal,
    IonsMatched,
    IonsMatchedRatio,
    TheoreticalMass,
    MassError,
    LoopScore,
    Msamanda,
}

/// Inclusive numeric range, open on the side that is `None`.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ColumnRange {
    pub min: Option<f64>,
    pub max: Option<f64>,
}

impl ColumnRange {
    fn is_unbounded(&self) -> bool {
        self.min.is_none() && self.max.is_none()
    }

    /// `NaN` never matches a bounded range.
    fn contains(&self, value: f64) -> bool {
        self.min.is_none_or(|min| value >= min) && self.max.is_none_or(|max| value <= max)
    }
}

/// Row filter of a [`PsmView`]. Every set criterion must match. A row without a
/// `loop_score` never matches a bounded `loop_score` range.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PsmFilter {
    /// Case-sensitive substring of the peptide (ProForma string)
    pub peptide_contains: String,
    pub xcorr: ColumnRange,
    pub ions_matched_ratio: ColumnRange,
    pub mass_error: ColumnRange,
    pub loop_score: ColumnRange,
}

/// A filtered and sorted view over [`PsmColumns`]: a permutation of row indices plus the
/// peptide offsets needed to read peptides in O(1). Creating or changing the view never
/// copies the columns, only (re)builds the `u32` index vector.
///
#[derive(Debug, Clone)]
pub struct PsmView {
    offsets: Vec<u32>,
    order: Vec<u32>,
}

impl PsmView {
    /// Creates an unfiltered view in on-disk order.
    ///
    pub fn new(columns: &PsmColumns) -> Self {
        Self {
            offsets: columns.peptide_arena().offsets(),
            order: (0..columns.len() as u32).collect(),
        }
    }

    /// Number of rows matching the current filter.
    pub fn len(&self) -> usize {
        self.order.len()
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    /// Row indices (into the columns) in view order.
    pub fn indices(&self) -> &[u32] {
        &self.order
    }

    /// Rebuilds the view: keeps the rows matching `filter`, then sorts them by `sort`
    /// (`(column, ascending)`), or keeps on-disk order if `None`. `NaN`s sort last.
    ///
    /// `experimental_mass` is needed for the derived `mass_error` column.
    ///
    pub fn update(
        &mut self,
        columns: &PsmColumns,
        experimental_mass: f64,
        filter: &PsmFilter,
        sort: Option<(PsmColumn, bool)>,
    ) {
        let loop_col = columns.loop_score_col();
        let peptides = columns.peptide_arena();

        let mut order: Vec<u32> = (0..columns.len() as u32)
            .filter(|&idx| {
                let idx = idx as usize;
                if !filter.xcorr.is_unbounded() && !filter.xcorr.contains(columns.xcorr_col()[idx])
                {
                    return false;
                }
                if !filter.ions_matched_ratio.is_unbounded()
                    && !filter
                        .ions_matched_ratio
                        .contains(Self::ratio(columns, idx))
                {
                    return false;
                }
                if !filter.mass_error.is_unbounded()
                    && !filter.mass_error.contains(Self::mass_error(
                        columns,
                        experimental_mass,
                        idx,
                    ))
                {
                    return false;
                }
                if !filter.loop_score.is_unbounded() {
                    match loop_col {
                        Some(col) if filter.loop_score.contains(col[idx]) => {}
                        _ => return false,
                    }
                }
                filter.peptide_contains.is_empty()
                    || peptides
                        .get_with_offsets(&self.offsets, idx)
                        .contains(filter.peptide_contains.as_str())
            })
            .collect();

        if let Some((column, ascending)) = sort {
            let offsets = &self.offsets;
            let float_key = |idx: u32| -> f64 {
                let idx = idx as usize;
                match column {
                    PsmColumn::Xcorr => columns.xcorr_col()[idx],
                    PsmColumn::IonsTotal => columns.ions_total_col()[idx] as f64,
                    PsmColumn::IonsMatched => columns.ions_matched_col()[idx] as f64,
                    PsmColumn::IonsMatchedRatio => Self::ratio(columns, idx),
                    PsmColumn::TheoreticalMass => columns.theoretical_mass_col()[idx],
                    PsmColumn::MassError => Self::mass_error(columns, experimental_mass, idx),
                    PsmColumn::LoopScore => loop_col.map_or(f64::NAN, |col| col[idx]),
                    PsmColumn::Msamanda => columns.msamanda_col()[idx],
                    PsmColumn::Peptide => f64::NAN,
                }
            };
            // NaN handling: `NaN`s are always last, independent of direction.
            let cmp_f64 = |a: f64, b: f64| match (a.is_nan(), b.is_nan()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Greater,
                (false, true) => Ordering::Less,
                (false, false) => {
                    let ord = a.total_cmp(&b);
                    if ascending {
                        ord
                    } else {
                        ord.reverse()
                    }
                }
            };
            if column == PsmColumn::Peptide {
                order.sort_by(|&a, &b| {
                    let ord = peptides
                        .get_with_offsets(offsets, a as usize)
                        .cmp(peptides.get_with_offsets(offsets, b as usize));
                    if ascending {
                        ord
                    } else {
                        ord.reverse()
                    }
                });
            } else {
                order.sort_by(|&a, &b| cmp_f64(float_key(a), float_key(b)));
            }
        }

        self.order = order;
    }

    /// Materializes the `page`-th page (0-based) of `page_size` rows of the view.
    ///
    pub fn page(
        &self,
        columns: &PsmColumns,
        experimental_mass: f64,
        page: usize,
        page_size: usize,
    ) -> Vec<PsmRow> {
        self.order
            .iter()
            .skip(page.saturating_mul(page_size))
            .take(page_size)
            .map(|&idx| self.row(columns, experimental_mass, idx as usize))
            .collect()
    }

    /// Materializes the `idx`-th row of the columns (not of the view).
    ///
    pub fn row(&self, columns: &PsmColumns, experimental_mass: f64, idx: usize) -> PsmRow {
        PsmRow::new(
            columns
                .peptide_arena()
                .get_with_offsets(&self.offsets, idx)
                .to_string(),
            columns.xcorr_col()[idx],
            columns.ions_total_col()[idx],
            columns.ions_matched_col()[idx],
            Self::ratio(columns, idx),
            columns.theoretical_mass_col()[idx],
            columns.second_theoretical_mass(idx),
            Self::mass_error(columns, experimental_mass, idx),
            columns.loop_score_col().map(|col| col[idx]),
            columns.msamanda_col()[idx],
        )
    }

    fn ratio(columns: &PsmColumns, idx: usize) -> f64 {
        columns.ions_matched_col()[idx] as f64 / columns.ions_total_col()[idx] as f64
    }

    /// Theoretical minus experimental mass.
    fn mass_error(columns: &PsmColumns, experimental_mass: f64, idx: usize) -> f64 {
        columns.theoretical_mass_col()[idx] - experimental_mass
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns() -> PsmColumns {
        let mut peptides = PeptideArena::new();
        peptides.push("PEPTIDE");
        peptides.push("PEPTIDEK");
        peptides.push("SEQVENCE");
        PsmColumns::from_parts(
            peptides,
            vec![1.0, 3.0, 2.0],
            vec![10, 10, 10],
            vec![5, 10, 0],
            vec![100.0, 200.0, 300.0],
            vec![f64::NAN, 210.0, f64::NAN],
            Some(vec![0.1, 0.99, 0.5]),
            vec![0.0, 0.0, 0.0],
            vec![0, 0, 0],
        )
    }

    #[test]
    fn test_retain_with_matched_ions() {
        let mut peptides = PeptideArena::new();
        for peptide in ["BOTH", "XCORR_ONLY", "MSAMANDA_ONLY", "NEITHER"] {
            peptides.push(peptide);
        }
        let mut columns = PsmColumns::from_parts(
            peptides,
            vec![1.0, 2.0, 3.0, 4.0],
            vec![10; 4],
            vec![5, 5, 0, 0],
            vec![100.0; 4],
            vec![f64::NAN; 4],
            None,
            vec![1.0; 4],
            vec![4, 0, 4, 0],
        );

        columns.retain_with_matched_ions();

        assert_eq!(columns.len(), 1);
        assert_eq!(columns.peptide(0), "BOTH");
        assert_eq!(columns.xcorr_col(), &[1.0]);
        assert_eq!(columns.msamanda_ions_matched_col(), &[4]);
    }

    #[test]
    fn test_postcard_roundtrip() {
        let collection = crate::results_api::PsmCollection::new(
            "scan=1".to_string(),
            500.0,
            2,
            998.0,
            columns(),
        );
        let bytes = collection.to_postcard().unwrap();
        let read_back = crate::results_api::PsmCollection::from_postcard(&bytes).unwrap();
        assert_eq!(read_back.get_columns(), collection.get_columns());
        assert_eq!(read_back.get_scan_id(), "scan=1");
        assert_eq!(read_back.get_charge(), 2);
    }

    #[test]
    fn test_view_sort_and_filter() {
        let columns = columns();
        let mut view = PsmView::new(&columns);
        assert_eq!(view.indices(), &[0, 1, 2]);

        view.update(
            &columns,
            200.0,
            &PsmFilter::default(),
            Some((PsmColumn::Xcorr, false)),
        );
        assert_eq!(view.indices(), &[1, 2, 0]);

        let filter = PsmFilter {
            loop_score: ColumnRange {
                min: Some(0.4),
                max: None,
            },
            ..Default::default()
        };
        view.update(&columns, 200.0, &filter, Some((PsmColumn::Peptide, true)));
        assert_eq!(view.indices(), &[1, 2]);

        let filter = PsmFilter {
            peptide_contains: "PEPTIDEK".to_string(),
            ..Default::default()
        };
        view.update(&columns, 200.0, &filter, None);
        assert_eq!(view.indices(), &[1]);

        let rows = view.page(&columns, 200.0, 0, 50);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_peptide(), "PEPTIDEK");
        assert_eq!(rows[0].get_second_theoretical_mass(), Some(210.0));
        assert_eq!(rows[0].get_mass_error(), 0.0);
    }

    #[test]
    fn test_retain_scored() {
        let mut peptides = PeptideArena::new();
        peptides.push("A");
        peptides.push("B");
        let mut columns = PsmColumns::with_capacity(peptides);
        {
            let (_, xcorr, ..) = columns.peptides_and_columns_mut();
            xcorr[1] = 2.0;
        }
        columns.retain_scored();
        assert_eq!(columns.len(), 1);
        assert_eq!(columns.peptide(0), "B");
    }
}
