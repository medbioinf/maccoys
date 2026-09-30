/// Represents a single peptide-spectrum match (PSM) and its scoring features
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PsmRow {
    peptide: String,
    xcorr: f64,
    ions_total: u64,
    ions_matched: u64,
    ions_matched_ratio: f64,
    theoretical_mass: f64,
    second_theoretical_mass: Option<f64>,
    mass_error: f64,
    loop_score: Option<f64>,
    msamanda: f64,
}

impl PsmRow {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        peptide: String,
        xcorr: f64,
        ions_total: u64,
        ions_matched: u64,
        ions_matched_ratio: f64,
        theoretical_mass: f64,
        second_theoretical_mass: Option<f64>,
        mass_error: f64,
        loop_score: Option<f64>,
        msamanda: f64,
    ) -> Self {
        Self {
            peptide,
            xcorr,
            ions_total,
            ions_matched,
            ions_matched_ratio,
            theoretical_mass,
            second_theoretical_mass,
            mass_error,
            loop_score,
            msamanda,
        }
    }

    pub fn get_peptide(&self) -> &str {
        &self.peptide
    }

    pub fn get_xcorr(&self) -> f64 {
        self.xcorr
    }

    pub fn get_ions_total(&self) -> u64 {
        self.ions_total
    }

    pub fn get_ions_matched(&self) -> u64 {
        self.ions_matched
    }

    pub fn get_ions_matched_ratio(&self) -> f64 {
        self.ions_matched_ratio
    }

    pub fn get_theoretical_mass(&self) -> f64 {
        self.theoretical_mass
    }

    pub fn get_second_theoretical_mass(&self) -> Option<f64> {
        self.second_theoretical_mass
    }

    pub fn get_mass_error(&self) -> f64 {
        self.mass_error
    }

    pub fn get_loop_score(&self) -> Option<f64> {
        self.loop_score
    }

    pub fn get_msamanda(&self) -> f64 {
        self.msamanda
    }
}
