/// A precursor whose best PSM has a high LoOP score.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct LoopHit {
    ms_run_name: String,
    spectrum_id: String,
    precursor_id: String,
    max_loop_score: f64,
}

impl LoopHit {
    pub fn new(
        ms_run_name: String,
        spectrum_id: String,
        precursor_id: String,
        max_loop_score: f64,
    ) -> Self {
        Self {
            ms_run_name,
            spectrum_id,
            precursor_id,
            max_loop_score,
        }
    }

    pub fn get_ms_run_name(&self) -> &str {
        &self.ms_run_name
    }

    pub fn get_spectrum_id(&self) -> &str {
        &self.spectrum_id
    }

    pub fn get_precursor_id(&self) -> &str {
        &self.precursor_id
    }

    pub fn get_max_loop_score(&self) -> f64 {
        self.max_loop_score
    }
}

/// All precursors of a search with a LoOP score above `threshold`, best first.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct LoopHits {
    search_uuid: String,
    threshold: f64,
    /// True if more hits exist than were returned
    truncated: bool,
    hits: Vec<LoopHit>,
}

impl LoopHits {
    pub fn new(search_uuid: String, threshold: f64, truncated: bool, hits: Vec<LoopHit>) -> Self {
        Self {
            search_uuid,
            threshold,
            truncated,
            hits,
        }
    }

    pub fn get_search_uuid(&self) -> &str {
        &self.search_uuid
    }

    pub fn get_threshold(&self) -> f64 {
        self.threshold
    }

    pub fn is_truncated(&self) -> bool {
        self.truncated
    }

    pub fn get_hits(&self) -> &Vec<LoopHit> {
        &self.hits
    }
}
