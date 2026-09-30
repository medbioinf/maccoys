/// Score by which precursors are selected and ranked.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScoreKind {
    #[default]
    LoopScore,
    Xcorr,
    Msamanda,
}

impl ScoreKind {
    pub const ALL: [ScoreKind; 3] = [Self::LoopScore, Self::Xcorr, Self::Msamanda];

    /// Value of the `score` query parameter of the `score_hits` endpoint.
    pub fn as_param(&self) -> &'static str {
        match self {
            Self::LoopScore => "loop_score",
            Self::Xcorr => "xcorr",
            Self::Msamanda => "msamanda",
        }
    }

    /// Human readable name.
    pub fn label(&self) -> &'static str {
        match self {
            Self::LoopScore => "LoOP score",
            Self::Xcorr => "XCorr",
            Self::Msamanda => "MS Amanda score",
        }
    }
}

/// A precursor whose best PSM has a high score (see [`ScoreKind`]).
#[derive(serde::Serialize, serde::Deserialize)]
pub struct ScoreHit {
    ms_run_name: String,
    spectrum_id: String,
    precursor_id: String,
    max_score: f64,
}

impl ScoreHit {
    pub fn new(
        ms_run_name: String,
        spectrum_id: String,
        precursor_id: String,
        max_score: f64,
    ) -> Self {
        Self {
            ms_run_name,
            spectrum_id,
            precursor_id,
            max_score,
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

    pub fn get_max_score(&self) -> f64 {
        self.max_score
    }
}

/// All precursors of a search with a `score` above `threshold`, best first.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct ScoreHits {
    search_uuid: String,
    score: ScoreKind,
    threshold: f64,
    /// True if more hits exist than were returned
    truncated: bool,
    hits: Vec<ScoreHit>,
}

impl ScoreHits {
    pub fn new(
        search_uuid: String,
        score: ScoreKind,
        threshold: f64,
        truncated: bool,
        hits: Vec<ScoreHit>,
    ) -> Self {
        Self {
            search_uuid,
            score,
            threshold,
            truncated,
            hits,
        }
    }

    pub fn get_search_uuid(&self) -> &str {
        &self.search_uuid
    }

    pub fn get_score(&self) -> ScoreKind {
        self.score
    }

    pub fn get_threshold(&self) -> f64 {
        self.threshold
    }

    pub fn is_truncated(&self) -> bool {
        self.truncated
    }

    pub fn get_hits(&self) -> &Vec<ScoreHit> {
        &self.hits
    }
}
