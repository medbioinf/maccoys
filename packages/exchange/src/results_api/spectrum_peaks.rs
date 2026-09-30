/// Represents the raw mz/intensity peaks of a spectrum
#[derive(serde::Serialize, serde::Deserialize)]
pub struct SpectrumPeaks {
    mz: Vec<f64>,
    intensity: Vec<f32>,
}

impl SpectrumPeaks {
    pub fn new(mz: Vec<f64>, intensity: Vec<f32>) -> Self {
        Self { mz, intensity }
    }

    pub fn get_mz(&self) -> &[f64] {
        &self.mz
    }

    pub fn get_intensity(&self) -> &[f32] {
        &self.intensity
    }
}
