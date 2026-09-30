use crate::psm_columns::PsmColumns;

/// Represents the collection of PSMs found for one precursor of a spectrum. The PSMs are
/// stored column-wise, see [`PsmColumns`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PsmCollection {
    scan_id: String,
    mz: f64,
    charge: i32,
    experimental_mass: f64,
    columns: PsmColumns,
}

impl PsmCollection {
    pub fn new(
        scan_id: String,
        mz: f64,
        charge: i32,
        experimental_mass: f64,
        columns: PsmColumns,
    ) -> Self {
        Self {
            scan_id,
            mz,
            charge,
            experimental_mass,
            columns,
        }
    }

    pub fn get_scan_id(&self) -> &str {
        &self.scan_id
    }

    pub fn get_mz(&self) -> f64 {
        self.mz
    }

    pub fn get_charge(&self) -> i32 {
        self.charge
    }

    pub fn get_experimental_mass(&self) -> f64 {
        self.experimental_mass
    }

    pub fn get_columns(&self) -> &PsmColumns {
        &self.columns
    }

    /// Number of PSMs in this collection
    pub fn len(&self) -> usize {
        self.columns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// Serializes the collection with postcard, the wire format of the results API.
    pub fn to_postcard(&self) -> Result<Vec<u8>, postcard::Error> {
        postcard::to_allocvec(self)
    }

    /// Deserializes a collection from postcard bytes.
    pub fn from_postcard(bytes: &[u8]) -> Result<Self, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

/// Body of the `413 Payload Too Large` response, sent when a PSM collection exceeds the
/// `X-Max-Size` the client announced.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PsmCollectionTooLarge {
    pub total_rows: usize,
    pub required_bytes: usize,
    pub max_bytes: usize,
}
