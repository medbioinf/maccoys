use std::path::PathBuf;

use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};

use mzdata::spectrum::{IonProperties, Precursor, PrecursorSelection};

/// Characters that are kept verbatim in a path component, everything else (including all
/// non-ASCII bytes) is percent-encoded. Keeps names like `scan=42` readable on disk.
const PATH_COMPONENT_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'=');

/// Encodes the given string so it can be used as a single path component. The encoding is
/// reversible (see [`decode_path_component`]) and never yields `/`, NUL, whitespace or a
/// leading `.` (so `.` and `..` cannot traverse or hide entries).
///
/// # Arguments
/// * `some_str` - string
///
pub fn encode_path_component(some_str: &str) -> String {
    let encoded = utf8_percent_encode(some_str, PATH_COMPONENT_SET).to_string();
    match encoded.strip_prefix('.') {
        Some(rest) => format!("%2E{rest}"),
        None => encoded,
    }
}

/// Decodes a path component created by [`encode_path_component`].
///
/// # Arguments
/// * `component` - encoded path component
///
pub fn decode_path_component(component: &str) -> Result<String, std::str::Utf8Error> {
    percent_decode_str(component)
        .decode_utf8()
        .map(|decoded| decoded.into_owned())
}

/// Filepath on search level, e.g. `<uuid>/search.<extension>`
///
/// # Arguments
/// * `uuid` - Search UUID
/// * `extension` - File extension
///
pub fn create_file_path_on_search_level(uuid: &str, extension: &str) -> PathBuf {
    PathBuf::from(uuid).join(format!("search.{}", encode_path_component(extension)))
}

/// Filepath on Ms run level, e.g. `<uuid>/<ms_run>/ms_run.<extension>`
///
/// # Arguments
/// * `uuid` - Search UUID
/// * `ms_run_name` - MS run name
/// * `extension`` - File extension
///
pub fn create_file_path_on_ms_run_level(uuid: &str, ms_run_name: &str, extension: &str) -> PathBuf {
    PathBuf::from(uuid)
        .join(encode_path_component(ms_run_name))
        .join(format!("ms_run.{}", encode_path_component(extension)))
}

/// Directory path on spectrum level, e.g. `<uuid>/<ms_run>/<spectrum_id>/`
///
/// # Arguments
/// * `uuid` - Search UUID
/// * `ms_run_name` - MS run name
/// * `spectrum_id` - Spectrum ID
///
pub fn create_dir_path_on_spectrum_level(
    uuid: &str,
    ms_run_name: &str,
    spectrum_id: &str,
) -> PathBuf {
    PathBuf::from(uuid)
        .join(encode_path_component(ms_run_name))
        .join(encode_path_component(spectrum_id))
}

/// Filepath on spectrum level, e.g. `<uuid>/<ms_run>/<spectrum_id>/spectrum.<extension>`
///
/// # Arguments
/// * `uuid` - Search UUID
/// * `ms_run_name` - MS run name
/// * `spectrum_id` - Spectrum ID
/// * `extension` - File extension
///
pub fn create_file_path_on_spectrum_level(
    uuid: &str,
    ms_run_name: &str,
    spectrum_id: &str,
    extension: &str,
) -> PathBuf {
    create_dir_path_on_spectrum_level(uuid, ms_run_name, spectrum_id)
        .join(format!("spectrum.{}", encode_path_component(extension)))
}

/// Returns the (m/z, charge) of `precursor`'s single selected ion.
///
/// Panics if the precursor doesn't have exactly one selected ion with a known charge - an
/// invariant guaranteed since search-space-generation (see `PrecursorValidationError`).
///
pub(crate) fn precursor_mz_and_charge(precursor: &Precursor) -> (f64, i32) {
    let ion = precursor
        .ion()
        .expect("exactly one selected ion with a charge, guaranteed since search-space-generation");
    (
        ion.mz(),
        ion.charge().expect(
            "exactly one selected ion with a charge, guaranteed since search-space-generation",
        ),
    )
}

/// Filepath on precursor level, e.g. `<uuid>/<ms_run>/<spectrum_id>/<precursor_mz>_<precursor_charge>.<extension>`
///
/// # Arguments
/// * `uuid` - Search UUID
/// * `ms_run_name` - MS run name
/// * `spectrum_id` - Spectrum ID
/// * `precursor` - Precursor mass to charge ratio and charge
/// * `extension` - File extension
///
pub fn create_file_path_on_precursor_level(
    uuid: &str,
    ms_run_name: &str,
    spectrum_id: &str,
    precursor: &Precursor,
    extension: &str,
) -> PathBuf {
    let (mz, charge) = precursor_mz_and_charge(precursor);
    create_dir_path_on_spectrum_level(uuid, ms_run_name, spectrum_id).join(format!(
        "{}_{}.{}",
        mz,
        charge,
        encode_path_component(extension)
    ))
}

/// Creates a metric file path on precursor level, e.g. `<uuid>/<ms_run>/<spectrum_id>/metrics/<precursor_mz>_<precursor_charge>.<extension>`
///
/// # Arguments
/// * `uuid` - Search UUID
/// * `ms_run_name` - MS run name
/// * `spectrum_id` - Spectrum ID
/// * `precursor` - Precursor mass to charge ratio and charge
/// * `extension` - File extension
///
pub fn create_metrics_file_path_on_precursor_level(
    uuid: &str,
    ms_run_name: &str,
    spectrum_id: &str,
    precursor: &Precursor,
    extension: &str,
) -> PathBuf {
    let (mz, charge) = precursor_mz_and_charge(precursor);
    create_dir_path_on_spectrum_level(uuid, ms_run_name, spectrum_id)
        .join("metrics")
        .join(format!(
            "{}_{}.{}",
            mz,
            charge,
            encode_path_component(extension)
        ))
}

pub fn get_ms_run_mzml_path(uuid: &str, ms_run_name: &str) -> PathBuf {
    create_file_path_on_ms_run_level(uuid, ms_run_name, "mzML")
}

pub fn get_ms_run_index_path(uuid: &str, ms_run_name: &str) -> PathBuf {
    create_file_path_on_ms_run_level(uuid, ms_run_name, "index.postcard.zstd")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    pub fn test_encode_path_component_round_trip() {
        for input in [
            "controllerType=0 controllerNumber=1 scan=42",
            "this../..is.a\u{0000}filename to\tsanatize\n",
            "100% a/b\\c",
            "Ünïcödé_run.mzML",
            ".",
            "..",
            ".hidden",
            "",
        ] {
            let encoded = encode_path_component(input);
            assert!(!encoded.contains(['/', '\\', '\0', ' ']), "{encoded}");
            assert!(!encoded.starts_with('.'), "{encoded}");
            assert_eq!(decode_path_component(&encoded).unwrap(), input);
        }
    }

    #[test]
    pub fn test_encode_path_component_is_readable() {
        assert_eq!(
            encode_path_component("controllerType=0 controllerNumber=1 scan=42"),
            "controllerType=0%20controllerNumber=1%20scan=42"
        );
    }

    #[test]
    pub fn test_encode_path_component_no_collisions() {
        assert_ne!(encode_path_component("a b"), encode_path_component("a_b"));
        assert_ne!(encode_path_component("a b"), encode_path_component("a  b"));
    }
}
