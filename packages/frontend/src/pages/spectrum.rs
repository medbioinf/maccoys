// 3rd party imports
use dioxus::prelude::*;
use maccoys_exchange_entities::results_api::Spectrum as SpectrumEntity;

// internal imports
use crate::{
    components::{breadcrumb::Breadcrumb, directory_listing::DirectoryListing},
    configuration::{maccoys_base_url, Configuration},
    routes::Routes,
};

#[component]
pub fn Spectrum(search_uuid: String, ms_run_name: String, spectrum_id: String) -> Element {
    let spectrum_id = urlencoding::decode(&spectrum_id).unwrap().to_string();

    let app_config = use_context::<Resource<Configuration>>();
    let search_uuid_clone = search_uuid.clone();
    let ms_run_name_clone = ms_run_name.clone();
    let spectrum_id_clone = spectrum_id.clone();

    let spectrum_future = use_resource(move || {
        let url = format!(
            "{}/api/searches/{}/{}/{}",
            maccoys_base_url(app_config),
            search_uuid_clone,
            ms_run_name_clone,
            spectrum_id_clone
        );
        async move {
            reqwest::get(url)
                .await
                .unwrap()
                .json::<SpectrumEntity>()
                .await
        }
    });

    rsx! {
        Breadcrumb {
            search_uuid: search_uuid.clone(),
            ms_run_name: ms_run_name.clone(),
            spectrum_id: spectrum_id.clone(),
        }

        h2 { "Spectrum: {spectrum_id}" }
        match &*spectrum_future.read_unchecked() {
            Some(Ok(spectrum)) => rsx! {
                DirectoryListing {
                    items: spectrum
                        .get_precursors()
                        .iter()
                        .map(|precursor_id| (
                            Routes::Precursor {
                                search_uuid: search_uuid.clone(),
                                ms_run_name: ms_run_name.clone(),
                                spectrum_id: urlencoding::encode(&spectrum_id).into_owned(),
                                precursor_id: urlencoding::encode(precursor_id).into_owned(),
                            },
                            precursor_id.clone(),
                        ))
                        .collect(),
                }
            },
            Some(Err(_)) => rsx! {
                p { "Failed to load spectrum" }
            },
            None => rsx! {
                p { "Loading spectrum..." }
            },
        }
    }
}
