// 3rd party imports
use dioxus::prelude::*;
use maccoys_exchange_entities::results_api::MsRun as MsRunEntity;

// internal imports
use crate::{
    components::{breadcrumb::Breadcrumb, directory_listing::DirectoryListing},
    configuration::{maccoys_base_url, Configuration},
    routes::Routes,
};

#[component]
pub fn MsRun(search_uuid: String, ms_run_name: String) -> Element {
    let app_config = use_context::<Resource<Configuration>>();
    let search_uuid_clone = search_uuid.clone();
    let ms_run_clone = ms_run_name.clone();

    let ms_run_future = use_resource(move || {
        let url = format!(
            "{}/api/searches/{}/{}",
            maccoys_base_url(app_config),
            search_uuid_clone,
            ms_run_clone
        );
        async move { reqwest::get(url).await.unwrap().json::<MsRunEntity>().await }
    });

    rsx! {
        Breadcrumb { search_uuid: search_uuid.clone(), ms_run_name: ms_run_name.clone() }

        h2 { "MS Run: {ms_run_name}" }
        match &*ms_run_future.read_unchecked() {
            Some(Ok(ms_run)) => rsx!{
                DirectoryListing {
                    items: ms_run
                        .get_spectra_ids()
                        .iter()
                        .map(|spectrum_id| (
                            Routes::Spectrum {
                                search_uuid: search_uuid.clone(),
                                ms_run_name: ms_run_name.clone(),
                                spectrum_id: urlencoding::encode(spectrum_id).into_owned(),
                            },
                            spectrum_id.clone(),
                        ))
                        .collect(),
                }
            },
            Some(Err(_))=> rsx! {
                p { "Failed to load MS run" }
            },
            None => rsx! {
                p { "Loading MS run..." }
            }
        }
    }
}
