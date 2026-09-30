// 3rd party imports
use dioxus::prelude::*;
use maccoys_exchange_entities::results_api::{LoopHits, Search as SearchEntity};

// internal imports
use crate::{
    components::directory_listing::DirectoryListing,
    configuration::{maccoys_base_url, Configuration},
    pages::precursor::LOOP_OUTLIER_THRESHOLD,
    routes::Routes,
    tracking::track_page_visit,
};

#[component]
pub fn Search(search_uuid: String) -> Element {
    let app_config = use_context::<Resource<Configuration>>();
    let search_uuid = use_signal(|| search_uuid.to_owned());

    use_future(move || async move {
        track_page_visit(vec![(search_uuid.to_string(), ":search".to_string())]).await
    });

    let search_future = use_resource(move || {
        let url = format!(
            "{}/api/searches/{}",
            maccoys_base_url(app_config),
            search_uuid
        );
        async move {
            reqwest::get(url)
                .await
                .unwrap()
                .json::<SearchEntity>()
                .await
        }
    });

    let mut threshold = use_signal(|| LOOP_OUTLIER_THRESHOLD);
    // Threshold the hit search was started with; `None` until the button is clicked.
    let mut hits_threshold = use_signal(|| None::<f64>);

    let hits_future = use_resource(move || {
        let url = hits_threshold().map(|threshold| {
            format!(
                "{}/api/searches/{}/loop_hits?threshold={}",
                maccoys_base_url(app_config),
                search_uuid,
                threshold
            )
        });
        async move {
            match url {
                Some(url) => Some(
                    reqwest::get(url)
                        .await?
                        .error_for_status()?
                        .json::<LoopHits>()
                        .await,
                ),
                None => None,
            }
            .transpose()
        }
    });

    rsx! {
        h2 { "Search: {search_uuid}" }
        div { class: "mb-3",
            label { r#for: "loop-threshold", "Find precursors with LoOP score above " }
            input {
                id: "loop-threshold",
                r#type: "number",
                min: "0",
                max: "1",
                step: "0.01",
                value: "{threshold}",
                oninput: move |evt| {
                    if let Ok(value) = evt.value().parse::<f64>() {
                        threshold.set(value);
                    }
                },
            }
            button {
                class: "btn btn-primary ms-2",
                onclick: move |_| hits_threshold.set(Some(threshold())),
                "Find"
            }
        }
        if hits_threshold().is_some() {
            match &*hits_future.read_unchecked() {
                Some(Ok(Some(loop_hits))) if loop_hits.get_hits().is_empty() => rsx! {
                    p { "No precursors with LoOP score above {loop_hits.get_threshold()}" }
                },
                Some(Ok(Some(loop_hits))) => rsx! {
                    p {
                        "{loop_hits.get_hits().len()} precursors with LoOP score above {loop_hits.get_threshold()}"
                        if loop_hits.is_truncated() {
                            " (list truncated)"
                        }
                    }
                    DirectoryListing {
                        items: loop_hits
                            .get_hits()
                            .iter()
                            .map(|hit| (
                                Routes::Precursor {
                                    search_uuid: search_uuid.to_string(),
                                    ms_run_name: hit.get_ms_run_name().to_string(),
                                    spectrum_id: urlencoding::encode(hit.get_spectrum_id())
                                        .into_owned(),
                                    precursor_id: hit.get_precursor_id().to_string(),
                                },
                                format!(
                                    "{} / {} / {} - {:.4}",
                                    hit.get_ms_run_name(),
                                    hit.get_spectrum_id(),
                                    hit.get_precursor_id(),
                                    hit.get_max_loop_score()
                                ),
                            ))
                            .collect(),
                    }
                },
                Some(Ok(None)) => rsx! {},
                Some(Err(_)) => rsx! {
                    p { "Failed to load precursors" }
                },
                None => rsx! {
                    p { "Searching..." }
                },
            }
        }
        match &*search_future.read_unchecked() {
            Some(Ok(search)) => rsx!{
                DirectoryListing {
                    items: search
                        .get_ms_run_names()
                        .iter()
                        .map(|ms_run| (
                            Routes::MsRun {
                                search_uuid: search_uuid.to_string(),
                                ms_run_name: ms_run.clone(),
                            },
                            ms_run.clone(),
                        ))
                        .collect(),
                }
            },
            Some(Err(_))=> rsx! {
                p { "Failed to load search" }
            },
            None => rsx! {
                p { "Loading search..." }
            }
        }
    }
}
