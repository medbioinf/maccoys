// 3rd party imports
use dioxus::prelude::*;
use maccoys_exchange_entities::results_api::{ScoreHits, ScoreKind, Search as SearchEntity};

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
    let mut score = use_signal(ScoreKind::default);
    // Score and threshold the hit search was started with; `None` until the button is clicked.
    let mut hits_query = use_signal(|| None::<(ScoreKind, f64)>);

    let hits_future = use_resource(move || {
        let url = hits_query().map(|(score, threshold)| {
            format!(
                "{}/api/searches/{}/score_hits?score={}&threshold={}",
                maccoys_base_url(app_config),
                search_uuid,
                score.as_param(),
                threshold
            )
        });
        async move {
            match url {
                Some(url) => Some(
                    reqwest::get(url)
                        .await?
                        .error_for_status()?
                        .json::<ScoreHits>()
                        .await,
                ),
                None => None,
            }
            .transpose()
        }
    });

    rsx! {
        h2 { "Search: {search_uuid}" }
        div { class: "row g-2 align-items-center mb-3",
            div { class: "col-auto",
                label { class: "col-form-label", r#for: "hit-score", "Find precursors with" }
            }
            div { class: "col-auto",
                select {
                    id: "hit-score",
                    class: "form-select",
                    onchange: move |evt| {
                        if let Some(kind) = ScoreKind::ALL
                            .into_iter()
                            .find(|kind| kind.as_param() == evt.value())
                        {
                            score.set(kind);
                            threshold
                                .set(
                                    match kind {
                                        ScoreKind::LoopScore => LOOP_OUTLIER_THRESHOLD,
                                        _ => 0.0,
                                    },
                                );
                        }
                    },
                    for kind in ScoreKind::ALL {
                        option {
                            value: kind.as_param(),
                            selected: kind == score(),
                            "{kind.label()}"
                        }
                    }
                }
            }
            div { class: "col-auto",
                label { class: "col-form-label", r#for: "hit-threshold", "above" }
            }
            div { class: "col-auto",
                input {
                    id: "hit-threshold",
                    class: "form-control",
                    r#type: "number",
                    min: "0",
                    max: if score() == ScoreKind::LoopScore { "1" },
                    step: "0.01",
                    value: "{threshold}",
                    oninput: move |evt| {
                        if let Ok(value) = evt.value().parse::<f64>() {
                            threshold.set(value);
                        }
                    },
                }
            }
            div { class: "col-auto",
                button {
                    class: "btn btn-primary",
                    onclick: move |_| hits_query.set(Some((score(), threshold()))),
                    "Find"
                }
            }
        }
        if hits_query().is_some() {
            match &*hits_future.read_unchecked() {
                Some(Ok(Some(score_hits))) if score_hits.get_hits().is_empty() => rsx! {
                    p { "No precursors with {score_hits.get_score().label()} above {score_hits.get_threshold()}" }
                },
                Some(Ok(Some(score_hits))) => rsx! {
                    p {
                        "{score_hits.get_hits().len()} precursors with {score_hits.get_score().label()} above {score_hits.get_threshold()}"
                        if score_hits.is_truncated() {
                            " (list truncated)"
                        }
                    }
                    DirectoryListing {
                        items: score_hits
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
                                    hit.get_max_score()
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
