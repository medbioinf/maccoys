use dioxus::prelude::*;

use crate::routes::Routes;

/// Breadcrumb navigation down to the deepest given level. `spectrum_id` is the decoded id.
#[component]
pub fn Breadcrumb(
    search_uuid: String,
    ms_run_name: Option<String>,
    spectrum_id: Option<String>,
    precursor_id: Option<String>,
) -> Element {
    rsx! {
        nav {
            ul { class: "breadcrumb",
                if let Some(ms_run_name) = ms_run_name.clone() {
                    li { class: "breadcrumb-item",
                        "Search: "
                        Link {
                            to: Routes::Search {
                                search_uuid: search_uuid.clone(),
                            },
                            "{search_uuid}"
                        }
                    }
                    if let Some(spectrum_id) = spectrum_id.clone() {
                        li { class: "breadcrumb-item",
                            "MS Run: "
                            Link {
                                to: Routes::MsRun {
                                    search_uuid: search_uuid.clone(),
                                    ms_run_name: ms_run_name.clone(),
                                },
                                "{ms_run_name}"
                            }
                        }
                        if let Some(precursor_id) = precursor_id.clone() {
                            li { class: "breadcrumb-item",
                                "Spectrum: "
                                Link {
                                    to: Routes::Spectrum {
                                        search_uuid: search_uuid.clone(),
                                        ms_run_name: ms_run_name.clone(),
                                        spectrum_id: urlencoding::encode(&spectrum_id).into_owned(),
                                    },
                                    "{spectrum_id}"
                                }
                            }
                            li { class: "breadcrumb-item active", "Precursor: {precursor_id}" }
                        } else {
                            li { class: "breadcrumb-item active", "Spectrum: {spectrum_id}" }
                        }
                    } else {
                        li { class: "breadcrumb-item active", "MS Run {ms_run_name}" }
                    }
                } else {
                    li { class: "breadcrumb-item active", "Search: {search_uuid}" }
                }
            }
        }
    }
}
