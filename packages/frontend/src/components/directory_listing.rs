use dioxus::prelude::*;

use crate::routes::Routes;

/// Number of entries shown per page
const PAGE_SIZE: usize = 50;

/// Searchable, paginated list of links, each given as (target route, label).
#[component]
pub fn DirectoryListing(items: Vec<(Routes, String)>) -> Element {
    let mut query = use_signal(String::new);
    let mut page = use_signal(|| 0usize);

    let needle = query.read().to_lowercase();
    let filtered: Vec<&(Routes, String)> = items
        .iter()
        .filter(|(_, label)| needle.is_empty() || label.to_lowercase().contains(&needle))
        .collect();

    let total_pages = filtered.len().div_ceil(PAGE_SIZE).max(1);
    let current = (*page.read()).min(total_pages - 1);
    let visible: Vec<(Routes, String)> = filtered
        .iter()
        .skip(current * PAGE_SIZE)
        .take(PAGE_SIZE)
        .map(|entry| (*entry).clone())
        .collect();

    rsx! {
        input {
            class: "form-control mb-2",
            r#type: "search",
            placeholder: "Search entries",
            value: "{query}",
            oninput: move |event| {
                query.set(event.value());
                page.set(0);
            },
        }
        div { class: "text-muted small mb-2", "{filtered.len()} of {items.len()} entries" }
        ul { class: "list-group",
            if visible.is_empty() {
                li { class: "list-group-item text-muted", "No matching entries" }
            }
            for (to , label) in visible {
                li { class: "list-group-item",
                    Link { to, "{label}" }
                }
            }
        }
        if total_pages > 1 {
            nav { class: "mt-2",
                ul { class: "pagination justify-content-center",
                    li { class: if current == 0 { "page-item disabled" } else { "page-item" },
                        button {
                            class: "page-link",
                            disabled: current == 0,
                            onclick: move |_| page.set(current.saturating_sub(1)),
                            "Previous"
                        }
                    }
                    li { class: "page-item disabled",
                        span { class: "page-link", "Page {current + 1} of {total_pages}" }
                    }
                    li { class: if current + 1 >= total_pages { "page-item disabled" } else { "page-item" },
                        button {
                            class: "page-link",
                            disabled: current + 1 >= total_pages,
                            onclick: move |_| page.set(current + 1),
                            "Next"
                        }
                    }
                }
            }
        }
    }
}
