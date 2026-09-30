// 3rd party imports
use dioxus::prelude::*;
use uuid::Uuid;

// internal imports
use crate::routes::Routes;

pub fn Start() -> Element {
    let mut search_uuid = use_signal(String::new);
    let navigator = use_navigator();

    let parsed = Uuid::parse_str(search_uuid.read().trim());
    let is_valid = parsed.is_ok();
    let show_hint = !search_uuid.read().trim().is_empty() && !is_valid;

    let open_search = move || {
        if let Ok(uuid) = Uuid::parse_str(search_uuid.read().trim()) {
            navigator.push(Routes::Search {
                search_uuid: uuid.to_string(),
            });
        }
    };

    rsx! {
        div { class: "container py-4",
            h2 { class: "mb-3", "Open a search" }
            div { class: "input-group has-validation",
                input {
                    r#type: "text",
                    class: if show_hint { "form-control is-invalid" } else { "form-control" },
                    placeholder: "Search UUID",
                    value: "{search_uuid}",
                    oninput: move |evt| search_uuid.set(evt.value()),
                    onkeydown: move |evt| {
                        if evt.key() == Key::Enter {
                            open_search();
                        }
                    },
                }
                button {
                    r#type: "button",
                    class: "btn btn-primary",
                    disabled: !is_valid,
                    onclick: move |_| open_search(),
                    "Open search"
                }
                if show_hint {
                    div { class: "invalid-feedback", "Not a valid UUID" }
                }
            }
        }
    }
}
