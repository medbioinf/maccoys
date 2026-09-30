// std imports
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

// 3rd party imports
use dioxus::prelude::*;
use maccoys_exchange_entities::{
    psm_columns::{ColumnRange, PsmColumn, PsmFilter, PsmView},
    results_api::{PsmCollection, SpectrumPeaks},
};
use plotly::{
    common::{DashType, Mode},
    layout::{Axis, Shape, ShapeLine, ShapeType},
    Bar, Layout, Plot, Scatter,
};

// internal imports
use crate::{
    components::breadcrumb::Breadcrumb,
    configuration::{maccoys_base_url, Configuration},
    store::psm_store::{PsmLoad, PsmStore},
};

/// Rows per page of the PSM table, unless the user chooses otherwise
const DEFAULT_PAGE_SIZE: usize = 50;
/// Selectable rows per page
const PAGE_SIZES: [usize; 4] = [25, 50, 100, 250];
/// Maximum number of points drawn in the LoOP plot, Plotly gets slow beyond that
const MAX_PLOT_POINTS: usize = 20_000;
/// LoOP score above which a PSM is considered an outlier
pub const LOOP_OUTLIER_THRESHOLD: f64 = 0.95;

/// Draws the plot into the div with the given id (the div must already be mounted).
#[cfg(target_arch = "wasm32")]
fn draw(id: &'static str, plot: Plot) {
    spawn(async move {
        // plotly.js is loaded asynchronously from a CDN and may not be ready on first load
        let _ = document::eval(
            "while (typeof Plotly === 'undefined' || typeof Plotly.newPlot !== 'function') { await new Promise(r => setTimeout(r, 50)); } return true",
        )
        .await;
        plotly::bindings::new_plot(id, &plot).await;
    });
}

#[component]
pub fn Precursor(
    search_uuid: String,
    ms_run_name: String,
    spectrum_id: String,
    precursor_id: String,
) -> Element {
    let spectrum_id = urlencoding::decode(&spectrum_id).unwrap().to_string();
    let precursor_id = urlencoding::decode(&precursor_id).unwrap().to_string();

    let app_config = use_context::<Resource<Configuration>>();
    let search_uuid_clone = search_uuid.clone();
    let ms_run_name_clone = ms_run_name.clone();
    let spectrum_id_clone = spectrum_id.clone();

    let store = use_context::<PsmStore>();
    let psm_key = (
        search_uuid.clone(),
        ms_run_name.clone(),
        spectrum_id.clone(),
        precursor_id.clone(),
    );
    let precursor_url = format!(
        "/api/searches/{}/{}/{}/{}",
        search_uuid, ms_run_name, spectrum_id, precursor_id
    );

    let psm_key_resource = psm_key.clone();
    let precursor_url_resource = precursor_url.clone();
    let psms_resource = use_resource(move || {
        let url = format!("{}{}", maccoys_base_url(app_config), precursor_url_resource);
        let key = psm_key_resource.clone();
        // reading the budget re-runs the load when the user raises it
        let _ = store.budget_mb();
        async move { store.load(key, url).await }
    });

    let spectrum_peaks_feature = use_resource(move || {
        let url = format!(
            "{}/api/searches/{}/{}/{}/peaks",
            maccoys_base_url(app_config),
            search_uuid_clone,
            ms_run_name_clone,
            spectrum_id_clone
        );
        async move {
            reqwest::get(url)
                .await
                .unwrap()
                .json::<SpectrumPeaks>()
                .await
        }
    });

    rsx! {
        Breadcrumb {
            search_uuid: search_uuid.clone(),
            ms_run_name: ms_run_name.clone(),
            spectrum_id: spectrum_id.clone(),
            precursor_id: precursor_id.clone(),
        }

        h2 { "Precursor: {precursor_id}" }
        match &*spectrum_peaks_feature.read_unchecked() {
            Some(Ok(peaks)) => {
                let mz = peaks.get_mz().to_vec();
                let intensity = peaks.get_intensity().to_vec();

                rsx!{
                    div {
                        id: "spectrum-plot",
                        onmounted: move |_| {
                            let mut plot = Plot::new();
                            plot.add_trace(Bar::new(mz.clone(), intensity.clone()));
                            plot.set_layout(
                                Layout::new()
                                    .x_axis(Axis::new().title("m/z"))
                                    .y_axis(Axis::new().title("Intensity")),
                            );
                            #[cfg(target_arch = "wasm32")]
                            draw("spectrum-plot", plot);
                        },
                    }
                }
            },
            Some(Err(_))=> rsx! {
                p { "Failed to load spectrum" }
            },
            None => rsx! {
                p { "Loading spectrum..." }
            }
        }

        h3 { "PSMs" }
        match &*psms_resource.read_unchecked() {
            Some(PsmLoad::Ready(collection)) => rsx! {
                PsmTable {
                    key: "{precursor_url}",
                    collection: CollectionHandle(collection.clone()),
                    download_url: format!("{}{}/download", maccoys_base_url(app_config), precursor_url),
                }
            },
            Some(PsmLoad::TooLarge(too_large)) => {
                let required_mb = too_large.required_bytes.div_ceil(1024 * 1024);
                let total_rows = too_large.total_rows;
                let download_url = format!("{}{}/download", maccoys_base_url(app_config), precursor_url);
                rsx! {
                    p {
                        "The {total_rows} PSMs need about {required_mb} MB of memory, more than the current budget of {store.budget_mb()} MB."
                    }
                    BudgetInput { store, required_mb }
                    DownloadLinks { download_url }
                }
            },
            Some(PsmLoad::Error(err)) => rsx! {
                p { "Failed to load PSMs: {err}" }
            },
            None => rsx! {
                p { "Loading PSMs..." }
            },
        }
    }
}

/// Wraps the shared collection so it can be a component prop (compared by identity)
#[derive(Clone)]
struct CollectionHandle(Rc<PsmCollection>);

impl PartialEq for CollectionHandle {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }
}

/// Parses a filter input, empty or invalid input means "no bound"
fn parse_bound(value: &str) -> Option<f64> {
    value.trim().parse::<f64>().ok()
}

/// Returns the plot's `(rank in view, loop score)` points. If there are more than
/// [`MAX_PLOT_POINTS`], every outlier is kept and the rest is thinned out evenly.
fn plot_points(collection: &PsmCollection, view: &PsmView) -> (Vec<usize>, Vec<f64>) {
    let Some(loop_scores) = collection.get_columns().loop_score_col() else {
        return (Vec::new(), Vec::new());
    };
    let stride = view.len().div_ceil(MAX_PLOT_POINTS).max(1);
    view.indices()
        .iter()
        .enumerate()
        .filter_map(|(rank, &idx)| {
            let score = loop_scores[idx as usize];
            (rank % stride == 0 || score >= LOOP_OUTLIER_THRESHOLD).then_some((rank, score))
        })
        .unzip()
}

#[component]
fn BudgetInput(store: PsmStore, required_mb: usize) -> Element {
    let mut value = use_signal(|| required_mb.to_string());
    rsx! {
        div { class: "input-group mb-3", style: "max-width: 20rem",
            input {
                class: "form-control",
                r#type: "number",
                min: 1,
                value: "{value}",
                oninput: move |evt| value.set(evt.value()),
            }
            span { class: "input-group-text", "MB" }
            button {
                r#type: "button",
                class: "btn btn-primary",
                onclick: move |_| {
                    if let Ok(megabytes) = value().parse::<usize>() {
                        store.set_budget_mb(megabytes.max(1));
                    }
                },
                "Raise memory budget"
            }
        }
    }
}

#[component]
fn DownloadLinks(download_url: String) -> Element {
    rsx! {
        p {
            "Download all PSMs: "
            a { href: "{download_url}?format=parquet", "Parquet" }
            " | "
            a { href: "{download_url}?format=json", "JSON" }
        }
    }
}

#[component]
fn PsmTable(collection: CollectionHandle, download_url: String) -> Element {
    let collection = collection.0;
    let experimental_mass = collection.get_experimental_mass();

    let mut page = use_signal(|| 0usize);
    let mut page_size = use_signal(|| DEFAULT_PAGE_SIZE);
    let mut filter = use_signal(PsmFilter::default);
    let mut sort = use_signal(|| None::<(PsmColumn, bool)>);

    // The view only holds row indices, filtering/sorting never copies the columns.
    let view = use_hook({
        let collection = collection.clone();
        move || Rc::new(RefCell::new(PsmView::new(collection.get_columns())))
    });
    let counter = use_hook(|| Rc::new(Cell::new(0u64)));
    let generation = use_memo({
        let view = view.clone();
        let collection = collection.clone();
        move || {
            view.borrow_mut().update(
                collection.get_columns(),
                experimental_mass,
                &filter(),
                sort(),
            );
            counter.set(counter.get() + 1);
            counter.get()
        }
    });
    let generation = generation();

    let view = view.borrow();
    let total_rows = collection.len();
    let matching_rows = view.len();
    let current_page_size = page_size();
    let page_count = matching_rows.div_ceil(current_page_size).max(1);
    let current = page().min(page_count - 1);
    let rows = view.page(
        collection.get_columns(),
        experimental_mass,
        current,
        current_page_size,
    );
    let (x, y) = plot_points(&collection, &view);

    let columns = [
        ("Peptide", PsmColumn::Peptide),
        ("XCorr", PsmColumn::Xcorr),
        ("LoOP score", PsmColumn::LoopScore),
        ("MSAmanda", PsmColumn::Msamanda),
        ("Mass error", PsmColumn::MassError),
        ("Ions matched ratio", PsmColumn::IonsMatchedRatio),
    ];

    rsx! {
        p { class: "mt-2 mb-1",
            if matching_rows == total_rows {
                "{total_rows} PSMs in total"
            } else {
                "{matching_rows} of {total_rows} PSMs match the filter"
            }
        }
        DownloadLinks { download_url }

        div { class: "row mb-3",
            div { class: "col-12 col-md-3",
                label { class: "form-label", "Peptide contains" }
                input {
                    class: "form-control",
                    r#type: "text",
                    oninput: move |evt| {
                        filter.write().peptide_contains = evt.value();
                        page.set(0);
                    },
                }
            }
            for (label, column) in [
                ("XCorr min", PsmColumn::Xcorr),
                ("LoOP score min", PsmColumn::LoopScore),
                ("Mass error min", PsmColumn::MassError),
                ("Mass error max", PsmColumn::MassError),
                ("Ions matched ratio min", PsmColumn::IonsMatchedRatio),
            ] {
                div { class: "col-6 col-md-2",
                    label { class: "form-label", "{label}" }
                    input {
                        class: "form-control",
                        r#type: "number",
                        step: "any",
                        oninput: move |evt| {
                            let bound = parse_bound(&evt.value());
                            let mut filter = filter.write();
                            let range: &mut ColumnRange = match column {
                                PsmColumn::Xcorr => &mut filter.xcorr,
                                PsmColumn::LoopScore => &mut filter.loop_score,
                                PsmColumn::MassError => &mut filter.mass_error,
                                _ => &mut filter.ions_matched_ratio,
                            };
                            if label.ends_with("max") {
                                range.max = bound;
                            } else {
                                range.min = bound;
                            }
                            page.set(0);
                        },
                    }
                }
            }
            div { class: "col-6 col-md-1",
                label { class: "form-label", "Rows" }
                select {
                    class: "form-select",
                    value: "{current_page_size}",
                    onchange: move |evt| {
                        if let Ok(size) = evt.value().parse::<usize>() {
                            page_size.set(size);
                            page.set(0);
                        }
                    },
                    for size in PAGE_SIZES {
                        option { value: "{size}", selected: size == current_page_size, "{size}" }
                    }
                }
            }
        }

        if page_count > 1 {
            div { class: "row",
                div { class: "col-12 col-md-6 col-lg-3",
                    div { class: "input-group mb-3",
                        button {
                            r#type: "button",
                            class: "btn btn-primary",
                            disabled: current == 0,
                            onclick: move |_| page.set(0),
                            i { class: "fa fa-chevron-left" }
                            i { class: "fa fa-chevron-left" }
                        }
                        button {
                            r#type: "button",
                            class: "btn btn-primary",
                            disabled: current == 0,
                            onclick: move |_| page.set(current - 1),
                            i { class: "fa fa-chevron-left" }
                        }
                        input {
                            class: "form-control",
                            r#type: "number",
                            step: 1,
                            min: 1,
                            max: page_count,
                            value: current + 1,
                            oninput: move |evt| {
                                if let Ok(value) = evt.value().parse::<usize>() {
                                    if value > 0 {
                                        page.set(value.min(page_count) - 1);
                                    }
                                }
                            },
                        }
                        span { class: "input-group-text", "/ {page_count}" }
                        button {
                            r#type: "button",
                            class: "btn btn-primary",
                            disabled: current + 1 >= page_count,
                            onclick: move |_| page.set(current + 1),
                            i { class: "fa fa-chevron-right" }
                        }
                        button {
                            r#type: "button",
                            class: "btn btn-primary",
                            disabled: current + 1 >= page_count,
                            onclick: move |_| page.set(page_count - 1),
                            i { class: "fa fa-chevron-right" }
                            i { class: "fa fa-chevron-right" }
                        }
                    }
                }
            }
        }
        div {
            class: "dataframe",
            style: "grid-template-columns: repeat(6, auto)",
            for (header, column) in columns {
                div {
                    class: "dataframe-cell dataframe-head",
                    style: "cursor: pointer",
                    onclick: move |_| {
                        // first click: descending for scores, ascending for the peptide
                        let next = match sort() {
                            Some((sorted, ascending)) if sorted == column => Some((column, !ascending)),
                            _ => Some((column, column == PsmColumn::Peptide)),
                        };
                        sort.set(next);
                        page.set(0);
                    },
                    "{header}"
                    match sort() {
                        Some((sorted, true)) if sorted == column => " ▲",
                        Some((sorted, false)) if sorted == column => " ▼",
                        _ => "",
                    }
                }
            }
            for row in rows.iter() {
                div { class: "dataframe-cell", "{row.get_peptide()}" }
                div { class: "dataframe-cell", "{row.get_xcorr():.4}" }
                div { class: "dataframe-cell",
                    match row.get_loop_score() {
                        Some(score) => format!("{:.4}", score),
                        None => "-".to_string(),
                    }
                }
                div { class: "dataframe-cell", "{row.get_msamanda():.4}" }
                div { class: "dataframe-cell", "{row.get_mass_error():.4}" }
                div { class: "dataframe-cell", "{row.get_ions_matched_ratio():.4}" }
            }
        }
        // keyed by the view generation so the div is remounted (and redrawn) whenever
        // the filter or sort changes
        for (generation, x, y) in [(generation, x, y)] {
        div {
            key: "{generation}",
            id: "loop-plot",
            onmounted: move |_| {
                let mut plot = Plot::new();
                plot.add_trace(
                    Scatter::new(x.clone(), y.clone()).mode(Mode::Markers).name("PSMs"),
                );
                plot.set_layout(
                    Layout::new()
                        .x_axis(Axis::new().title("PSM (in table order)"))
                        .y_axis(Axis::new().title("LoOP score"))
                        .shapes(
                            vec![
                                Shape::new()
                                    .shape_type(ShapeType::Line)
                                    .x_ref("paper")
                                    .x0(0)
                                    .x1(1)
                                    .y_ref("y")
                                    .y0(LOOP_OUTLIER_THRESHOLD)
                                    .y1(LOOP_OUTLIER_THRESHOLD)
                                    .line(
                                        ShapeLine::new()
                                            .color("red")
                                            .width(2.0)
                                            .dash(DashType::Dash),
                                    ),
                            ],
                        ),
                );
                #[cfg(target_arch = "wasm32")]
                draw("loop-plot", plot);
            },
        }
        }
    }
}
