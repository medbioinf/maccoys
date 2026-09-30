use std::{future::Future, net::SocketAddr, path::PathBuf, pin::Pin, sync::Arc};

use anyhow::Result;
use axum::{extract::DefaultBodyLimit, routing::get, Router};
use http::Method;
use tower_http::{
    compression::CompressionLayer,
    cors::{Any, CorsLayer},
};

use crate::web::results_api::{results_controller::MAX_SIZE_HEADER, ResultController};

/// Loki tracing label value for the results api server
///
static LOKI_TRACING_LABEL_VALUE: &str = "results_api_server";

pub struct Server;

impl Server {
    /// Starts a http service to submit and monitor searches
    /// and monitor the progress of the searches.
    ///
    /// # Arguments
    /// * `socket` - The socket address to bind the server to
    /// * `result_dir` - Directory to store the results
    ///
    pub async fn start(
        socket: SocketAddr,
        result_dir: PathBuf,
        shutdown_signal: Pin<Box<dyn Future<Output = ()> + Send + 'static>>,
    ) -> Result<()> {
        let result_dir = Arc::new(result_dir);

        // Add CORS layer
        let cors = CorsLayer::new()
            .allow_methods([Method::GET, Method::POST])
            .allow_headers(vec![
                http::header::ACCEPT,
                http::header::CONTENT_TYPE,
                http::header::HeaderName::from_static(MAX_SIZE_HEADER),
            ])
            .allow_origin(Any);

        // Build our application with route
        let app = Router::new()
            .route("/api/searches/:uuid", get(ResultController::show_search))
            .route(
                "/api/searches/:uuid/score_hits",
                get(ResultController::score_hits),
            )
            .route(
                "/api/searches/:uuid/:ms_run",
                get(ResultController::show_ms_run),
            )
            .route(
                "/api/searches/:uuid/:ms_run/:spectrum_id",
                get(ResultController::show_spectrum),
            )
            .route(
                "/api/searches/:uuid/:ms_run/:spectrum_id/peaks",
                get(ResultController::show_spectrum_peaks),
            )
            .route(
                "/api/searches/:uuid/:ms_run/:spectrum_id/:precursor",
                get(ResultController::show_precursor),
            )
            .route(
                "/api/searches/:uuid/:ms_run/:spectrum_id/:precursor/download",
                get(ResultController::download_precursor),
            )
            .layer(DefaultBodyLimit::disable())
            .layer(CompressionLayer::new())
            .layer(cors)
            .with_state(result_dir);

        let listener = tokio::net::TcpListener::bind(socket).await?;
        tracing::info!(
            "Ready for connections, listening on {}:{}",
            socket.ip(),
            socket.port()
        );
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown_signal)
            .await
            .unwrap();

        Ok(())
    }

    pub fn loki_tracing_label_value() -> &'static str {
        LOKI_TRACING_LABEL_VALUE
    }
}
