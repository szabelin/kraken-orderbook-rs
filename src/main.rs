//! Kraken BTC/USD Orderbook — WebSocket v2 L2 with pricing ladder.

mod error;
mod kraken;
mod orderbook;

use actix_web::{web, App, HttpRequest, HttpResponse, HttpServer, Responder};
use serde::Serialize;
use std::sync::Arc;
use tracing::info;
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

use kraken::KrakenWsExchange;

const SERVER_HOST: &str = "0.0.0.0";
const SERVER_PORT: u16 = 9090;

#[derive(Serialize)]
struct ErrorResponse {
    error: String,
}

#[derive(Serialize)]
struct StatusResponse {
    state: String,
    timestamp: String,
}

async fn index(_req: HttpRequest) -> impl Responder {
    HttpResponse::Ok()
        .content_type("text/html; charset=utf-8")
        .body(include_str!("../static/index.html"))
}

async fn health() -> impl Responder {
    HttpResponse::Ok().json(serde_json::json!({"status": "ok"}))
}

async fn get_orderbook(
    state: web::Data<Arc<KrakenWsExchange>>,
    query: web::Query<DepthQuery>,
) -> impl Responder {
    let depth = query.depth.unwrap_or(15).clamp(1, 50);
    match state.get_orderbook(depth).await {
        Ok(ob) => HttpResponse::Ok().json(ob),
        Err(e) => HttpResponse::ServiceUnavailable().json(ErrorResponse { error: e.to_string() }),
    }
}

async fn get_status(state: web::Data<Arc<KrakenWsExchange>>) -> impl Responder {
    HttpResponse::Ok().json(StatusResponse {
        state: state.sync_state_label().to_string(),
        timestamp: chrono::Utc::now().to_rfc3339(),
    })
}

#[derive(serde::Deserialize)]
struct DepthQuery {
    depth: Option<usize>,
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    init_logging();
    info!("Starting Kraken WS Orderbook Demo...");

    let ws = KrakenWsExchange::new()
        .await
        .expect("Failed to create Kraken WS client");
    info!("Kraken WebSocket client started");

    let app_state = Arc::new(ws);

    info!("Server: http://localhost:{}", SERVER_PORT);

    HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(app_state.clone()))
            .route("/", web::get().to(index))
            .route("/health", web::get().to(health))
            .route("/api/orderbook", web::get().to(get_orderbook))
            .route("/api/status", web::get().to(get_status))
    })
    .bind((SERVER_HOST, SERVER_PORT))?
    .run()
    .await
}

fn init_logging() {
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,kraken_rest_ws=debug"));

    std::fs::create_dir_all("logs").ok();
    let file_appender = tracing_appender::rolling::never("logs", "kraken.log");
    let (file_writer, _guard) = tracing_appender::non_blocking(file_appender);

    // Leak the guard so the file writer lives for the entire process
    std::mem::forget(_guard);

    tracing_subscriber::registry()
        .with(env_filter)
        .with(fmt::layer().with_target(true))
        .with(fmt::layer().with_target(false).with_ansi(false).with_writer(file_writer))
        .init();
}
