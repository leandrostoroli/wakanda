use std::sync::Arc;

use anyhow::Result;
use tokio::net::TcpListener;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use wakanda_core::config::RuntimeBackend;
use wakanda_core::{InactivityMonitor, SandboxRuntime, ServerConfig, SessionManager};
use wakanda_docker::DockerRuntime;
use wakanda_firecracker::FirecrackerRuntime;

mod grpc;
mod rest;
mod state;
mod ws;

use grpc::{ExecServiceImpl, ExecServiceServer, GrpcState, SandboxServiceImpl, SandboxServiceServer};
use state::AppState;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "wakanda_api=debug,wakanda_core=debug,wakanda_docker=debug,tower_http=debug".into()),
        )
        .init();

    // Load .env file if present (does not override existing env vars).
    dotenvy::dotenv().ok();

    let config = ServerConfig::from_env();

    tracing::info!("Wakanda sandbox orchestrator starting");
    tracing::info!(backend = ?config.runtime.backend, "Runtime backend");

    let runtime: Arc<dyn SandboxRuntime> = match config.runtime.backend {
        RuntimeBackend::Docker => {
            let rt = DockerRuntime::new()?;
            Arc::new(rt)
        }
        RuntimeBackend::Firecracker => {
            tracing::info!(
                firecracker_bin = %config.runtime.firecracker.firecracker_bin.display(),
                kernel = %config.runtime.firecracker.kernel_path.display(),
                "Firecracker runtime selected"
            );
            Arc::new(FirecrackerRuntime::new(config.runtime.firecracker.clone()))
        }
    };
    let session_manager = Arc::new(SessionManager::new(runtime));

    // Start the inactivity monitor (checks every 30s, sessions have per-session TTLs).
    let mut inactivity_monitor = InactivityMonitor::new(
        session_manager.clone(),
        std::time::Duration::from_secs(30),
    );
    inactivity_monitor.start();

    // REST server
    let rest_state = AppState {
        session_manager: session_manager.clone(),
    };

    let rest_app = axum::Router::new()
        .route("/health", axum::routing::get(health))
        .merge(rest::router())
        .merge(ws::router())
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive())
        .with_state(rest_state);

    let rest_addr = config.listen_addr;
    let rest_listener = TcpListener::bind(rest_addr).await?;
    tracing::info!("REST API listening on {rest_addr}");

    // gRPC server
    let grpc_state = Arc::new(GrpcState {
        session_manager: session_manager.clone(),
    });

    let grpc_addr = config.grpc_addr;
    tracing::info!("gRPC API listening on {grpc_addr}");

    let grpc_server = tonic::transport::Server::builder()
        .add_service(SandboxServiceServer::new(SandboxServiceImpl {
            state: grpc_state.clone(),
        }))
        .add_service(ExecServiceServer::new(ExecServiceImpl {
            state: grpc_state,
        }))
        .serve(grpc_addr);

    // Run both servers concurrently.
    tokio::try_join!(
        async { axum::serve(rest_listener, rest_app).await.map_err(anyhow::Error::from) },
        async { grpc_server.await.map_err(anyhow::Error::from) },
    )?;

    Ok(())
}

async fn health() -> &'static str {
    "ok"
}
