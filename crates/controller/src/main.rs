mod api;
mod config;
mod detect;
mod etcd;
mod leader;
mod plan;
mod reconciler;
mod replace;
mod store;
mod stuck;

use api::AppState;
use config::Config;
use tracing::{error, info, warn};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cfg = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            error!("invalid configuration: {e}");
            std::process::exit(2);
        }
    };
    info!(
        endpoints = ?cfg.etcd_endpoints,
        listen = %cfg.listen_addr,
        ports = ?cfg.port_range,
        id = %cfg.controller_id,
        replace_after = ?cfg.replace_after,
        "starting controller"
    );

    let client = match etcd::connect(&cfg.etcd_endpoints).await {
        Ok(c) => c,
        Err(e) => {
            error!("could not connect to etcd: {e}");
            std::process::exit(1);
        }
    };
    info!("connected to etcd");

    // The API runs on every controller. Only the leader reconciles.
    let (leadership, resigner) = leader::spawn(client.clone(), cfg.controller_id.clone());
    tokio::spawn(reconciler::run(
        client.clone(),
        cfg.port_range.clone(),
        leadership,
        cfg.failover_warn_after,
        cfg.replace_after,
    ));

    let listener = match tokio::net::TcpListener::bind(cfg.listen_addr).await {
        Ok(l) => l,
        Err(e) => {
            error!("could not bind {}: {e}", cfg.listen_addr);
            std::process::exit(1);
        }
    };
    info!("HTTP API listening on {}", cfg.listen_addr);
    let app = api::router(AppState { etcd: client });

    // On SIGTERM or SIGINT: resign leadership first, so the other controller can take over
    // at once, then let the HTTP server finish its open requests and exit.
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = std::future::IntoFuture::into_future(
        axum::serve(listener, app).with_graceful_shutdown(async {
            let _ = stop_rx.await;
        }),
    );
    tokio::pin!(server);
    tokio::select! {
        result = &mut server => {
            if let Err(e) = result {
                error!("server error: {e}");
                std::process::exit(1);
            }
            return;
        }
        _ = shutdown_signal() => info!("shutting down"),
    }
    resigner.resign().await;
    let _ = stop_tx.send(());
    // A client holding a connection open must not keep us from exiting.
    if tokio::time::timeout(std::time::Duration::from_secs(5), server)
        .await
        .is_err()
    {
        warn!("open connections did not finish in 5 s; exiting anyway");
    }
}

/// Resolves on SIGTERM (what `docker stop` sends) or SIGINT (Ctrl-C).
async fn shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    let (Ok(mut term), Ok(mut int)) = (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) else {
        // Without handlers there is nothing to wait for. Never resolve, as before.
        std::future::pending::<()>().await;
        return;
    };
    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
    }
}
