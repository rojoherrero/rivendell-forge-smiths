use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use async_nats::connection::State as NatsState;
use async_trait::async_trait;
use sqlx::PgPool;
use tokio::sync::{watch, Notify};
use tracing_subscriber::EnvFilter;

use rivendell_forge_smiths::adapter::http::router::{build_router, AppState};
use rivendell_forge_smiths::adapter::jwks::{JwksTokenVerifier, JwksVerifierConfig};
use rivendell_forge_smiths::adapter::nats::consumer::{
    run_identity_consumer, IdentityConsumerConfig,
};
use rivendell_forge_smiths::adapter::nats::dlq::{ensure_dlq_stream, NatsDeadLetterPublisher};
use rivendell_forge_smiths::adapter::nats::publisher::{ensure_smiths_stream, NatsEventPublisher};
use rivendell_forge_smiths::adapter::postgres::connect_and_migrate;
use rivendell_forge_smiths::adapter::postgres::outbox::{OutboxRelay, OutboxRelayConfig};
use rivendell_forge_smiths::adapter::postgres::unit_of_work::PostgresUnitOfWork;
use rivendell_forge_smiths::app::identity_sync::IdentitySyncService;
use rivendell_forge_smiths::app::smith_service::SmithService;
use rivendell_forge_smiths::config::{load_healthcheck_port, Config};
use rivendell_forge_smiths::domain::errors::DomainError;
use rivendell_forge_smiths::domain::ports::ReadinessChecker;
use rivendell_forge_smiths::logging::{DailyFileWriter, StdoutAndDailyFile};

struct DepsReadinessChecker {
    pool: PgPool,
    nats_client: async_nats::Client,
}

#[async_trait]
impl ReadinessChecker for DepsReadinessChecker {
    async fn check_ready(&self) -> Result<(), DomainError> {
        sqlx::query_scalar::<_, i32>("SELECT 1")
            .fetch_one(&self.pool)
            .await
            .map_err(|e| DomainError::Unavailable(format!("postgres unreachable: {e}")))?;

        if self.nats_client.connection_state() != NatsState::Connected {
            return Err(DomainError::Unavailable(
                "nats connection not ready".to_string(),
            ));
        }

        Ok(())
    }
}

async fn run_healthcheck(port: u16) -> i32 {
    let url = format!("http://127.0.0.1:{port}/healthz");
    run_healthcheck_url(&url).await
}

async fn run_healthcheck_url(url: &str) -> i32 {
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
    {
        Ok(c) => c,
        Err(_) => return 1,
    };

    match client.get(url).send().await {
        Ok(resp) if resp.status().is_success() => 0,
        _ => 1,
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if std::env::args().any(|arg| arg == "--healthcheck") {
        let port = match load_healthcheck_port() {
            Ok(p) => p,
            Err(err) => {
                eprintln!("load healthcheck port: {err:#}");
                std::process::exit(1);
            }
        };
        let code = run_healthcheck(port).await;
        std::process::exit(code);
    }

    let cfg = Config::load().context("load configuration")?;

    let default_directive = cfg.logging.tracing_filter_directive()?;
    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_directive));

    if let Some(log_dir) = cfg.logging.log_dir() {
        let daily_writer = DailyFileWriter::new(log_dir, "smiths")
            .with_context(|| format!("initialize daily file logger in {log_dir}"))?;
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .with_writer(StdoutAndDailyFile::new(daily_writer))
            .json()
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .json()
            .init();
    }

    tracing::info!(config = %cfg, "configuration loaded");

    let pool = connect_and_migrate(&cfg.database.url, cfg.database.max_connections)
        .await
        .context("connect postgres and run migrations")?;
    tracing::info!(
        max_connections = cfg.database.max_connections,
        "postgres connected and migrations applied"
    );

    let nats_client = async_nats::connect(&cfg.nats.url)
        .await
        .context("connect to NATS")?;
    let jetstream = async_nats::jetstream::new(nats_client.clone());
    ensure_smiths_stream(&jetstream, &cfg.nats.smiths_stream_name)
        .await
        .context("ensure FORGE_SMITHS JetStream stream")?;
    ensure_dlq_stream(&jetstream, &cfg.nats.dlq_stream_name)
        .await
        .context("ensure FORGE_DLQ JetStream stream")?;
    tracing::info!(
        stream = %cfg.nats.smiths_stream_name,
        dlq_stream = %cfg.nats.dlq_stream_name,
        "nats jetstream connected"
    );

    let jwks_verifier = Arc::new(
        JwksTokenVerifier::from_config(JwksVerifierConfig {
            jwks_url: cfg.auth.jwks_url.clone(),
            issuer: cfg.auth.issuer.clone(),
            audience: cfg.auth.audience.clone(),
            cache_ttl: cfg.auth.jwks_cache_ttl,
            min_refresh_interval: cfg.auth.jwks_min_refresh_interval,
            http_timeout: cfg.auth.jwks_http_timeout,
            jwt_leeway: cfg.auth.jwt_leeway,
        })
        .context("initialize JWKS token verifier")?,
    );

    if let Err(err) = jwks_verifier.refresh().await {
        tracing::warn!(
            url = %cfg.auth.jwks_url,
            error = %err,
            "initial JWKS fetch failed; will retry on demand"
        );
    } else {
        tracing::info!(url = %cfg.auth.jwks_url, "initial JWKS fetched");
    }

    let outbox_notify = Arc::new(Notify::new());
    let uow = Arc::new(PostgresUnitOfWork::with_outbox_notify(
        pool.clone(),
        outbox_notify.clone(),
    ));
    let publisher = Arc::new(NatsEventPublisher::new(jetstream.clone()));
    let dlq_publisher = Arc::new(NatsDeadLetterPublisher::new(jetstream.clone(), "smiths"));
    let smith_service = Arc::new(SmithService::new(uow.clone()));
    let sync_service = Arc::new(IdentitySyncService::new(uow));
    let readiness = Arc::new(DepsReadinessChecker {
        pool: pool.clone(),
        nats_client,
    });

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let outbox_relay = OutboxRelay::new(
        pool,
        publisher,
        outbox_notify,
        OutboxRelayConfig {
            poll_interval: cfg.outbox.poll_interval,
            batch_size: cfg.outbox.batch_size,
            publish_timeout: cfg.outbox.publish_timeout,
            base_backoff: cfg.outbox.base_backoff,
            max_backoff: cfg.outbox.max_backoff,
        },
    );
    let relay_handle = tokio::spawn(outbox_relay.run(shutdown_rx.clone()));

    let consumer_handle = tokio::spawn(run_identity_consumer(
        jetstream,
        IdentityConsumerConfig {
            stream_name: cfg.nats.identity_stream_name.clone(),
            consumer_name: cfg.nats.consumer_name.clone(),
            max_deliver: cfg.nats.max_deliver,
            nak_delay: cfg.nats.nak_delay,
        },
        sync_service,
        dlq_publisher,
        shutdown_rx,
    ));

    let app = build_router(AppState {
        smith_service,
        token_verifier: jwks_verifier,
        readiness,
    });

    let addr = SocketAddr::from(([0, 0, 0, 0], cfg.server.port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind http listener on {addr}"))?;
    tracing::info!(%addr, "http server listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(shutdown_tx))
        .await
        .context("http server error")?;

    let drain_result = tokio::time::timeout(cfg.server.shutdown_timeout, async {
        let _ = consumer_handle.await;
        let _ = relay_handle.await;
    })
    .await;
    if drain_result.is_err() {
        tracing::warn!(
            timeout = ?cfg.server.shutdown_timeout,
            "background tasks did not finish before shutdown_timeout"
        );
    }

    tracing::info!("smiths service shut down cleanly");
    Ok(())
}

async fn shutdown_signal(shutdown_tx: watch::Sender<bool>) {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sigterm.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    tracing::info!("shutdown signal received");
    let _ = shutdown_tx.send(true);
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;
    use axum::routing::get;
    use axum::Router;
    use tokio::net::TcpListener;

    use super::{run_healthcheck, run_healthcheck_url};

    #[tokio::test]
    async fn healthcheck_url_reports_ok_error_and_unreachable() {
        let app = Router::new()
            .route("/healthz", get(|| async { StatusCode::OK }))
            .route("/ok", get(|| async { StatusCode::OK }))
            .route("/fail", get(|| async { StatusCode::INTERNAL_SERVER_ERROR }));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        assert_eq!(run_healthcheck(addr.port()).await, 0);
        assert_eq!(run_healthcheck_url(&format!("http://{addr}/ok")).await, 0);
        assert_eq!(run_healthcheck_url(&format!("http://{addr}/fail")).await, 1);
        assert_eq!(run_healthcheck_url("http://127.0.0.1:1/healthz").await, 1);
    }
}
