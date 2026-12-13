use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use async_nats::connection::State as NatsState;
use async_trait::async_trait;
use sqlx::PgPool;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

use rivendell_forge_smiths::adapter::http::router::{build_router, AppState};
use rivendell_forge_smiths::adapter::jwks::JwksTokenVerifier;
use rivendell_forge_smiths::adapter::nats::consumer::run_identity_consumer;
use rivendell_forge_smiths::adapter::nats::publisher::{ensure_smiths_stream, NatsEventPublisher};
use rivendell_forge_smiths::adapter::postgres::connect_and_migrate;
use rivendell_forge_smiths::adapter::postgres::uow::PostgresUnitOfWork;
use rivendell_forge_smiths::app::identity_sync::IdentitySyncService;
use rivendell_forge_smiths::app::smith_service::SmithService;
use rivendell_forge_smiths::config::Config;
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
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
    {
        Ok(c) => c,
        Err(_) => return 1,
    };

    match client.get(&url).send().await {
        Ok(resp) if resp.status().is_success() => 0,
        _ => 1,
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cfg = Config::from_env();

    if std::env::args().any(|arg| arg == "--healthcheck") {
        let code = run_healthcheck(cfg.port).await;
        std::process::exit(code);
    }

    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,rivendell_forge_smiths=info"));

    if let Some(log_dir) = &cfg.log_dir {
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

    let pool = connect_and_migrate(&cfg.database_url)
        .await
        .context("connect postgres and run migrations")?;
    tracing::info!("postgres connected and migrations applied");

    let nats_client = async_nats::connect(&cfg.nats_url)
        .await
        .context("connect to NATS")?;
    let jetstream = async_nats::jetstream::new(nats_client.clone());
    ensure_smiths_stream(&jetstream, &cfg.smiths_stream_name)
        .await
        .context("ensure FORGE_SMITHS JetStream stream")?;
    tracing::info!(stream = %cfg.smiths_stream_name, "nats jetstream connected");

    let jwks_verifier = Arc::new(
        JwksTokenVerifier::new(
            cfg.identity_jwks_url.clone(),
            cfg.jwt_issuer.clone(),
            cfg.jwt_audience.clone(),
            cfg.jwks_cache_ttl,
            cfg.jwks_min_refresh_interval,
        )
        .context("initialize JWKS token verifier")?,
    );

    if let Err(err) = jwks_verifier.refresh().await {
        tracing::warn!(
            url = %cfg.identity_jwks_url,
            error = %err,
            "initial JWKS fetch failed; will retry on demand"
        );
    } else {
        tracing::info!(url = %cfg.identity_jwks_url, "initial JWKS fetched");
    }

    let uow = Arc::new(PostgresUnitOfWork::new(pool.clone()));
    let publisher = Arc::new(NatsEventPublisher::new(jetstream.clone()));
    let smith_service = Arc::new(SmithService::new(uow.clone(), publisher.clone()));
    let sync_service = Arc::new(IdentitySyncService::new(uow, publisher));
    let readiness = Arc::new(DepsReadinessChecker { pool, nats_client });

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let consumer_handle = tokio::spawn(run_identity_consumer(
        jetstream,
        cfg.identity_stream_name.clone(),
        cfg.consumer_name.clone(),
        sync_service,
        shutdown_rx,
    ));

    let app = build_router(AppState {
        smith_service,
        token_verifier: jwks_verifier,
        readiness,
    });

    let addr = SocketAddr::from(([0, 0, 0, 0], cfg.port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind http listener on {addr}"))?;
    tracing::info!(%addr, "http server listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(shutdown_tx))
        .await
        .context("http server error")?;

    let _ = consumer_handle.await;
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
