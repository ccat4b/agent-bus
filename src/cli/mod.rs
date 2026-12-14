use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::time::Duration;

use clap::{Parser, Subcommand};

use crate::config::{default_db_path, now_ms, DEFAULT_BIND, DEFAULT_MAX_HOPS};
use crate::error::{BusError, BusResult};
use crate::hub::{router, HubState};
use crate::store::Store;

#[derive(Debug, Parser)]
#[command(
    name = "abus-hub",
    version,
    about = "Lightweight Unix-philosophy message bus hub for heterogeneous AI coding agents"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the HTTP/SSE/MCP hub server and client distributor
    Serve {
        #[arg(long, env = "ABUS_BIND", default_value = DEFAULT_BIND)]
        bind: SocketAddr,

        #[arg(long, env = "ABUS_DB")]
        db: Option<PathBuf>,

        #[arg(long, env = "ABUS_MAX_HOPS", default_value_t = DEFAULT_MAX_HOPS)]
        max_hops: i64,
    },

    /// Prune old messages and artifacts from the local SQLite database
    Prune {
        #[arg(long, env = "ABUS_DB")]
        db: Option<PathBuf>,

        /// Delete records older than this many hours
        #[arg(long, default_value_t = 168)]
        older_than_hours: u64,

        /// Also delete unacknowledged (queued) messages older than the cutoff
        #[arg(long)]
        include_queued: bool,

        /// Output JSON summary
        #[arg(long)]
        json: bool,
    },

    /// Probe a running hub's /health endpoint (used by container HEALTHCHECK)
    Healthcheck {
        #[arg(long, env = "ABUS_BIND", default_value = DEFAULT_BIND)]
        addr: SocketAddr,
    },
}

pub async fn run() -> BusResult<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Serve { bind, db, max_hops } => {
            let db_path = db.unwrap_or_else(default_db_path);
            let store = Store::open(&db_path, max_hops)?;
            let state = HubState::new(store);
            let reaper = state.spawn_reaper();
            let app = router(state);

            let listener = tokio::net::TcpListener::bind(bind).await?;
            let actual_addr = listener.local_addr()?;
            tracing::info!(
                bind = %actual_addr,
                db = %db_path.display(),
                max_hops,
                bootstrap_url = %format!("http://{actual_addr}/"),
                "abus-hub listening"
            );

            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown_signal())
                .await?;
            reaper.abort();
            tracing::info!("abus-hub shut down cleanly");
            Ok(())
        }
        Command::Prune {
            db,
            older_than_hours,
            include_queued,
            json,
        } => {
            let db_path = db.unwrap_or_else(default_db_path);
            let store = Store::open(&db_path, DEFAULT_MAX_HOPS)?;
            let cutoff_ms = now_ms().saturating_sub((older_than_hours as i64) * 3_600_000);
            let stats = store.prune_before(cutoff_ms, include_queued)?;
            let mut out = std::io::stdout().lock();
            if json {
                writeln!(out, "{}", serde_json::to_string(&stats)?)?;
            } else {
                writeln!(
                    out,
                    "Pruned {} message(s) and {} artifact(s).",
                    stats.deleted_messages, stats.deleted_artifacts
                )?;
            }
            out.flush()?;
            Ok(())
        }
        Command::Healthcheck { addr } => {
            let target = if addr.ip().is_unspecified() {
                SocketAddr::from(([127, 0, 0, 1], addr.port()))
            } else {
                addr
            };
            let mut stream = TcpStream::connect_timeout(&target, Duration::from_secs(3))
                .map_err(|e| BusError::Internal(format!("healthcheck connect failed: {e}")))?;
            stream.set_read_timeout(Some(Duration::from_secs(3)))?;
            stream.set_write_timeout(Some(Duration::from_secs(3)))?;
            write!(
                stream,
                "GET /health HTTP/1.1\r\nHost: {target}\r\nConnection: close\r\n\r\n"
            )?;
            stream.flush()?;
            let mut resp = String::new();
            stream.read_to_string(&mut resp)?;
            let first_line = resp.lines().next().unwrap_or("");
            if !first_line.contains("200") || !resp.contains("\"db_ok\":true") {
                return Err(BusError::Internal(format!(
                    "unhealthy response from {target}: {first_line}"
                )));
            }
            Ok(())
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
