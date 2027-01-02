//! DockDoe — a single-binary Docker host monitor with an embedded web UI.

// Pedantic lints we deliberately accept project-wide:
// - cast_precision_loss: metric math converts byte/nanosecond counters to f64
//   for percentages and human-readable sizes; f64 precision is far more than
//   enough at these magnitudes and the values are display-only.
// - doc_markdown: "DockDoe" is the product name in prose, not a code item.
#![allow(clippy::cast_precision_loss, clippy::doc_markdown)]

mod auth;
mod collector;
mod config;
mod docker;
mod federation;
mod model;
mod notify;
mod stops;
mod store;
mod trend;
mod web;

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use clap::builder::RangedU64ValueParser;
use futures_util::FutureExt;
use tokio::task::JoinSet;
use tracing::info;
use tracing_subscriber::EnvFilter;

use crate::collector::Config;
use crate::docker::{DockerClient, DockerHandle};
use crate::notify::Notifier;
use crate::stops::Stops;
use crate::store::Store;

/// DockDoe — a single-binary Docker host monitor with an embedded web UI.
///
/// Every option can also be set via its `DOCKDOE_*` environment variable; the
/// command-line flag wins when both are given.
#[derive(Parser)]
#[command(name = "dockdoe", version, about, long_about = None)]
struct Cli {
    /// Path to a `config.toml` listing the Docker hosts to monitor (and,
    /// optionally, the global options below). Without it, DockDoe monitors a
    /// single local host configured from these flags/environment variables.
    #[arg(long, env = "DOCKDOE_CONFIG")]
    config: Option<PathBuf>,

    /// Address the web UI binds to. Use 0.0.0.0:8080 to expose it on the network.
    #[arg(long, env = "DOCKDOE_BIND", default_value = "127.0.0.1:8080")]
    bind: String,

    /// Path to the SQLite database file.
    #[arg(long, env = "DOCKDOE_DB_PATH", default_value = "dockdoe.sqlite")]
    db_path: PathBuf,

    /// Seconds between metric samples.
    // Zero would panic in `tokio::time::interval`, inside the spawned collector
    // task, and end it silently while the web UI keeps running.
    #[arg(long, env = "DOCKDOE_INTERVAL_SECS",
          default_value_t = NonZeroU64::new(3).unwrap(),
          value_parser = RangedU64ValueParser::<NonZeroU64>::new().range(1..))]
    interval_secs: NonZeroU64,

    /// How long raw samples are kept, in seconds ("point A").
    #[arg(long, env = "DOCKDOE_RAW_RETENTION_SECS", default_value_t = 3600)]
    raw_retention_secs: u64,

    /// Trend rollup window (min/max/median per bucket), in seconds.
    #[arg(long, env = "DOCKDOE_TREND_BUCKET_SECS", default_value_t = 60)]
    trend_bucket_secs: u64,

    /// How long trend rollups are kept, in seconds (default 30 days).
    #[arg(long, env = "DOCKDOE_TREND_RETENTION_SECS", default_value_t = 30 * 24 * 3600)]
    trend_retention_secs: u64,

    /// How often to run retention pruning, in seconds (default 1 hour). Pruning
    /// is batched onto this slower cadence rather than running every sample —
    /// nothing ages out of an hours/days retention between two samples.
    #[arg(long, env = "DOCKDOE_PRUNE_INTERVAL_SECS", default_value_t = 3600)]
    prune_interval_secs: u64,

    /// Hostnames the web UI may be addressed as, comma-separated (e.g.
    /// "dockhost.lan"). When set, requests whose Host header matches neither
    /// this list nor a localhost form are rejected — a guard against DNS
    /// rebinding. Unset disables the check.
    #[arg(long, env = "DOCKDOE_ALLOWED_HOSTS", value_delimiter = ',')]
    allowed_hosts: Vec<String>,

    /// Apprise endpoint to POST container state-change notifications to, e.g.
    /// "https://apprise.example/notify/<key>". Unset disables notifications
    /// entirely. The target services are configured in Apprise, not here.
    #[arg(long, env = "DOCKDOE_APPRISE_URL")]
    apprise_url: Option<String>,

    /// How long a container's new state must persist before it is notified
    /// about, in seconds. Swallows flapping (restart loops, brief blips).
    #[arg(long, env = "DOCKDOE_NOTIFY_DELAY", default_value_t = 30)]
    notify_delay_secs: u64,

    /// Username for the web UI login. Set together with `--auth-password` to
    /// require authentication; leave both unset to keep the UI open.
    #[arg(long, env = "DOCKDOE_AUTH_USER")]
    auth_user: Option<String>,

    /// Password for the web UI login (see `--auth-user`).
    #[arg(long, env = "DOCKDOE_AUTH_PASSWORD")]
    auth_password: Option<String>,

    /// Mark the session cookie `Secure` (sent only over HTTPS). Leave off for
    /// plain-http access on a LAN; turn on when serving behind a TLS proxy.
    #[arg(long, env = "DOCKDOE_COOKIE_SECURE", default_value_t = false)]
    cookie_secure: bool,

    /// Shared-secret token for machine clients (a federation hub). Presented
    /// as `Authorization: Bearer <token>`, it grants the same access as a
    /// login session. Unset disables token access.
    #[arg(long, env = "DOCKDOE_API_TOKEN")]
    api_token: Option<String>,

    /// Host the published container ports are reachable at, used for the port
    /// pills' links. Unset: link to the host the browser uses (right when
    /// browsing DockDoe directly on the Docker host). Set to an IP/hostname when
    /// a reverse proxy serves the UI but the ports live elsewhere. Set to "off"
    /// to render ports as plain pills with no links (proxy-only setups).
    #[arg(long, env = "DOCKDOE_PORT_HOST")]
    port_host: Option<String>,

    /// Radius scale of the dashboard overview's CPU disc. `log` spreads the
    /// low end so even light activity shows; `linear` keeps an idle fleet
    /// visually quiet at the cost of a near-empty disc.
    #[arg(long, env = "DOCKDOE_OVERVIEW_CPU_SCALE", value_enum,
          default_value_t = config::ScaleMode::Log)]
    overview_cpu_scale: config::ScaleMode,

    /// Radius scale of the dashboard overview's memory disc. With `log`,
    /// equal relative growth moves a sector equally far — a leak looks the
    /// same whether it doubles 100 MiB or 4 GiB.
    #[arg(long, env = "DOCKDOE_OVERVIEW_MEM_SCALE", value_enum,
          default_value_t = config::ScaleMode::Log)]
    overview_mem_scale: config::ScaleMode,

    /// Memory value at the overview disc's rim, e.g. "64G" or "512M"
    /// (binary units; plain numbers are bytes).
    #[arg(long, env = "DOCKDOE_OVERVIEW_MEM_CAP", default_value = "64G",
          value_parser = config::parse_size)]
    overview_mem_cap: u64,

    /// Tracing filter, e.g. "info" or "dockdoe=debug".
    #[arg(long, env = "DOCKDOE_LOG", default_value = "info")]
    log: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let cfg = config::load(cli.config.as_deref(), &cli)?;
    init_tracing(&cfg.log);

    let store = Store::open(&cfg.db_path)
        .with_context(|| format!("opening store at {}", cfg.db_path.display()))?;
    info!(db = %cfg.db_path.display(), "store ready");

    // The chart seed window matches raw retention — that's how much history we
    // can show before the live stream takes over.
    let seed_window = Duration::from_secs(cfg.raw_retention_secs);

    let allowed_hosts = web::normalize_allowed_hosts(&cfg.allowed_hosts);
    if !allowed_hosts.is_empty() {
        info!(hosts = ?allowed_hosts, "Host allowlist enabled (plus localhost forms)");
    }

    let auth = build_auth(&cfg, &store)?;

    let api_token = cfg.api_token.clone().map(auth::ApiToken::new);
    if api_token.is_some() {
        info!("API token access enabled");
    }

    if cfg.apprise_url.is_some() {
        info!(
            delay_secs = cfg.notify_delay_secs,
            "Apprise notifications enabled"
        );
    }

    // Connect each configured host, start its collector, and assemble the
    // per-host runtime the web layer serves.
    let mut hosts = HashMap::with_capacity(cfg.hosts.len());
    let mut host_order = Vec::with_capacity(cfg.hosts.len());
    let mut tasks = JoinSet::new();
    for host_cfg in &cfg.hosts {
        let name = &host_cfg.name;
        let runtime = if host_cfg.is_node() {
            spawn_federated_host(&cfg, host_cfg, &mut tasks)
        } else {
            spawn_docker_host(&cfg, host_cfg, &store, &mut tasks)
        }
        .with_context(|| format!("setting up host {name:?}"))?;
        hosts.insert(name.clone(), runtime);
        host_order.push(name.clone());
    }
    info!(hosts = ?host_order, "monitoring hosts");

    let app = web::router(web::AppState {
        hosts: Arc::new(hosts),
        host_order: host_order.into(),
        store,
        seed_window,
        allowed_hosts,
        auth,
        api_token,
        overview: cfg.overview,
    });
    let listener = tokio::net::TcpListener::bind(&cfg.bind)
        .await
        .with_context(|| format!("binding to {}", cfg.bind))?;
    info!(bind = %cfg.bind, "DockDoe listening");

    // Stop on SIGTERM (what `docker stop` sends) or SIGINT (Ctrl-C). Without a
    // handler this matters most in a container: as PID 1 the process gets no
    // default action for these signals, so SIGTERM is ignored and Docker falls
    // back to SIGKILL after its grace period (~10 s). We exit on the signal
    // instead of draining connections — the long-lived SSE streams would never
    // close on their own, and a monitoring UI has nothing to flush (the next
    // collector cycle is abandoned; SQLite's rollback journal keeps the file
    // consistent). Browsers simply reconnect on the next start.
    tokio::select! {
        result = axum::serve(listener, app) => {
            result.context("running the web server")?;
        }
        () = shutdown_signal() => {
            info!("shutdown signal received; exiting");
        }
        // Going on would mean to show the last values of that host forever. With
        // an exit the restart policy of the container takes over.
        Some(ended) = tasks.join_next() => {
            let what = ended.context("waiting for the background tasks")?;
            anyhow::bail!(
                "the {what} crashed, see the panic message above; start DockDoe again, \
                 and report the message if this happens repeatedly"
            );
        }
    }
    Ok(())
}

/// Spawn a task that is meant to run as long as DockDoe does. When it ends, which
/// takes a panic, `tasks` yields `what` it was.
fn spawn_watched(
    tasks: &mut JoinSet<String>,
    what: String,
    task: impl Future<Output = ()> + Send + 'static,
) {
    tasks.spawn(async move {
        // The panic hook has already printed the message. The process exits, so
        // nobody gets to see state the panic left behind.
        let _ = AssertUnwindSafe(task).catch_unwind().await;
        what
    });
}

/// The collector settings for one host. The sampling interval is per host: an
/// explicit `interval_secs` wins, else a local endpoint uses the global
/// default and a remote one the slower remote default (polling over the
/// network is costly); retention and trend settings are global.
fn collector_config(cfg: &config::AppConfig, host_cfg: &config::HostConfig) -> Config {
    Config {
        interval: Duration::from_secs(host_cfg.effective_interval_secs(cfg.interval_secs).get()),
        raw_retention: Duration::from_secs(cfg.raw_retention_secs),
        trend_bucket_secs: cfg.trend_bucket_secs,
        trend_retention: Duration::from_secs(cfg.trend_retention_secs),
        prune_interval: Duration::from_secs(cfg.prune_interval_secs),
    }
}

/// Build the runtime for a host whose Docker daemon we talk to ourselves, and
/// spawn its collector and event listener.
fn spawn_docker_host(
    cfg: &config::AppConfig,
    host_cfg: &config::HostConfig,
    store: &Store,
    tasks: &mut JoinSet<String>,
) -> Result<web::HostRuntime> {
    let name = &host_cfg.name;
    let stops = Stops::load(name.clone(), store.clone()).context("loading recorded stops")?;
    let docker = DockerClient::connect_from(host_cfg, stops.clone())?;
    let docker_handle = DockerHandle::connect_from(host_cfg)?;
    spawn_watched(
        tasks,
        format!("event listener of host {name:?}"),
        stops::listen(docker_handle.clone(), stops),
    );

    let shared = Arc::new(RwLock::new(None));
    // One notifier per host: its own state tracker, and the host's name stamped
    // onto every alert it sends.
    let notifier = cfg.apprise_url.as_ref().map(|url| {
        Notifier::new(
            name.clone(),
            url.clone(),
            Duration::from_secs(cfg.notify_delay_secs),
        )
    });
    spawn_watched(
        tasks,
        format!("collector of host {name:?}"),
        collector::run(
            name.clone(),
            docker,
            store.clone(),
            collector_config(cfg, host_cfg),
            Arc::clone(&shared),
            notifier,
        ),
    );

    Ok(web::HostRuntime {
        shared,
        source: web::HostSource::Docker(docker_handle),
        links: web::PortLinks::from_config(
            host_cfg.public_host.as_deref(),
            host_cfg.endpoint_url(),
        ),
        read_only: Arc::new(AtomicBool::new(false)),
    })
}

/// Build the runtime for a federated host and spawn its poll loop. The node
/// collects on the Docker host, keeps the history and sends the notifications;
/// the hub only takes over its snapshots, so neither store nor notifier is
/// needed here. Only a broken *local* setup (bad token characters, unreadable
/// tls_ca) is fatal; a node that is down is retried by the loop forever.
fn spawn_federated_host(
    cfg: &config::AppConfig,
    host_cfg: &config::HostConfig,
    tasks: &mut JoinSet<String>,
) -> Result<web::HostRuntime> {
    let name = &host_cfg.name;
    let client = federation::NodeClient::from_config(host_cfg)
        .with_context(|| format!("building the node client for host {name:?}"))?;
    let shared = Arc::new(RwLock::new(None));
    let read_only = Arc::new(AtomicBool::new(false));
    spawn_watched(
        tasks,
        format!("connection to node {name:?}"),
        federation::run(
            name.clone(),
            client.clone(),
            host_cfg.node_host.clone(),
            Duration::from_secs(host_cfg.effective_interval_secs(cfg.interval_secs).get()),
            Arc::clone(&shared),
            Arc::clone(&read_only),
        ),
    );
    Ok(web::HostRuntime {
        shared,
        source: web::HostSource::Node(client),
        links: web::PortLinks::from_config(
            host_cfg.public_host.as_deref(),
            host_cfg.endpoint_url(),
        ),
        read_only,
    })
}

/// Resolve the optional web-UI login. Authentication is opt-in: both
/// credentials must be set. Exactly one set is almost certainly a
/// misconfiguration, so fail loudly rather than silently leaving the UI open.
/// Called before the hosts are connected so the session-secret read happens
/// while the store is still ours to borrow.
fn build_auth(cfg: &config::AppConfig, store: &Store) -> Result<Option<auth::Auth>> {
    match (cfg.auth_user.clone(), cfg.auth_password.clone()) {
        (Some(user), Some(password)) => {
            let secret = store.session_secret().context("loading session secret")?;
            info!(
                secure_cookie = cfg.cookie_secure,
                "web UI authentication enabled"
            );
            Ok(Some(auth::Auth::new(
                user,
                password,
                secret,
                cfg.cookie_secure,
            )))
        }
        (None, None) => Ok(None),
        _ => anyhow::bail!(
            "set both DOCKDOE_AUTH_USER and DOCKDOE_AUTH_PASSWORD to enable authentication, or neither"
        ),
    }
}

/// Resolves when the process is asked to stop: SIGTERM or SIGINT.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("install Ctrl-C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}

fn init_tracing(filter: &str) {
    let filter = EnvFilter::try_new(filter)
        .or_else(|_| EnvFilter::try_new("info"))
        .unwrap_or_default();
    tracing_subscriber::fmt().with_env_filter(filter).init();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_crashed_task_is_noticed() {
        let mut tasks = JoinSet::new();
        spawn_watched(&mut tasks, "healthy".into(), std::future::pending());
        spawn_watched(&mut tasks, "broken".into(), async { panic!("on purpose") });
        assert_eq!(tasks.join_next().await.unwrap().unwrap(), "broken");
    }

    #[test]
    fn zero_interval_is_rejected_at_parse_time() {
        assert!(Cli::try_parse_from(["dockdoe", "--interval-secs", "0"]).is_err());
        assert!(Cli::try_parse_from(["dockdoe", "--interval-secs", "1"]).is_ok());
    }
}
