//! Web layer: the axum router, the state its handlers share and the embedded
//! assets. The handlers are in the submodules, the HTML they answer with is in
//! [`view`].

mod api;
mod charts;
mod guard;
mod live;
mod pages;
mod terminal;
#[cfg(test)]
mod tests;
mod view;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Router, middleware};
use rust_embed::RustEmbed;

use crate::auth::{self, Auth};
use crate::collector::SharedDashboard;
use crate::config::OverviewConfig;
use crate::docker::DockerHandle;
use crate::federation::NodeClient;
use crate::model::Dashboard;
use crate::store::Store;
use api::{api_hosts, api_snapshot, container_action, container_logs, stack_action, stack_compose};
use charts::{history_container, history_stack, metrics_container, metrics_stack};
use guard::{check_host, finish_without_client, require_auth, require_htmx, require_same_origin};
use live::{api_events, events_container, events_dashboard, events_stack};
use pages::{
    container_detail, dashboard, host_index, login_page, login_submit, logout, stack_detail,
};
use terminal::ws_exec;

pub use guard::normalize_allowed_hosts;
pub use view::ports::PortLinks;

/// Shared state for the web layer.
#[derive(Clone)]
pub struct AppState {
    /// The monitored Docker hosts, keyed by their config `name` (the URL slug).
    pub hosts: Arc<HashMap<String, HostRuntime>>,
    /// Host names in config order — drives the index page and host switcher.
    pub host_order: Arc<[String]>,
    /// Store, for seeding charts with recent history.
    pub store: Store,
    /// How far back to seed charts on first load.
    pub seed_window: Duration,
    /// Hostnames the UI may be addressed as (normalized: lowercase, no port).
    /// Empty disables the Host check; localhost forms are always allowed.
    pub allowed_hosts: Arc<[String]>,
    /// Login credentials and session signing. `None` leaves the UI open.
    pub auth: Option<Auth>,
    /// Shared-secret bearer token for machine clients (a federation hub).
    /// `None` disables token access.
    pub api_token: Option<auth::ApiToken>,
    /// Scales and cap of the dashboard overview discs.
    pub overview: OverviewConfig,
}

/// Everything the web layer needs for one monitored host.
#[derive(Clone)]
pub struct HostRuntime {
    /// The latest snapshot for this host — single source of truth for both the
    /// initial render and the live SSE streams.
    pub shared: SharedDashboard,
    /// Where this host's data and actions come from.
    pub source: HostSource,
    /// How this host's published-port pills link out.
    pub links: PortLinks,
    /// Set once a lifecycle/exec call returns `403 Forbidden` — the socket proxy
    /// is read-only. The UI then disables this host's action buttons and
    /// terminal. Latches on; cleared only by a restart. For a federated host
    /// this mirrors what the node reports instead.
    pub read_only: Arc<AtomicBool>,
}

/// Where a host's data and actions come from: a Docker endpoint we talk to
/// directly, or a federated DockDoe node reached over its JSON API.
#[derive(Clone)]
pub enum HostSource {
    Docker(DockerHandle),
    Node(NodeClient),
}

impl HostRuntime {
    fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::Relaxed)
    }
}

#[derive(RustEmbed)]
#[folder = "assets/"]
struct Assets;

/// Build the application router.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(host_index))
        .route("/host/{host}", get(dashboard))
        .route("/host/{host}/container/{id}", get(container_detail))
        .route("/host/{host}/stack/{name}", get(stack_detail))
        .route("/host/{host}/events", get(events_dashboard))
        .route("/host/{host}/events/container/{id}", get(events_container))
        .route("/host/{host}/events/stack/{name}", get(events_stack))
        .route("/host/{host}/api/container/{id}/logs", get(container_logs))
        .route("/host/{host}/api/stack/{name}/compose", get(stack_compose))
        .route(
            "/host/{host}/api/metrics/container/{id}",
            get(metrics_container),
        )
        .route("/host/{host}/api/metrics/stack/{name}", get(metrics_stack))
        .route(
            "/host/{host}/api/history/container/{id}",
            get(history_container),
        )
        .route("/host/{host}/api/history/stack/{name}", get(history_stack))
        .route("/api/hosts", get(api_hosts))
        .route("/host/{host}/api/snapshot", get(api_snapshot))
        .route("/host/{host}/api/events", get(api_events))
        .route(
            "/host/{host}/api/container/{id}/{action}",
            axum::routing::post(container_action)
                .layer(middleware::from_fn(finish_without_client))
                .layer(middleware::from_fn(require_htmx)),
        )
        .route(
            "/host/{host}/api/stack/{name}/{action}",
            axum::routing::post(stack_action)
                .layer(middleware::from_fn(finish_without_client))
                .layer(middleware::from_fn(require_htmx)),
        )
        .route("/login", get(login_page).post(login_submit))
        .route("/logout", axum::routing::post(logout))
        .route(
            "/host/{host}/ws/container/{id}/exec",
            get(ws_exec).layer(middleware::from_fn(require_same_origin)),
        )
        .route("/assets/{*path}", get(asset))
        // Auth wraps everything (it allowlists /login and /assets internally);
        // the host check sits outside it so rejected hosts never reach auth.
        .layer(middleware::from_fn_with_state(state.clone(), require_auth))
        .layer(middleware::from_fn_with_state(state.clone(), check_host))
        .with_state(state)
}

/// Forward a GET to the federated node's endpoint of the same shape and relay
/// status, content type and body. The node's data endpoints answer exactly
/// what the hub's own would (JSON points, HTML log/compose fragments), so
/// nothing needs re-rendering — except host-scoped URLs, which these payloads
/// deliberately don't contain.
async fn proxy_get(node: &NodeClient, api_path: &str, query: Option<&str>) -> Response {
    match node.forward_get(api_path, query).await {
        Ok(resp) => {
            let status = resp.status();
            let content_type = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("text/plain; charset=utf-8")
                .to_string();
            match resp.bytes().await {
                Ok(body) => (status, [(header::CONTENT_TYPE, content_type)], body).into_response(),
                Err(err) => {
                    tracing::warn!(%err, api_path, "reading node response failed");
                    (StatusCode::BAD_GATEWAY, "node response failed").into_response()
                }
            }
        }
        Err(err) => {
            tracing::warn!(error = %format!("{err:#}"), api_path, "forwarding to node failed");
            (
                StatusCode::BAD_GATEWAY,
                format!("node unreachable: {err:#}"),
            )
                .into_response()
        }
    }
}

/// Latch a host into read-only after it returned `403 Forbidden` (a socket
/// proxy denying POST/exec). Logged once per flip.
fn mark_read_only(rt: &HostRuntime, host: &str) {
    if !rt.read_only.swap(true, Ordering::Relaxed) {
        tracing::warn!(%host, "host is read-only (proxy returned 403); disabling actions");
    }
}

/// Look up a host's runtime by its slug, or a 404 response if there's no such
/// configured host.
// The `Err` is a ready-to-return `Response`, which is a large type — that's the
// point here (callers `return` it directly), not a value to shrink.
#[allow(clippy::result_large_err, reason = "Err is a ready Response to return")]
fn host_rt<'a>(state: &'a AppState, host: &str) -> Result<&'a HostRuntime, Response> {
    state
        .hosts
        .get(host)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "unknown host").into_response())
}

/// This build's version, stamped into federation payloads so a hub can detect
/// version skew against its nodes.
const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The current snapshot for one host, cloned out of its shared lock.
fn current_snapshot(rt: &HostRuntime) -> Option<Dashboard> {
    rt.shared.read().ok().and_then(|guard| guard.clone())
}

/// Serve an embedded static asset.
async fn asset(axum::extract::Path(path): axum::extract::Path<String>) -> Response {
    match Assets::get(&path) {
        Some(file) => {
            let mime = mime_for(&path);
            ([(header::CONTENT_TYPE, mime)], file.data.into_owned()).into_response()
        }
        None => (StatusCode::NOT_FOUND, "not found").into_response(),
    }
}

fn mime_for(path: &str) -> &'static str {
    match path.rsplit('.').next() {
        Some("css") => "text/css; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("svg") => "image/svg+xml",
        _ => "application/octet-stream",
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn now_unix_secs() -> u64 {
    now_unix_ms() / 1000
}

fn duration_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}
