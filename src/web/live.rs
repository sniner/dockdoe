//! SSE streams that keep a page current without a reload.
//!
//! Each page has a *single* SSE connection (`live.js`). That one stream polls
//! the shared snapshot — the same source a plain page render reads, so the live
//! view can't drift from a reload — and emits named events the client swaps in:
//! `header` (host header), `containers` (dashboard / stack member table),
//! `detail` (a container page's state + facts), and `metrics` (a JSON point for
//! the uPlot charts, seeded from the store on first load). One connection per
//! page keeps us under the browser's per-host HTTP/1.1 connection limit.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::{Stream, StreamExt};

use super::view::containers::{container_detail_live, container_section, stack_members_table};
use super::view::ports::PortLinks;
use super::view::{Render, host_header_inner, overview_json};
use super::{AppState, VERSION};
use crate::collector::SharedDashboard;
use crate::model::{ContainerMetrics, Dashboard, Snapshot};
use crate::store::MetricPoint;

/// How often the live SSE streams poll the latest snapshot.
const SNAPSHOT_POLL: Duration = Duration::from_secs(1);

/// `GET /host/{host}/api/events` — the snapshot as a JSON SSE stream, for a
/// federation hub: a `snapshot` event with the same payload as
/// [`api_snapshot`], pushed the moment a fresh snapshot lands. Spares the hub
/// polling and keeps a federated host as live as a local one.
pub(super) async fn api_events(
    State(state): State<AppState>,
    axum::extract::Path(host): axum::extract::Path<String>,
) -> Response {
    let Some(rt) = state.hosts.get(&host) else {
        return (StatusCode::NOT_FOUND, "unknown host").into_response();
    };
    let read_only = Arc::clone(&rt.read_only);
    let stream = dashboard_stream(rt.shared.clone()).map(move |dash| {
        Event::default().event("snapshot").json_data(Snapshot {
            version: VERSION.to_string(),
            read_only: read_only.load(Ordering::Relaxed),
            dashboard: (*dash).clone(),
        })
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

/// Single live stream for the dashboard: `header` + `containers` HTML fragments
/// per snapshot. One SSE connection per page keeps us well under the browser's
/// per-host connection limit. The dashboard has no charts, so no `metrics`.
pub(super) async fn events_dashboard(
    State(state): State<AppState>,
    axum::extract::Path(host): axum::extract::Path<String>,
) -> Response {
    let Some(rt) = state.hosts.get(&host) else {
        return (StatusCode::NOT_FOUND, "unknown host").into_response();
    };
    let auth = state.auth.is_some();
    let order = Arc::clone(&state.host_order);
    let links = rt.links.clone();
    let read_only = Arc::clone(&rt.read_only);
    let stream = dashboard_stream(rt.shared.clone()).flat_map(move |dash| {
        let r = Render {
            host: &host,
            links: &links,
            read_only: read_only.load(Ordering::Relaxed),
        };
        futures_util::stream::iter([
            Ok::<_, Infallible>(header_event(&dash, &host, &order, auth)),
            Ok(containers_event(&dash, &r)),
            Ok(overview_event(&dash)),
        ])
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

/// Single live stream for a container detail page: `header` plus the
/// container's `metrics` point.
pub(super) async fn events_container(
    State(state): State<AppState>,
    axum::extract::Path((host, id)): axum::extract::Path<(String, String)>,
) -> Response {
    let Some(rt) = state.hosts.get(&host) else {
        return (StatusCode::NOT_FOUND, "unknown host").into_response();
    };
    let auth = state.auth.is_some();
    let order = Arc::clone(&state.host_order);
    let links = rt.links.clone();
    let stream = dashboard_stream(rt.shared.clone()).flat_map(move |dash| {
        let mut events: Vec<Result<Event, Infallible>> =
            vec![Ok(header_event(&dash, &host, &order, auth))];
        if let Some(c) = dash.containers.iter().find(|c| c.id == id) {
            events.push(Ok(detail_event(c, &links)));
            events.push(Ok(metrics_event(&MetricPoint {
                ts_ms: dash.generated_at_unix_ms,
                cpu_percent: c.cpu_percent.unwrap_or(0.0),
                mem_used: c.mem_used,
                net_rx: c.net_rx_bps,
                net_tx: c.net_tx_bps,
                disk_read: c.disk_read_bps,
                disk_write: c.disk_write_bps,
            })));
        }
        futures_util::stream::iter(events)
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

/// Single live stream for a stack detail page: `header` plus an aggregate
/// `metrics` point (CPU and memory summed across the stack's containers).
pub(super) async fn events_stack(
    State(state): State<AppState>,
    axum::extract::Path((host, name)): axum::extract::Path<(String, String)>,
) -> Response {
    let Some(rt) = state.hosts.get(&host) else {
        return (StatusCode::NOT_FOUND, "unknown host").into_response();
    };
    let auth = state.auth.is_some();
    let order = Arc::clone(&state.host_order);
    let links = rt.links.clone();
    let read_only = Arc::clone(&rt.read_only);
    let stream = dashboard_stream(rt.shared.clone()).flat_map(move |dash| {
        let r = Render {
            host: &host,
            links: &links,
            read_only: read_only.load(Ordering::Relaxed),
        };
        let members: Vec<&ContainerMetrics> = dash
            .containers
            .iter()
            .filter(|c| c.stack.as_deref() == Some(name.as_str()))
            .collect();
        let mut cpu = 0.0;
        let mut mem = 0u64;
        let mut io = StackIo::default();
        for c in &members {
            cpu += c.cpu_percent.unwrap_or(0.0);
            mem += c.mem_used.unwrap_or(0);
            io.add(c);
        }
        let members_event = Event::default()
            .event("containers")
            .data(stack_members_table(&members, dash.cpu_count, &r).into_string());
        futures_util::stream::iter([
            Ok::<_, Infallible>(header_event(&dash, &host, &order, auth)),
            Ok(members_event),
            Ok(metrics_event(&MetricPoint {
                ts_ms: dash.generated_at_unix_ms,
                cpu_percent: cpu,
                mem_used: Some(mem),
                net_rx: io.net_rx,
                net_tx: io.net_tx,
                disk_read: io.disk_read,
                disk_write: io.disk_write,
            })),
        ])
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

/// The `detail` event: a container detail page's live region (state + facts).
fn detail_event(c: &ContainerMetrics, links: &PortLinks) -> Event {
    Event::default()
        .event("detail")
        .data(container_detail_live(c, links).into_string())
}

/// The `header` event: the host header's inner HTML.
fn header_event(dash: &Dashboard, host: &str, hosts: &[String], auth_enabled: bool) -> Event {
    Event::default()
        .event("header")
        .data(host_header_inner(Some(dash), host, hosts, auth_enabled).into_string())
}

/// The `containers` event: the container table's HTML.
fn containers_event(dash: &Dashboard, r: &Render) -> Event {
    Event::default()
        .event("containers")
        .data(container_section(&dash.containers, dash.cpu_count, r).into_string())
}

/// The `overview` event: the dashboard discs' JSON payload.
fn overview_event(dash: &Dashboard) -> Event {
    Event::default().event("overview").data(overview_json(dash))
}

/// Accumulates a stack's per-second I/O rates across its members. A category
/// stays `None` until at least one member reports it, then sums it (members
/// without that category contribute nothing) — mirroring the trend-based seed,
/// where `SUM` over all-NULL is NULL but any value makes it that sum.
#[derive(Default)]
struct StackIo {
    net_rx: Option<f64>,
    net_tx: Option<f64>,
    disk_read: Option<f64>,
    disk_write: Option<f64>,
}

impl StackIo {
    fn add(&mut self, c: &ContainerMetrics) {
        add_opt(&mut self.net_rx, c.net_rx_bps);
        add_opt(&mut self.net_tx, c.net_tx_bps);
        add_opt(&mut self.disk_read, c.disk_read_bps);
        add_opt(&mut self.disk_write, c.disk_write_bps);
    }
}

fn add_opt(acc: &mut Option<f64>, v: Option<f64>) {
    if let Some(v) = v {
        *acc = Some(acc.unwrap_or(0.0) + v);
    }
}

/// The `metrics` event: a metric point as JSON.
fn metrics_event(point: &MetricPoint) -> Event {
    let data = serde_json::to_string(point).unwrap_or_else(|_| "{}".to_string());
    Event::default().event("metrics").data(data)
}

/// A stream of the latest snapshot: yields the current snapshot immediately,
/// then the newest one whenever it changes (deduped by timestamp). It polls the
/// shared snapshot — the same source the page render reads — so the live view
/// can never drift from a plain reload.
fn dashboard_stream(shared: SharedDashboard) -> impl Stream<Item = Arc<Dashboard>> + use<> {
    let ticker = tokio::time::interval(SNAPSHOT_POLL);
    futures_util::stream::unfold(
        (shared, 0u64, ticker),
        |(shared, last, mut ticker)| async move {
            loop {
                ticker.tick().await;
                let snapshot = shared.read().ok().and_then(|guard| guard.clone());
                if let Some(dash) = snapshot
                    && dash.generated_at_unix_ms != last
                {
                    let ts = dash.generated_at_unix_ms;
                    return Some((Arc::new(dash), (shared, ts, ticker)));
                }
            }
        },
    )
}
