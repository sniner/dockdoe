//! Data points for the charts: the live seed and the history ranges.

use std::time::Duration;

use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use super::{
    AppState, HostRuntime, HostSource, current_snapshot, duration_ms, now_unix_ms, proxy_get,
};

/// Query for the chart backfill endpoints: return points at or after this
/// Unix-ms timestamp (clamped to the seed window server-side).
#[derive(serde::Deserialize)]
pub(super) struct SinceQuery {
    #[serde(default)]
    since_ms: u64,
}

/// Clamp a client-supplied `since_ms` to the seed window, so a stale or
/// malicious value can't request unbounded history in one response.
fn clamp_since(since_ms: u64, window: Duration) -> u64 {
    since_ms.max(now_unix_ms().saturating_sub(duration_ms(window)))
}

/// Run a blocking store query for chart points, degrading to an empty series.
/// The charts just show what they get — but a failing store is worth a log
/// line, not silence.
pub(super) async fn fetch_points<T, F>(f: F) -> Vec<T>
where
    T: Send + 'static,
    F: FnOnce() -> anyhow::Result<Vec<T>> + Send + 'static,
{
    match tokio::task::spawn_blocking(f).await {
        Ok(Ok(points)) => points,
        Ok(Err(err)) => {
            tracing::warn!(err = %format!("{err:#}"), "loading chart points failed");
            Vec::new()
        }
        Err(join_err) => {
            tracing::warn!(%join_err, "chart point task panicked");
            Vec::new()
        }
    }
}

/// JSON backfill for a container detail page's charts. `live.js` calls this
/// before (re)opening the SSE stream to fill the gap that built up while the
/// page was hidden, in the bfcache, or suspended.
pub(super) async fn metrics_container(
    State(state): State<AppState>,
    axum::extract::Path((host, id)): axum::extract::Path<(String, String)>,
    Query(q): Query<SinceQuery>,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    if let Some(HostRuntime {
        source: HostSource::Node(node),
        ..
    }) = state.hosts.get(&host)
    {
        // The node clamps `since_ms` to its own seed window and answers the
        // same JSON this handler would build.
        return proxy_get(
            node,
            &format!("/api/metrics/container/{id}"),
            raw.as_deref(),
        )
        .await;
    }
    let since = clamp_since(q.since_ms, state.seed_window);
    let store = state.store.clone();
    Json(fetch_points(move || store.recent_container_samples(&host, &id, since)).await)
        .into_response()
}

/// JSON backfill for a stack detail page's charts (trend-based, like the seed).
pub(super) async fn metrics_stack(
    State(state): State<AppState>,
    axum::extract::Path((host, name)): axum::extract::Path<(String, String)>,
    Query(q): Query<SinceQuery>,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    if let Some(HostRuntime {
        source: HostSource::Node(node),
        ..
    }) = state.hosts.get(&host)
    {
        return proxy_get(node, &format!("/api/metrics/stack/{name}"), raw.as_deref()).await;
    }
    let since = clamp_since(q.since_ms, state.seed_window);
    let store = state.store.clone();
    Json(fetch_points(move || store.recent_stack_trends(&host, &name, since)).await).into_response()
}

/// Selectable named history ranges: query value and lookback window.
// No `Duration::from_hours`/`from_days` on stable; same trade-off as elsewhere.
#[allow(clippy::duration_suboptimal_units)]
pub(super) const HISTORY_RANGES: &[(&str, Duration)] = &[
    ("1h", Duration::from_secs(3600)),
    ("6h", Duration::from_secs(6 * 3600)),
    ("24h", Duration::from_secs(24 * 3600)),
    ("7d", Duration::from_secs(7 * 24 * 3600)),
    ("30d", Duration::from_secs(30 * 24 * 3600)),
];

/// Query for the history endpoints: either a named range from
/// [`HISTORY_RANGES`] or a free `since_ms`/`until_ms` window (used by the
/// drag-to-drill-down selection in the UI).
#[derive(serde::Deserialize)]
pub(super) struct HistoryQuery {
    range: Option<String>,
    since_ms: Option<u64>,
    until_ms: Option<u64>,
}

/// A resolved history request window.
struct HistoryWindow {
    since: u64,
    until: u64,
    group_ms: u64,
    /// Serve from raw samples (window lies inside the raw retention) instead
    /// of trend buckets — full resolution, exact values.
    raw: bool,
}

/// Resolve a history query into a concrete window, or `None` if it is neither
/// a known named range nor a plausible custom window.
fn resolve_history(q: &HistoryQuery, seed_window: Duration) -> Option<HistoryWindow> {
    let now = now_unix_ms();
    let (since, until) = match (&q.range, q.since_ms, q.until_ms) {
        (Some(range), None, None) => {
            let &(_, window) = HISTORY_RANGES.iter().find(|r| r.0 == *range)?;
            (now.saturating_sub(duration_ms(window)), now)
        }
        (None, Some(since), Some(until)) if since < until => (since, until),
        _ => return None,
    };
    Some(HistoryWindow {
        since,
        until,
        group_ms: group_for_window(until - since),
        raw: since >= now.saturating_sub(duration_ms(seed_window)),
    })
}

/// Downsample group for a window: aim for ≤ ~1440 points, in whole trend
/// buckets (60 s). 24 h stays at one point per bucket; 30 d collapses into
/// 30 min windows.
fn group_for_window(window_ms: u64) -> u64 {
    const TARGET_POINTS: u64 = 1440;
    (window_ms / TARGET_POINTS).div_ceil(60_000).max(1) * 60_000
}

/// Downsample group for the *raw* path: same point target, but not quantized
/// to trend buckets. For windows short enough that the group stays below the
/// sample interval this is a no-op (every sample its own group) — the raw
/// path keeps its full resolution. For long windows it caps the response:
/// `raw_retention_secs` is a documented knob, and without the cap raising it
/// to days would let one request return hundreds of thousands of points,
/// stalling the browser for minutes.
fn raw_group_for_window(window_ms: u64) -> u64 {
    const TARGET_POINTS: u64 = 1440;
    (window_ms / TARGET_POINTS).max(1)
}

const INVALID_RANGE: (StatusCode, &str) = (
    StatusCode::BAD_REQUEST,
    "invalid range: pass ?range=1h|6h|24h|7d|30d or ?since_ms=&until_ms=",
);

/// History for one container's charts: median plus min–max envelope over the
/// window.
pub(super) async fn history_container(
    State(state): State<AppState>,
    axum::extract::Path((host, id)): axum::extract::Path<(String, String)>,
    Query(q): Query<HistoryQuery>,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    if let Some(HostRuntime {
        source: HostSource::Node(node),
        ..
    }) = state.hosts.get(&host)
    {
        // History lives on the node — the whole point of decentralised
        // storage. Ranges, drill-down windows and grouping are its business.
        return proxy_get(
            node,
            &format!("/api/history/container/{id}"),
            raw.as_deref(),
        )
        .await;
    }
    let Some(w) = resolve_history(&q, state.seed_window) else {
        return INVALID_RANGE.into_response();
    };
    // Trend history is keyed by container *name* so it spans recreations (see
    // `Store::history_container`), but the URL carries the id. Resolve it via
    // the live snapshot; for a container that is no longer running, fall back
    // to the name its trends were recorded under.
    let snapshot_name = state.hosts.get(&host).and_then(|rt| {
        current_snapshot(rt).and_then(|d| {
            d.containers
                .iter()
                .find(|c| c.id == id)
                .map(|c| c.name.clone())
        })
    });
    let store = state.store.clone();
    let points = if w.raw {
        let group = raw_group_for_window(w.until - w.since);
        fetch_points(move || store.history_container_raw(&host, &id, w.since, w.until, group)).await
    } else {
        fetch_points(move || {
            let Some(name) =
                snapshot_name.map_or_else(|| store.container_name(&host, &id), |n| Ok(Some(n)))?
            else {
                return Ok(Vec::new());
            };
            store.history_container(&host, &name, w.since, w.until, w.group_ms)
        })
        .await
    };
    Json(points).into_response()
}

/// History for a stack's aggregate charts. Stacks have no raw series, so all
/// windows come from the trend buckets.
pub(super) async fn history_stack(
    State(state): State<AppState>,
    axum::extract::Path((host, name)): axum::extract::Path<(String, String)>,
    Query(q): Query<HistoryQuery>,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Response {
    if let Some(HostRuntime {
        source: HostSource::Node(node),
        ..
    }) = state.hosts.get(&host)
    {
        return proxy_get(node, &format!("/api/history/stack/{name}"), raw.as_deref()).await;
    }
    let Some(w) = resolve_history(&q, state.seed_window) else {
        return INVALID_RANGE.into_response();
    };
    let store = state.store.clone();
    Json(
        fetch_points(move || store.history_stack(&host, &name, w.since, w.until, w.group_ms)).await,
    )
    .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_history_handles_named_ranges_and_custom_windows() {
        // No `Duration::from_hours` on stable; same trade-off as in docker.rs.
        #[allow(clippy::duration_suboptimal_units)]
        let seed_window = Duration::from_secs(3600);
        let named = |range: &str| HistoryQuery {
            range: Some(range.to_string()),
            since_ms: None,
            until_ms: None,
        };
        let window = |since: u64, until: u64| HistoryQuery {
            range: None,
            since_ms: Some(since),
            until_ms: Some(until),
        };

        // 1h fits the raw retention → raw samples, full resolution.
        let w = resolve_history(&named("1h"), seed_window).unwrap();
        assert!(w.raw);
        assert_eq!(w.group_ms, 60_000);
        // 30d exceeds it → trend buckets, downsampled to 30 min groups.
        let w = resolve_history(&named("30d"), seed_window).unwrap();
        assert!(!w.raw);
        assert_eq!(w.group_ms, 1_800_000);
        assert!(w.since <= now_unix_ms() - 29 * 24 * 3_600_000);

        // A recent custom window is served raw, an older one from trends.
        let now = now_unix_ms();
        let w = resolve_history(&window(now - 600_000, now), seed_window).unwrap();
        assert!(w.raw);
        let w = resolve_history(&window(now - 86_400_000, now - 7_200_000), seed_window).unwrap();
        assert!(!w.raw);
        assert_eq!(w.until, now - 7_200_000);

        // Rejected: unknown name, inverted window, range+window mix, nothing.
        assert!(resolve_history(&named("2y"), seed_window).is_none());
        assert!(resolve_history(&window(50, 10), seed_window).is_none());
        let mut mixed = named("1h");
        mixed.since_ms = Some(0);
        mixed.until_ms = Some(10);
        assert!(resolve_history(&mixed, seed_window).is_none());
        assert!(
            resolve_history(
                &HistoryQuery {
                    range: None,
                    since_ms: None,
                    until_ms: None
                },
                seed_window
            )
            .is_none()
        );
    }

    #[test]
    fn group_for_window_targets_whole_buckets() {
        // Up to 24h: one point per 60s trend bucket.
        assert_eq!(group_for_window(3_600_000), 60_000);
        assert_eq!(group_for_window(86_400_000), 60_000);
        // 7d → 7min groups, 30d → 30min groups (≤ ~1440 points each).
        assert_eq!(group_for_window(7 * 86_400_000), 420_000);
        assert_eq!(group_for_window(30 * 86_400_000), 1_800_000);
        // Degenerate windows never yield a zero group.
        assert_eq!(group_for_window(0), 60_000);
    }

    #[test]
    fn raw_group_caps_points_but_keeps_short_windows_exact() {
        // The raw path serves full-resolution samples; the group must cap what
        // a window can return even when `raw_retention_secs` is raised to days
        // (a 7d window at a 3s interval would otherwise be ~200k JSON points).
        for window_ms in [3_600_000, 86_400_000, 7 * 86_400_000] {
            let points = window_ms / raw_group_for_window(window_ms);
            assert!(
                points <= 1_441,
                "{window_ms}ms window may yield {points} raw points"
            );
        }
        // A short drill-down window's group stays below any realistic sample
        // interval, so its samples pass through at full resolution.
        assert!(raw_group_for_window(600_000) < 1_000);
        // Degenerate windows never yield a zero group.
        assert_eq!(raw_group_for_window(0), 1);
    }

    #[test]
    fn clamp_since_caps_the_lookback_window() {
        // No `Duration::from_hours` on stable; same trade-off as in docker.rs.
        #[allow(clippy::duration_suboptimal_units)]
        let window = Duration::from_secs(3600);
        let floor = now_unix_ms() - 3_600_000;
        // A zero/ancient client value is raised to the window floor…
        assert!(clamp_since(0, window) >= floor);
        // …while a recent value passes through unchanged.
        let recent = now_unix_ms() - 1_000;
        assert_eq!(clamp_since(recent, window), recent);
    }
}
