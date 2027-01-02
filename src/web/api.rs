//! Actions on containers and stacks, their logs and compose files, and the JSON
//! API a federation hub reads.

use std::fmt::Write as _;

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use maud::html;

use super::view::containers::{action_buttons, stack_action_buttons};
use super::view::logs::{LOG_TAIL_LINES, render_log_lines, strip_ansi};
use super::{AppState, HostSource, VERSION, current_snapshot, host_rt, mark_read_only, proxy_get};
use crate::docker::{Action, StackFailure, is_forbidden};
use crate::model::{HostEntry, Snapshot};

/// Apply a start/stop/restart action to a container, then return the freshly
/// rendered action-button group so HTMX can swap it in place.
pub(super) async fn container_action(
    State(state): State<AppState>,
    axum::extract::Path((host, id, action)): axum::extract::Path<(String, String, String)>,
) -> Response {
    let rt = match host_rt(&state, &host) {
        Ok(rt) => rt,
        Err(resp) => return resp,
    };
    let Some(parsed) = Action::parse(&action) else {
        return (StatusCode::BAD_REQUEST, "unknown action").into_response();
    };
    let docker = match &rt.source {
        HostSource::Docker(docker) => docker,
        HostSource::Node(node) => {
            // The node applies the action; the hub renders its own buttons —
            // the node's fragment would carry *its* host-scoped URLs.
            return match node
                .forward_action(&format!("/api/container/{id}/{action}"))
                .await
            {
                Ok((status, _)) if status.is_success() => {
                    tracing::info!(%host, %id, %action, "applied container action on node");
                    action_buttons(&host, &id, rt.is_read_only()).into_response()
                }
                Ok((StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN, _)) => {
                    mark_read_only(rt, &host);
                    action_buttons(&host, &id, true).into_response()
                }
                Ok((status, body)) => {
                    tracing::warn!(%host, %id, %action, %status, "node rejected container action");
                    (StatusCode::BAD_GATEWAY, body).into_response()
                }
                Err(err) => {
                    tracing::warn!(%host, %id, %action, error = %format!("{err:#}"), "forwarding action failed");
                    (StatusCode::BAD_GATEWAY, "node unreachable").into_response()
                }
            };
        }
    };
    match docker.apply(&id, parsed).await {
        Ok(()) => {
            tracing::info!(%host, %id, ?action, "applied container action");
            // The next collector cycle refreshes state; echo the buttons back.
            action_buttons(&host, &id, rt.is_read_only()).into_response()
        }
        Err(err) if is_forbidden(&err) => {
            mark_read_only(rt, &host);
            // Swap in disabled buttons so the UI reflects the read-only host.
            action_buttons(&host, &id, true).into_response()
        }
        Err(err) => {
            tracing::warn!(%host, %id, ?action, err = %format!("{err:#}"), "container action failed");
            (StatusCode::BAD_GATEWAY, format!("action failed: {err:#}")).into_response()
        }
    }
}

/// Apply an action to every container in a stack, then echo the stack's action
/// buttons back for HTMX to swap.
pub(super) async fn stack_action(
    State(state): State<AppState>,
    axum::extract::Path((host, name, action)): axum::extract::Path<(String, String, String)>,
) -> Response {
    let rt = match host_rt(&state, &host) {
        Ok(rt) => rt,
        Err(resp) => return resp,
    };
    let Some(parsed) = Action::parse(&action) else {
        return (StatusCode::BAD_REQUEST, "unknown action").into_response();
    };

    let docker = match &rt.source {
        HostSource::Docker(docker) => docker,
        HostSource::Node(node) => {
            // The node orchestrates its own stack; the hub only relays the
            // outcome and renders its own buttons (host-scoped URLs).
            return match node
                .forward_action(&format!("/api/stack/{name}/{action}"))
                .await
            {
                Ok((status, _)) if status.is_success() => {
                    tracing::info!(%host, stack = %name, %action, "applied stack action on node");
                    stack_action_buttons(&host, &name, rt.is_read_only()).into_response()
                }
                Ok((StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN, _)) => {
                    mark_read_only(rt, &host);
                    stack_action_buttons(&host, &name, true).into_response()
                }
                Ok((status, body)) => {
                    tracing::warn!(%host, stack = %name, %action, %status, "node rejected stack action");
                    (StatusCode::BAD_GATEWAY, body).into_response()
                }
                Err(err) => {
                    tracing::warn!(%host, stack = %name, %action, error = %format!("{err:#}"), "forwarding stack action failed");
                    (StatusCode::BAD_GATEWAY, "node unreachable").into_response()
                }
            };
        }
    };
    // Orchestrate dependency-aware: the docker layer reads the compose
    // depends_on labels and starts/stops members in the right order.
    match docker.stack_action(&name, parsed).await {
        Ok(outcome) if outcome.failures.is_empty() => {
            tracing::info!(%host, stack = %name, ?action, total = outcome.total, "applied stack action");
        }
        Ok(outcome) => {
            let mut message = format!(
                "{action} failed for {} of {} containers.",
                outcome.failures.len(),
                outcome.total
            );
            for StackFailure { container, error } in &outcome.failures {
                tracing::warn!(%host, stack = %name, ?action, %container, err = %format!("{error:#}"), "stack action failed for a container");
                // The context around the root cause only repeats the action and
                // the container's id.
                let _ = write!(message, " {container}: {}.", error.root_cause());
            }
            return (StatusCode::BAD_GATEWAY, message).into_response();
        }
        Err(err) if is_forbidden(&err) => {
            mark_read_only(rt, &host);
            return stack_action_buttons(&host, &name, true).into_response();
        }
        Err(err) => {
            tracing::warn!(%host, stack = %name, ?action, err = %format!("{err:#}"), "stack action failed");
            return (
                StatusCode::BAD_GATEWAY,
                format!("stack action failed: {err:#}"),
            )
                .into_response();
        }
    }
    stack_action_buttons(&host, &name, rt.is_read_only()).into_response()
}

/// `GET /api/hosts` — the monitored hosts, for a federation hub to pick one
/// and detect version skew.
pub(super) async fn api_hosts(State(state): State<AppState>) -> Json<Vec<HostEntry>> {
    Json(
        state
            .host_order
            .iter()
            .map(|name| HostEntry {
                name: name.clone(),
                version: VERSION.to_string(),
            })
            .collect(),
    )
}

/// `GET /host/{host}/api/snapshot` — one host's current dashboard as JSON,
/// for a federation hub. 503 until the first collector cycle has published.
pub(super) async fn api_snapshot(
    State(state): State<AppState>,
    axum::extract::Path(host): axum::extract::Path<String>,
) -> Response {
    let rt = match host_rt(&state, &host) {
        Ok(rt) => rt,
        Err(resp) => return resp,
    };
    let Some(dashboard) = current_snapshot(rt) else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "no snapshot yet (warming up)",
        )
            .into_response();
    };
    Json(Snapshot {
        version: VERSION.to_string(),
        read_only: rt.is_read_only(),
        dashboard,
    })
    .into_response()
}

/// Return the tail of a container's logs as an HTML fragment for the logs panel.
pub(super) async fn container_logs(
    State(state): State<AppState>,
    axum::extract::Path((host, id)): axum::extract::Path<(String, String)>,
) -> Response {
    let Some(rt) = state.hosts.get(&host) else {
        return html! { span.muted { "Unknown host." } }.into_response();
    };
    let docker = match &rt.source {
        HostSource::Docker(docker) => docker,
        // The node renders the same fragment (log spans carry no host-scoped
        // URLs), so it can be relayed as-is.
        HostSource::Node(node) => {
            return proxy_get(node, &format!("/api/container/{id}/logs"), None).await;
        }
    };
    match docker.logs_tail(&id, LOG_TAIL_LINES).await {
        Ok(text) if text.trim().is_empty() => html! { span.muted { "(no logs)" } }.into_response(),
        Ok(text) => render_log_lines(&strip_ansi(&text)).into_response(),
        Err(err) => {
            tracing::warn!(%host, %id, err = %format!("{err:#}"), "fetching logs failed");
            html! { span.muted { "Could not read logs: " (format!("{err:#}")) } }.into_response()
        }
    }
}

/// Return a stack's compose file(s) as an HTML fragment for the compose panel.
pub(super) async fn stack_compose(
    State(state): State<AppState>,
    axum::extract::Path((host, name)): axum::extract::Path<(String, String)>,
) -> Response {
    let Some(rt) = state.hosts.get(&host) else {
        return html! { span.muted { "Unknown host." } }.into_response();
    };
    let docker = match &rt.source {
        HostSource::Docker(docker) => docker,
        // The node reads the file from *its* filesystem — exactly the point:
        // the hub needs no mounts for remote stacks.
        HostSource::Node(node) => {
            return proxy_get(node, &format!("/api/stack/{name}/compose"), None).await;
        }
    };
    let paths = match docker.compose_config_files(&name).await {
        Ok(paths) => paths,
        Err(err) => {
            tracing::warn!(%host, stack = %name, err = %format!("{err:#}"), "resolving compose files failed");
            return html! { span.muted { "Could not determine compose file: " (format!("{err:#}")) } }
                .into_response();
        }
    };
    if paths.is_empty() {
        return html! { span.muted { "No compose file recorded for this stack." } }.into_response();
    }

    let files = tokio::task::spawn_blocking(move || read_compose_files(&paths))
        .await
        .unwrap_or_default();
    html! {
        @for (path, body) in &files {
            div.compose-file {
                div.compose-path { (path) }
                pre.logs { (body) }
            }
        }
    }
    .into_response()
}

/// Read each compose file from the host filesystem. Guarded to YAML paths so a
/// crafted container label can't make us read arbitrary files. Returns
/// `(path, contents-or-message)` pairs.
fn read_compose_files(paths: &[String]) -> Vec<(String, String)> {
    paths
        .iter()
        .map(|p| {
            let is_yaml = std::path::Path::new(p)
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("yml") || e.eq_ignore_ascii_case("yaml"));
            let body = if is_yaml {
                std::fs::read_to_string(p).unwrap_or_else(|e| format!("(could not read: {e})"))
            } else {
                "(refusing to read a non-YAML path)".to_string()
            };
            (p.clone(), body)
        })
        .collect()
}
