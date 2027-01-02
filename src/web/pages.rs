//! Handlers of the HTML pages, including login and logout.

use std::time::Duration;

use axum::Form;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Redirect, Response};
use maud::html;

use super::charts::fetch_points;
use super::guard::request_is_authenticated;
use super::view::containers::{container_detail_main, stack_detail_main};
use super::view::{Render, dashboard_page, host_index_page, login_shell, shell};
use super::{
    AppState, HostSource, current_snapshot, duration_ms, host_rt, now_unix_ms, now_unix_secs,
};
use crate::model::ContainerMetrics;

/// The landing page at `/`. With a single host it redirects straight to that
/// host; with several it shows a chooser.
pub(super) async fn host_index(State(state): State<AppState>) -> Response {
    if let [only] = state.host_order.as_ref() {
        return Redirect::to(&format!("/host/{only}")).into_response();
    }
    host_index_page(&state.host_order, state.auth.is_some()).into_response()
}

/// Submitted login form.
#[derive(serde::Deserialize)]
pub(super) struct LoginForm {
    username: String,
    password: String,
}

/// The login page. With auth off there is nothing to log in to, so send callers
/// home; with a valid session already present, likewise.
pub(super) async fn login_page(State(state): State<AppState>, req: Request) -> Response {
    match state.auth.as_ref() {
        None => Redirect::to("/").into_response(),
        Some(auth) if request_is_authenticated(auth, req.headers()) => {
            Redirect::to("/").into_response()
        }
        Some(_) => login_shell(false).into_response(),
    }
}

/// Verify submitted credentials; on success set the session cookie and send the
/// user to the dashboard, otherwise re-render the form with an error.
pub(super) async fn login_submit(
    State(state): State<AppState>,
    Form(form): Form<LoginForm>,
) -> Response {
    let Some(auth) = state.auth.as_ref() else {
        return Redirect::to("/").into_response();
    };
    if auth.credentials_valid(&form.username, &form.password) {
        let cookie = auth.issue_cookie(now_unix_secs());
        let mut resp = Redirect::to("/").into_response();
        if let Ok(value) = cookie.parse() {
            resp.headers_mut().insert(header::SET_COOKIE, value);
        }
        resp
    } else {
        // Fixed delay on failure: the comparison itself is constant-time, but
        // attempts were unlimited and instant. Half a second caps brute force
        // at ~2 guesses/s per connection without any rate-limit state to keep;
        // being async, it doesn't tie up a worker thread.
        tokio::time::sleep(Duration::from_millis(500)).await;
        (StatusCode::UNAUTHORIZED, login_shell(true)).into_response()
    }
}

/// Clear the session cookie and return to the login page.
pub(super) async fn logout(State(state): State<AppState>) -> Response {
    let mut resp = Redirect::to("/login").into_response();
    if let Some(auth) = state.auth.as_ref()
        && let Ok(value) = auth.clear_cookie().parse()
    {
        resp.headers_mut().insert(header::SET_COOKIE, value);
    }
    resp
}

/// Render the dashboard from the latest snapshot. The dashboard has no charts
/// of its own (the host-metrics header was removed); it only lists containers
/// and updates them live over SSE.
pub(super) async fn dashboard(
    State(state): State<AppState>,
    axum::extract::Path(host): axum::extract::Path<String>,
) -> Response {
    let rt = match host_rt(&state, &host) {
        Ok(rt) => rt,
        Err(resp) => return resp,
    };
    let snapshot = current_snapshot(rt);
    dashboard_page(
        &state,
        &host,
        snapshot.as_ref(),
        &rt.links,
        rt.is_read_only(),
    )
    .into_response()
}

/// Detail page for a single container.
pub(super) async fn container_detail(
    State(state): State<AppState>,
    axum::extract::Path((host, id)): axum::extract::Path<(String, String)>,
) -> Response {
    let rt = match host_rt(&state, &host) {
        Ok(rt) => rt,
        Err(resp) => return resp,
    };
    let snapshot = current_snapshot(rt);
    let r = Render {
        host: &host,
        links: &rt.links,
        read_only: rt.is_read_only(),
    };
    let live_url = format!("/host/{host}/events");
    let Some(container) = snapshot
        .as_ref()
        .and_then(|d| d.containers.iter().find(|c| c.id == id).cloned())
    else {
        let body = shell(
            &state,
            &host,
            snapshot.as_ref(),
            html! { p.empty { "Container not found." } },
            &[],
            &live_url,
            "",
            false,
        );
        return (StatusCode::NOT_FOUND, body).into_response();
    };
    let since = now_unix_ms().saturating_sub(duration_ms(state.seed_window));
    let seed = match &rt.source {
        HostSource::Docker(_) => {
            let store = state.store.clone();
            let (seed_host, seed_id) = (host.clone(), id.clone());
            fetch_points(move || store.recent_container_samples(&seed_host, &seed_id, since)).await
        }
        // The node holds the history; seed from its backfill endpoint. An
        // unreachable node degrades to an empty seed — live points still flow.
        HostSource::Node(node) => node
            .metric_points(&format!("/api/metrics/container/{id}"), since)
            .await
            .unwrap_or_else(|err| {
                tracing::warn!(%host, %id, error = %format!("{err:#}"), "seeding charts from node failed");
                Vec::new()
            }),
    };

    let live_url = format!("/host/{host}/events/container/{id}");
    let backfill_url = format!("/host/{host}/api/metrics/container/{id}");
    shell(
        &state,
        &host,
        snapshot.as_ref(),
        container_detail_main(&container, &r),
        &seed,
        &live_url,
        &backfill_url,
        true,
    )
    .into_response()
}

/// Detail page for a compose stack.
pub(super) async fn stack_detail(
    State(state): State<AppState>,
    axum::extract::Path((host, name)): axum::extract::Path<(String, String)>,
) -> Response {
    let rt = match host_rt(&state, &host) {
        Ok(rt) => rt,
        Err(resp) => return resp,
    };
    let snapshot = current_snapshot(rt);
    let r = Render {
        host: &host,
        links: &rt.links,
        read_only: rt.is_read_only(),
    };
    let members: Vec<ContainerMetrics> = snapshot
        .as_ref()
        .map(|d| {
            d.containers
                .iter()
                .filter(|c| c.stack.as_deref() == Some(name.as_str()))
                .cloned()
                .collect()
        })
        .unwrap_or_default();

    if members.is_empty() {
        let body = shell(
            &state,
            &host,
            snapshot.as_ref(),
            html! { p.empty { "Stack not found." } },
            &[],
            &format!("/host/{host}/events"),
            "",
            false,
        );
        return (StatusCode::NOT_FOUND, body).into_response();
    }

    // Stack charts stream live aggregates. Raw samples aren't keyed by stack,
    // so we seed from trends: the sum of member medians per bucket, which lines
    // up with the live aggregate (sum of current member values).
    let since = now_unix_ms().saturating_sub(duration_ms(state.seed_window));
    let seed = match &rt.source {
        HostSource::Docker(_) => {
            let store = state.store.clone();
            let (seed_host, seed_name) = (host.clone(), name.clone());
            fetch_points(move || store.recent_stack_trends(&seed_host, &seed_name, since)).await
        }
        HostSource::Node(node) => node
            .metric_points(&format!("/api/metrics/stack/{name}"), since)
            .await
            .unwrap_or_else(|err| {
                tracing::warn!(%host, stack = %name, error = %format!("{err:#}"), "seeding charts from node failed");
                Vec::new()
            }),
    };

    // Members are non-empty here, so a snapshot exists; 1 is just a fallback.
    let cpu_count = snapshot.as_ref().map_or(1, |d| d.cpu_count);
    let live_url = format!("/host/{host}/events/stack/{name}");
    let backfill_url = format!("/host/{host}/api/metrics/stack/{name}");
    shell(
        &state,
        &host,
        snapshot.as_ref(),
        stack_detail_main(&name, &members, cpu_count, &r),
        &seed,
        &live_url,
        &backfill_url,
        false,
    )
    .into_response()
}
