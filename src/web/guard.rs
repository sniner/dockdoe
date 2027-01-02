//! Middleware that decides which requests get through: login and API token, the
//! CSRF and cross-origin checks and the `Host` allowlist.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Redirect, Response};

use super::{AppState, now_unix_secs};
use crate::auth::{self, Auth};

/// Gate every request on a valid session when authentication is configured.
/// The login page and static assets stay public (the login page needs its CSS
/// and icon); everything else needs a valid session cookie. Unauthenticated
/// requests get an `HX-Redirect` (for htmx) or a 303 to `/login`.
pub(super) async fn require_auth(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    // Machine clients (the federation hub) authenticate per request with a
    // bearer token instead of a login session. Checked before the cookie path
    // so it also works when interactive auth is off, and only when a token is
    // configured — otherwise `Authorization` headers (say, forwarded by an
    // auth proxy) keep being ignored as before. A presented-but-wrong token is
    // rejected outright: bouncing an API client to the login page helps nobody.
    if let Some(expected) = state.api_token.as_ref()
        && let Some(presented) = bearer_token(req.headers())
    {
        if expected.matches(presented) {
            req.extensions_mut().insert(BearerAuthed);
            return next.run(req).await;
        }
        return (StatusCode::UNAUTHORIZED, "invalid API token").into_response();
    }
    let Some(auth) = state.auth.as_ref() else {
        return next.run(req).await; // authentication disabled
    };
    // /logout deliberately requires a session: combined with SameSite=Lax
    // (which withholds the cookie on cross-site POSTs), a page elsewhere
    // can't log the user out — its POST arrives unauthenticated and bounces
    // to /login without touching the victim's cookie.
    let path = req.uri().path();
    if path == "/login" || path.starts_with("/assets/") {
        return next.run(req).await;
    }
    if request_is_authenticated(auth, req.headers()) {
        return next.run(req).await;
    }
    // htmx follows HX-Redirect with a client-side navigation; a plain browser
    // request gets a normal redirect to the login page.
    if is_htmx_request(req.headers()) {
        return (StatusCode::UNAUTHORIZED, [("HX-Redirect", "/login")]).into_response();
    }
    Redirect::to("/login").into_response()
}

/// Request-extension marker: this request was authenticated by the API token.
/// The CSRF guard keys off it — a bearer header is attached deliberately by
/// the client, never automatically by a browser, so CSRF doesn't apply.
#[derive(Clone, Copy)]
struct BearerAuthed;

/// The token of an `Authorization: Bearer <token>` header, if present.
fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
}

/// Whether the request carries a valid session cookie for `auth`.
pub(super) fn request_is_authenticated(auth: &Auth, headers: &HeaderMap) -> bool {
    headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .and_then(|cookies| auth::cookie_value(cookies, auth::COOKIE_NAME))
        .is_some_and(|token| auth.token_valid(token, now_unix_secs()))
}

/// CSRF guard for the state-changing POST endpoints: require the
/// `HX-Request: true` header htmx adds to every request it issues. A cross-site
/// HTML form can't set custom headers, and setting one from a script makes the
/// request preflight-checked — which fails, since we never answer CORS
/// preflights. Same-origin htmx buttons are unaffected. Bearer-authenticated
/// requests (see [`BearerAuthed`]) are exempt.
pub(super) async fn require_htmx(req: Request, next: Next) -> Response {
    if req.extensions().get::<BearerAuthed>().is_some() || is_htmx_request(req.headers()) {
        next.run(req).await
    } else {
        (
            StatusCode::FORBIDDEN,
            "rejected: not an htmx request (missing HX-Request header)",
        )
            .into_response()
    }
}

fn is_htmx_request(headers: &HeaderMap) -> bool {
    headers
        .get("hx-request")
        .is_some_and(|v| v.as_bytes() == b"true")
}

/// CSRF guard for the terminal. The same-origin policy does not apply to
/// WebSockets and a handshake cannot carry the htmx header, so any page open in
/// the browser could connect. But the browser names that page in `Origin`.
/// Bearer-authenticated requests (see [`BearerAuthed`]) are exempt.
pub(super) async fn require_same_origin(req: Request, next: Next) -> Response {
    let headers = req.headers();
    if req.extensions().get::<BearerAuthed>().is_some() || is_same_origin(headers) {
        return next.run(req).await;
    }
    tracing::warn!(
        origin = ?headers.get(header::ORIGIN),
        host = ?headers.get(header::HOST),
        "terminal connection rejected: it came from another site, or a reverse proxy \
         does not forward the Host header"
    );
    (
        StatusCode::FORBIDDEN,
        "rejected: Origin does not match Host",
    )
        .into_response()
}

/// Whether `Origin` and `Host` name the same host and port. The scheme may
/// differ, since a TLS proxy talks plain http to us. Only browsers send `Origin`;
/// a request without it passes.
fn is_same_origin(headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    let host = headers.get(header::HOST).and_then(|v| v.to_str().ok());
    let origin = origin.to_str().ok().and_then(|v| v.split_once("://"));
    let (Some((scheme, authority)), Some(host)) = (origin, host) else {
        return false;
    };
    // A browser omits the default port, a proxy may add it.
    let default_port = if scheme == "https" { ":443" } else { ":80" };
    let strip = |s: &str| {
        s.strip_suffix(default_port)
            .unwrap_or(s)
            .to_ascii_lowercase()
    };
    strip(authority) == strip(host)
}

/// Run the handler in a task of its own. hyper drops a handler as soon as its
/// client disconnects, and a stack restart would then end between two containers,
/// with the stack left stopped.
pub(super) async fn finish_without_client(req: Request, next: Next) -> Response {
    match tokio::spawn(next.run(req)).await {
        Ok(resp) => resp,
        Err(err) => {
            tracing::error!(%err, "action handler panicked");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response()
        }
    }
}

/// Host-header allowlist, a guard against DNS rebinding (where the attacker's
/// page *is* same-origin, so the htmx-header check above can't help). Active
/// only when hosts are configured; localhost forms always pass so local access
/// keeps working alongside a configured LAN hostname.
pub(super) async fn check_host(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    if host_allowed(req.headers(), &state.allowed_hosts) {
        next.run(req).await
    } else {
        (StatusCode::FORBIDDEN, "rejected: Host not allowed").into_response()
    }
}

fn host_allowed(headers: &HeaderMap, allowed: &[String]) -> bool {
    if allowed.is_empty() {
        return true;
    }
    let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let host = host_without_port(host.trim()).to_ascii_lowercase();
    matches!(host.as_str(), "localhost" | "127.0.0.1" | "::1") || allowed.contains(&host)
}

/// The hostname part of a `Host` header value: strips a `:port` suffix and the
/// brackets of an IPv6 literal (`[::1]:8080` → `::1`).
fn host_without_port(host: &str) -> &str {
    if let Some(rest) = host.strip_prefix('[') {
        rest.split(']').next().unwrap_or(rest)
    } else {
        host.rsplit_once(':').map_or(host, |(h, _)| h)
    }
}

/// Normalize the configured Host allowlist for [`AppState::allowed_hosts`]:
/// trim, drop empties, lowercase, strip ports/brackets.
pub fn normalize_allowed_hosts(hosts: &[String]) -> Arc<[String]> {
    hosts
        .iter()
        .map(|h| host_without_port(h.trim()).to_ascii_lowercase())
        .filter(|h| !h.is_empty())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_origin_compares_host_and_port() {
        let same = |origin: &str, host: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::ORIGIN, origin.parse().unwrap());
            headers.insert(header::HOST, host.parse().unwrap());
            is_same_origin(&headers)
        };
        assert!(same("http://dockhost.lan:8080", "dockhost.lan:8080"));
        assert!(same("http://[::1]:8080", "[::1]:8080"));
        // Behind a TLS proxy.
        assert!(same("https://dockdoe.example", "dockdoe.example"));
        assert!(same("https://dockdoe.example", "DockDoe.example:443"));

        assert!(!same("http://dockhost.lan:9000", "dockhost.lan:8080"));
        assert!(!same("http://dockhost.lan", "dockhost.lan:8080"));
        assert!(!same("https://dockdoe.example.net", "dockdoe.example"));
        // A proxy that sends its own upstream name.
        assert!(!same("https://dockdoe.example", "dockdoe:8080"));
    }

    #[test]
    fn bearer_token_parses_only_the_bearer_scheme() {
        let with = |value: &str| {
            let mut h = HeaderMap::new();
            h.insert(header::AUTHORIZATION, value.parse().unwrap());
            h
        };
        assert_eq!(bearer_token(&with("Bearer hub-secret")), Some("hub-secret"));
        // Other schemes (e.g. Basic from an auth proxy) are not ours to judge.
        assert_eq!(bearer_token(&with("Basic dXNlcjpwdw==")), None);
        assert_eq!(bearer_token(&with("bearer hub-secret")), None);
        assert_eq!(bearer_token(&with("Bearer")), None);
        assert_eq!(bearer_token(&HeaderMap::new()), None);
    }

    #[test]
    fn htmx_header_is_required_verbatim() {
        let mut headers = HeaderMap::new();
        assert!(!is_htmx_request(&headers));
        headers.insert("hx-request", "false".parse().unwrap());
        assert!(!is_htmx_request(&headers));
        headers.insert("hx-request", "true".parse().unwrap());
        assert!(is_htmx_request(&headers));
    }

    #[test]
    fn host_without_port_handles_ipv4_ipv6_and_bare_names() {
        assert_eq!(host_without_port("example.com:8080"), "example.com");
        assert_eq!(host_without_port("example.com"), "example.com");
        assert_eq!(host_without_port("127.0.0.1:8080"), "127.0.0.1");
        assert_eq!(host_without_port("[::1]:8080"), "::1");
        assert_eq!(host_without_port("[2001:db8::1]"), "2001:db8::1");
    }

    #[test]
    fn host_allowlist_permits_localhost_and_configured_names_only() {
        let allowed = normalize_allowed_hosts(&[" DockHost.lan:8080 ".to_string()]);
        let host = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::HOST, value.parse().unwrap());
            headers
        };

        // Disabled check lets anything through, even a missing Host header.
        assert!(host_allowed(&HeaderMap::new(), &[]));

        assert!(host_allowed(&host("dockhost.lan"), &allowed));
        assert!(host_allowed(&host("DockHost.lan:9000"), &allowed));
        assert!(host_allowed(&host("localhost:8080"), &allowed));
        assert!(host_allowed(&host("127.0.0.1"), &allowed));
        assert!(host_allowed(&host("[::1]:8080"), &allowed));

        assert!(!host_allowed(&host("attacker.example"), &allowed));
        assert!(!host_allowed(&HeaderMap::new(), &allowed));
    }
}
