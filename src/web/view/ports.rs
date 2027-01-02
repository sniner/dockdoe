//! Published-port pills and where they link to.

use maud::{Markup, html};

use crate::model::Port;

/// How published-port pills link out, resolved per host from `public_host` and
/// the endpoint URL.
#[derive(Debug, Clone)]
pub enum PortLinks {
    /// The pill carries `data-port` and a `localhost` fallback href, which
    /// live.js rewrites to whatever host the browser is pointed at. The right
    /// default for the local host browsed directly on the Docker machine.
    Browser,
    /// A fixed host (IP or name) the published ports are reachable at — a remote
    /// host's address, or an override when the browsing host isn't where the
    /// ports live.
    Host(String),
    /// Render ports as plain, unlinked pills — for setups reachable only through
    /// a proxy, where no direct `host:port` link works from the browser.
    Off,
}

impl PortLinks {
    /// Resolve the port-link mode for a host: an explicit `public_host` wins
    /// (`off`/`none`/`-` → no links, otherwise a fixed host); failing that, the
    /// host parsed from a `tcp`/`http`/`https` endpoint URL; failing that (a unix
    /// socket — the local host), the browsing host.
    #[must_use]
    pub fn from_config(public_host: Option<&str>, docker_url: &str) -> Self {
        if let Some(s) = public_host.map(str::trim).filter(|s| !s.is_empty()) {
            return if s.eq_ignore_ascii_case("off") || s.eq_ignore_ascii_case("none") || s == "-" {
                PortLinks::Off
            } else {
                PortLinks::Host(s.to_string())
            };
        }
        endpoint_host(docker_url).map_or(PortLinks::Browser, PortLinks::Host)
    }
}

/// The host part of a `tcp`/`http`/`https` Docker endpoint URL (for deriving the
/// default port-link host). `None` for a unix socket or a bare path.
fn endpoint_host(url: &str) -> Option<String> {
    let rest = ["tcp://", "http://", "https://"]
        .iter()
        .find_map(|scheme| url.strip_prefix(scheme))?;
    // IPv6 literal: keep everything inside the brackets.
    if let Some(after) = rest.strip_prefix('[') {
        return after.split(']').next().map(str::to_string);
    }
    let host = rest.split(['/', ':']).next().unwrap_or("");
    (!host.is_empty()).then(|| host.to_string())
}

/// All ports for the container detail page: every published port as a blue
/// link to the browsing host, every internal-only port as a muted,
/// non-clickable pill. Renders nothing when the container exposes no ports.
pub(super) fn port_pills(ports: &[Port], links: &PortLinks) -> Markup {
    if ports.is_empty() {
        return html! {};
    }
    html! {
        span.ports {
            @for p in ports {
                @match p.public {
                    Some(_) => (port_link(p, true, links)),
                    None => span.port-pill.muted
                        title="exposed inside Docker, not published to the host" {
                        (p.private) (proto_suffix(&p.proto))
                    },
                }
            }
        }
    }
}

/// Compact published-port chips for the dense tables: the first two host ports
/// as links, any remainder collapsed into a neutral "+N" chip (the rest are
/// listed in its tooltip). Internal-only ports are omitted here — they show on
/// the detail page. Renders nothing without any published port.
pub(super) fn port_chips(ports: &[Port], links: &PortLinks) -> Markup {
    const SHOWN: usize = 2;
    let published: Vec<&Port> = ports.iter().filter(|p| p.public.is_some()).collect();
    if published.is_empty() {
        return html! {};
    }
    html! {
        span.ports {
            @for p in published.iter().take(SHOWN) { (port_link(p, false, links)) }
            @if published.len() > SHOWN {
                span.port-more title=(overflow_list(&published[SHOWN..])) {
                    "+" (published.len() - SHOWN)
                }
            }
        }
    }
}

/// A blue pill for one published port. `full` adds the "→ container-port" detail
/// used on the container page; the dense tables show only the host port.
///
/// Whether it is a link, and to where, follows the host's [`PortLinks`]:
/// - [`PortLinks::Browser`]: a `localhost` href plus `data-port`, which live.js
///   rewrites to the actual browsing host (the only place the real hostname is
///   known).
/// - [`PortLinks::Host`]: a link straight to the configured host — for when the
///   browsing host is a proxy but the Docker host is reachable directly.
/// - [`PortLinks::Off`]: an unlinked pill, for proxy-only setups where no direct
///   `host:port` link works.
fn port_link(p: &Port, full: bool, links: &PortLinks) -> Markup {
    let public = p.public.expect("port_link called on an unpublished port");
    let title = format!("host {public} → container {}/{}", p.private, p.proto);
    let label = html! {
        (public)
        @if full { " → " (p.private) }
        (proto_suffix(&p.proto))
    };
    match links {
        PortLinks::Off => html! {
            span.port-pill title=(title) { (label) }
        },
        PortLinks::Host(host) => html! {
            a.port-pill target="_blank" rel="noopener"
                href=(format!("http://{host}:{public}")) title=(title) { (label) }
        },
        PortLinks::Browser => html! {
            a.port-pill data-port=(public) target="_blank" rel="noopener"
                href=(format!("http://localhost:{public}")) title=(title) { (label) }
        },
    }
}

/// "/udp" / "/sctp" suffix for non-TCP ports; empty for plain TCP, which is the
/// overwhelming default and would only add noise.
fn proto_suffix(proto: &str) -> String {
    if proto == "tcp" {
        String::new()
    } else {
        format!("/{proto}")
    }
}

/// Space-separated list of published ports for the "+N" chip's tooltip.
fn overflow_list(rest: &[&Port]) -> String {
    rest.iter()
        .filter_map(|p| {
            p.public
                .map(|public| format!("{public}{}", proto_suffix(&p.proto)))
        })
        .collect::<Vec<_>>()
        .join("  ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn port_links_from_config_resolves_each_case() {
        let unix = "unix:///var/run/docker.sock";
        let host = |pub_host, url| match PortLinks::from_config(pub_host, url) {
            PortLinks::Host(h) => h,
            other => panic!("expected Host, got {other:?}"),
        };

        // An explicit public_host wins over the endpoint URL.
        assert!(matches!(
            PortLinks::from_config(Some("off"), unix),
            PortLinks::Off
        ));
        assert!(matches!(
            PortLinks::from_config(Some("OFF"), unix),
            PortLinks::Off
        ));
        assert!(matches!(
            PortLinks::from_config(Some("none"), unix),
            PortLinks::Off
        ));
        assert!(matches!(
            PortLinks::from_config(Some("-"), unix),
            PortLinks::Off
        ));
        assert_eq!(host(Some(" 192.168.1.50 "), unix), "192.168.1.50");

        // No usable public_host: a unix socket falls back to the browsing host.
        assert!(matches!(
            PortLinks::from_config(None, unix),
            PortLinks::Browser
        ));
        assert!(matches!(
            PortLinks::from_config(Some(""), unix),
            PortLinks::Browser
        ));
        assert!(matches!(
            PortLinks::from_config(Some("  "), unix),
            PortLinks::Browser
        ));

        // No public_host: derive from a tcp/http/https endpoint's host.
        assert_eq!(host(None, "tcp://nas.lan:2375"), "nas.lan");
        assert_eq!(
            host(None, "https://docker.example.com:2376/"),
            "docker.example.com"
        );
        assert_eq!(host(None, "http://10.0.0.5:2375"), "10.0.0.5");
        assert_eq!(host(None, "tcp://[::1]:2375"), "::1");
    }
}
