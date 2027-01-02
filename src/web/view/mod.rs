//! HTML rendering with maud: the page frame, the dashboard and the login form.

pub(super) mod containers;
pub(super) mod format;
pub(super) mod logs;
pub(super) mod ports;

use maud::{DOCTYPE, Markup, html};

use super::AppState;
use super::charts::HISTORY_RANGES;
use crate::config::OverviewConfig;
use crate::model::{ContainerMetrics, ContainerState, Dashboard};
use crate::store::MetricPoint;
use containers::{ContainerCounts, container_counts_metric, container_section, stack_key};
use format::fmt_age;
use ports::PortLinks;

/// Per-request render context: which host's pages we're building, and how its
/// published-port pills link out. Threaded through the `maud` helpers so every
/// in-page link is host-scoped (`/host/{host}/…`).
pub(super) struct Render<'a> {
    pub(super) host: &'a str,
    pub(super) links: &'a PortLinks,
    /// Whether this host is read-only (action buttons + terminal disabled).
    pub(super) read_only: bool,
}

/// One container's slice of the dashboard overview discs, serialized to JSON
/// for both the page seed and the `overview` SSE event.
#[derive(serde::Serialize)]
struct OverviewEntry<'a> {
    id: &'a str,
    name: &'a str,
    stack: Option<&'a str>,
    cpu: Option<f64>,
    mem: Option<u64>,
    /// Exited or dead — drawn as a red-rimmed hollow sector so an outage is
    /// visible at a glance (mirrors the table's red state badge). Not set for a
    /// container that was stopped on request; its sector stays empty.
    down: bool,
}

/// The overview payload: snapshot timestamp plus the container list in the
/// same deterministic order as the container table (stacks alphabetically,
/// standalone last, names within) so a sector keeps its angular position.
pub(super) fn overview_json(dash: &Dashboard) -> String {
    let mut containers: Vec<&ContainerMetrics> = dash.containers.iter().collect();
    containers.sort_by(|a, b| {
        stack_key(a)
            .cmp(&stack_key(b))
            .then_with(|| a.name.cmp(&b.name))
    });
    let entries: Vec<OverviewEntry<'_>> = containers
        .iter()
        .map(|c| OverviewEntry {
            id: &c.id,
            name: &c.name,
            stack: c.stack.as_deref(),
            cpu: c.cpu_percent,
            mem: c.mem_used,
            down: matches!(c.state, ContainerState::Exited | ContainerState::Dead),
        })
        .collect();
    let payload = serde_json::json!({
        "ts_ms": dash.generated_at_unix_ms,
        "containers": entries,
    });
    // `<` can only occur inside JSON strings, so escaping it globally keeps a
    // hostile container name from closing the inline `<script>` seed block.
    payload.to_string().replace('<', "\\u003c")
}

/// Full HTML shell shared by every page: the live host header, the page's main
/// content, and the chart machinery. `live_url` is the SSE endpoint the charts
/// subscribe to; `seed` pre-fills them with history; `backfill_url` is the JSON
/// endpoint `live.js` uses to close chart gaps before reconnecting.
// `main_content` is moved in by builder convention — callers hand off a
// freshly-built fragment they no longer need.
#[allow(
    clippy::needless_pass_by_value,
    clippy::too_many_arguments,
    reason = "page assembly genuinely needs all of these inputs"
)]
pub(super) fn shell(
    state: &AppState,
    host: &str,
    snapshot: Option<&Dashboard>,
    main_content: Markup,
    seed: &[MetricPoint],
    live_url: &str,
    backfill_url: &str,
    terminal: bool,
) -> Markup {
    let auth_enabled = state.auth.is_some();
    let seed_json = serde_json::to_string(seed).unwrap_or_else(|_| "[]".to_string());
    // The history endpoints mirror the backfill endpoints by design — same
    // entity, same path shape — so the URL is derived instead of threaded
    // through every page handler.
    let history_url = backfill_url.replacen("/api/metrics/", "/api/history/", 1);
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                title { "DockDoe" }
                // Two favicon variants picked by the browser's tab-bar theme:
                // the dark mark for light chrome, the white one for dark.
                link rel="icon" type="image/svg+xml" href="/assets/dockdoe.svg"
                    media="(prefers-color-scheme: light)";
                link rel="icon" type="image/svg+xml" href="/assets/dockdoe-white.svg"
                    media="(prefers-color-scheme: dark)";
                link rel="stylesheet" href="/assets/vendor/uPlot.min.css";
                @if terminal {
                    link rel="stylesheet" href="/assets/vendor/xterm.css";
                }
                link rel="stylesheet" href="/assets/dockdoe.css";
            }
            body {
                header.host id="host-header" {
                    (host_header_inner(snapshot, host, &state.host_order, auth_enabled))
                }
                main { (main_content) }
                // Error toast: filled by live.js on htmx request failures.
                // Lives outside the live regions so the 1s SSE swaps of
                // #containers / #detail-live can't wipe the message.
                div id="toast" role="alert" {}
                // History overlay, opened by the expand button on any chart
                // card and driven by history.js. The inner .history-body
                // covers the whole dialog so a click landing on the <dialog>
                // element itself can only mean the backdrop.
                dialog id="history-dialog" {
                    div.history-body {
                        div.history-head {
                            span.history-title id="history-title" {}
                            // Rendered from HISTORY_RANGES so the buttons,
                            // the server's accepted values and the deep-link
                            // validation (history.js checks these buttons)
                            // stay one list.
                            div.history-ranges id="history-ranges" {
                                @for (name, _) in HISTORY_RANGES {
                                    button type="button" data-range=(name) { (name) }
                                }
                            }
                            // Shown by history.js while a drag-selected
                            // window is displayed.
                            span.history-hint id="history-hint" {
                                "double-click to zoom out"
                            }
                            span.chart-readout id="history-readout" {}
                            button.history-close id="history-close" type="button"
                                aria-label="Close" { "✕" }
                        }
                        div id="history-chart" {}
                    }
                }
                script id="seed-data" type="application/json"
                    data-live-url=(live_url) data-backfill-url=(backfill_url)
                    data-history-url=(history_url) {
                    (maud::PreEscaped(seed_json))
                }
                script src="/assets/vendor/htmx.min.js" {}
                script src="/assets/vendor/uPlot.iife.min.js" {}
                script src="/assets/live.js" {}
                script src="/assets/overview.js" {}
                script src="/assets/history.js" {}
                @if terminal {
                    script src="/assets/vendor/xterm.js" {}
                    script src="/assets/vendor/addon-fit.js" {}
                    script src="/assets/terminal.js" {}
                }
            }
        }
    }
}

/// The dashboard body: the overview discs plus the live container table.
pub(super) fn dashboard_page(
    state: &AppState,
    host: &str,
    snapshot: Option<&Dashboard>,
    links: &PortLinks,
    read_only: bool,
) -> Markup {
    let r = Render {
        host,
        links,
        read_only,
    };
    let main = html! {
        (overview_section(&state.overview, host, snapshot))
        div id="containers" {
            @match snapshot {
                Some(d) => (container_section(&d.containers, d.cpu_count, &r)),
                None => p.empty { "Collecting first metrics sample…" },
            }
        }
    };
    // No uPlot charts here, so no metric seed or backfill endpoint; the SSE
    // stream drives the header, the container table and the overview discs.
    let live_url = format!("/host/{host}/events");
    shell(state, host, snapshot, main, &[], &live_url, "", false)
}

/// The dashboard overview: two radial "phosphor" discs (CPU + memory), one
/// sector per container, drawn by `overview.js` on the canvases below. The
/// section's data attributes hand the configured scales and the detail-page
/// URL prefix to the script; the inline JSON seed lets it paint the first
/// frame without waiting for the SSE stream.
fn overview_section(cfg: &OverviewConfig, host: &str, snapshot: Option<&Dashboard>) -> Markup {
    let seed = snapshot.map_or_else(|| "null".to_string(), overview_json);
    html! {
        section.charts.overview id="overview"
            data-container-url=(format!("/host/{host}/container/"))
            data-cpu-scale=(cfg.cpu_scale.as_str())
            data-mem-scale=(cfg.mem_scale.as_str())
            data-mem-cap=(cfg.mem_cap) {
            div.chart-card {
                div.chart-head {
                    span.chart-title { "CPU" }
                    // Filled by overview.js while hovering: "jellyfin · 5.8%".
                    span.chart-readout id="overview-readout-cpu" {}
                }
                div.overview-disc { canvas id="overview-cpu" {} }
            }
            div.chart-card {
                div.chart-head {
                    span.chart-title { "Memory" }
                    span.chart-readout id="overview-readout-mem" {}
                }
                div.overview-disc { canvas id="overview-mem" {} }
            }
            script id="overview-seed" type="application/json" { (maud::PreEscaped(seed)) }
        }
    }
}

/// Markup for a pair of live charts (CPU + memory). Data comes from `live.js`,
/// which reads the seed and live URL off the page.
fn charts_section(cpu_title: &str, mem_title: &str) -> Markup {
    html! {
        section.charts {
            div.chart-card {
                div.chart-head {
                    span.chart-title { (cpu_title) }
                    // Filled by live.js while hovering: "21:43:05 · 3.2%".
                    span.chart-readout id="readout-cpu" {}
                    button.chart-zoom type="button" data-metric="cpu"
                        title="Show history" aria-label="Show history" { "⤢" }
                }
                div id="chart-cpu" {}
            }
            div.chart-card {
                div.chart-head {
                    span.chart-title { (mem_title) }
                    span.chart-readout id="readout-mem" {}
                    button.chart-zoom type="button" data-metric="mem"
                        title="Show history" aria-label="Show history" { "⤢" }
                }
                div id="chart-mem" {}
            }
        }
    }
}

/// Network and disk-I/O charts: two dual-line cards (rx/read in blue,
/// tx/write in green), fed by `live.js` from the same SSE point stream as the
/// CPU/memory charts. The expand button opens the same history overlay, which
/// renders both directions with their own min–max bands.
fn io_charts_section() -> Markup {
    html! {
        section.charts {
            (io_chart_card("Network", "net", "rx", "tx"))
            (io_chart_card("Disk I/O", "disk", "read", "write"))
        }
    }
}

/// One dual-line I/O chart card: a title, a two-key colour legend, a hover
/// readout, the history-expand button, and the uPlot mount point
/// (`chart-net` / `chart-disk`).
fn io_chart_card(title: &str, key: &str, in_label: &str, out_label: &str) -> Markup {
    html! {
        div.chart-card {
            div.chart-head {
                span.chart-title { (title) }
                span.chart-legend {
                    span.k.in { (in_label) }
                    span.k.out { (out_label) }
                }
                span.chart-readout id=(format!("readout-{key}")) {}
                button.chart-zoom type="button" data-metric=(key)
                    title="Show history" aria-label="Show history" { "⤢" }
            }
            div id=(format!("chart-{key}")) {}
        }
    }
}

/// The brand mark in the header: the app icon followed by the wordmark. The
/// white icon variant is used because the UI is dark-themed throughout. `alt`
/// is empty — the adjacent "DockDoe" text already names the link.
fn brand() -> Markup {
    html! {
        a.brand href="/" {
            img.brand-icon src="/assets/dockdoe-white.svg" alt="";
            span.brand-name { "Dock" span { "Doe" } }
        }
    }
}

/// The standalone login page — deliberately minimal: the brand, a username and
/// password field, and a submit button. No header, charts, or live machinery,
/// so it needs none of the page scripts. `error` shows the failed-login notice.
pub(super) fn login_shell(error: bool) -> Markup {
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                title { "DockDoe — Log in" }
                link rel="icon" type="image/svg+xml" href="/assets/dockdoe.svg"
                    media="(prefers-color-scheme: light)";
                link rel="icon" type="image/svg+xml" href="/assets/dockdoe-white.svg"
                    media="(prefers-color-scheme: dark)";
                link rel="stylesheet" href="/assets/dockdoe.css";
            }
            body {
                // The wrapper is load-bearing: Proton Pass ignores a `body > form`
                // that holds 70% or more of the page's elements, taking it for an
                // ASP.NET-style form around the whole page, and then offers no
                // autofill for its fields.
                main.login-main {
                    form.login method="post" action="/login" {
                        (brand())
                        @if error {
                            p.login-error { "Invalid username or password." }
                        }
                        label."visually-hidden" for="username" { "Username" }
                        input #username type="text" name="username" placeholder="Username"
                            autocomplete="username" autofocus required;
                        label."visually-hidden" for="password" { "Password" }
                        input #password type="password" name="password" placeholder="Password"
                            autocomplete="current-password" required;
                        button type="submit" { "Log in" }
                    }
                }
            }
        }
    }
}

/// The inner content of the host header (everything HTMX swaps on each update).
/// `dash` is `None` before the first snapshot arrives — then only the brand and
/// host switcher show, no tally or timestamp.
pub(super) fn host_header_inner(
    dash: Option<&Dashboard>,
    host: &str,
    hosts: &[String],
    auth_enabled: bool,
) -> Markup {
    html! {
        (brand())
        (host_switch(host, hosts))
        @if let Some(d) = dash {
            (container_counts_metric(&ContainerCounts::of(&d.containers)))
        }
        span.spacer {}
        @if let Some(d) = dash {
            span.generated { "updated " (fmt_age(d.generated_at_unix_ms)) }
        }
        @if auth_enabled {
            (logout_button())
        }
    }
}

/// The header's logout control: a one-button POST form (styled as a link).
/// A GET link would let any cross-site `<img src=".../logout">` end the
/// session; a POST from elsewhere doesn't carry the SameSite=Lax cookie and
/// is turned away by the auth middleware instead.
fn logout_button() -> Markup {
    html! {
        form.logout-form method="post" action="/logout" {
            button.logout type="submit" title="Log out" { "Logout" }
        }
    }
}

/// The host switcher: one link per monitored host, the current one marked.
/// Rendered only when more than one host is configured (single-host setups have
/// nothing to switch between).
fn host_switch(current: &str, hosts: &[String]) -> Markup {
    html! {
        @if hosts.len() > 1 {
            nav.host-switch {
                @for h in hosts {
                    @if h == current {
                        span.host-tab.current { (h) }
                    } @else {
                        a.host-tab href=(format!("/host/{h}")) { (h) }
                    }
                }
            }
        }
    }
}

/// The multi-host landing page at `/`: a simple list of hosts to pick from.
/// Single-host setups never reach this (they redirect straight to the host).
pub(super) fn host_index_page(hosts: &[String], auth_enabled: bool) -> Markup {
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                title { "DockDoe" }
                link rel="icon" type="image/svg+xml" href="/assets/dockdoe.svg"
                    media="(prefers-color-scheme: light)";
                link rel="icon" type="image/svg+xml" href="/assets/dockdoe-white.svg"
                    media="(prefers-color-scheme: dark)";
                link rel="stylesheet" href="/assets/dockdoe.css";
            }
            body {
                header.host id="host-header" {
                    (brand())
                    span.spacer {}
                    @if auth_enabled {
                        (logout_button())
                    }
                }
                main {
                    section.host-list {
                        h2 { "Hosts" }
                        ul {
                            @for h in hosts {
                                li { a href=(format!("/host/{h}")) { (h) } }
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::model::HealthState;

    #[test]
    fn login_form_is_not_a_direct_child_of_body() {
        // Password managers skip a form that is the page itself (see login_shell).
        let html = login_shell(false).into_string();
        assert!(html.contains(r#"<body><main class="login-main"><form class="login""#));
    }

    #[test]
    fn overview_json_orders_and_escapes() {
        let c = |name: &str, stack: Option<&str>| ContainerMetrics {
            id: format!("id-{name}"),
            name: name.to_string(),
            image: "img".to_string(),
            state: ContainerState::Running,
            status: String::new(),
            health: HealthState::None,
            stack: stack.map(str::to_string),
            cpu_percent: Some(1.5),
            mem_used: Some(42),
            mem_limit: None,
            net_rx_bps: None,
            net_tx_bps: None,
            disk_read_bps: None,
            disk_write_bps: None,
            ports: Vec::new(),
        };
        let in_state = |mut c: ContainerMetrics, state| {
            c.state = state;
            c
        };
        let dash = Dashboard {
            generated_at_unix_ms: 1000,
            cpu_count: 4,
            containers: vec![
                in_state(c("zulu", None), ContainerState::Exited),
                in_state(c("web", Some("beta")), ContainerState::Stopped),
                c("<evil>", Some("alpha")),
                c("db", Some("beta")),
            ],
        };
        let json = overview_json(&dash);
        let v: serde_json::Value = serde_json::from_str(&json).expect("valid JSON");
        let names: Vec<&str> = v["containers"]
            .as_array()
            .expect("array")
            .iter()
            .map(|e| e["name"].as_str().expect("name"))
            .collect();
        // Stacks alphabetically, members by name, standalone last.
        assert_eq!(names, ["<evil>", "db", "web", "zulu"]);
        assert_eq!(v["ts_ms"], 1000);
        assert_eq!(v["containers"][1]["cpu"], 1.5);
        assert_eq!(v["containers"][1]["mem"], 42);
        assert_eq!(v["containers"][1]["stack"], "beta");
        // Only an exit nobody asked for is drawn as an outage.
        assert_eq!(v["containers"][2]["down"], false);
        assert_eq!(v["containers"][3]["down"], true);
        // No raw `<` survives — the seed can't close its <script> element.
        assert!(!json.contains('<'));
    }
}
