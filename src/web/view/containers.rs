//! Container tables, and the detail views of containers and stacks.

use std::collections::BTreeMap;

use maud::{Markup, html};

use super::format::{fmt_bytes, short_image, state_name};
use super::logs::LOG_TAIL_LINES;
use super::ports::{PortLinks, port_chips, port_pills};
use super::{Render, charts_section, io_charts_section};
use crate::model::{ContainerMetrics, ContainerState, HealthState};

pub(super) fn stack_key(c: &ContainerMetrics) -> StackKey<'_> {
    match &c.stack {
        Some(name) => StackKey::Named(name),
        None => StackKey::Standalone,
    }
}

/// Body of a single-container detail page.
pub(in crate::web) fn container_detail_main(c: &ContainerMetrics, r: &Render) -> Markup {
    let host = r.host;
    html! {
        section.detail-head {
            div.detail-title {
                a.back href=(format!("/host/{host}")) { "← Dashboard" }
                h1 { (c.name) }
                @if let Some(stack) = &c.stack {
                    a.stack-pill href=(format!("/host/{host}/stack/{stack}")) { (stack) }
                }
            }
            (action_buttons(host, &c.id, r.read_only))
        }
        // Live region: swapped wholesale by the `detail` SSE event so state and
        // facts track reality. The charts below are left untouched.
        div id="detail-live" { (container_detail_live(c, r.links)) }
        (charts_section(&format!("{} · CPU", c.name), &format!("{} · Memory", c.name)))
        (io_charts_section())
        section.panel {
            div.panel-head {
                h3 { "Logs " span.count { "(last " (LOG_TAIL_LINES) " lines)" } }
                button.refresh type="button"
                    hx-get=(format!("/host/{host}/api/container/{}/logs", c.id))
                    hx-target="#logs" hx-swap="innerHTML" { "↻ Refresh" }
            }
            pre.logs id="logs"
                hx-get=(format!("/host/{host}/api/container/{}/logs", c.id))
                hx-trigger="load" hx-swap="innerHTML" { "Loading logs…" }
        }
        (terminal_panel(c, host, r.read_only))
    }
}

/// The interactive terminal panel. Connects lazily (a shell is a real process,
/// so we don't spawn one on every page view) and only for running containers;
/// `terminal.js` opens the WebSocket on "Connect". The `⛶` button toggles a
/// fullscreen class on the panel. Stopped containers get a disabled note.
fn terminal_panel(c: &ContainerMetrics, host: &str, read_only: bool) -> Markup {
    let interactive = c.state == ContainerState::Running && !read_only;
    html! {
        section.panel.terminal id="terminal" data-ws=(format!("/host/{host}/ws/container/{}/exec", c.id)) {
            div.panel-head {
                h3 { "Terminal" }
                @if interactive {
                    div.term-controls {
                        input.term-cmd type="text" value="/bin/sh"
                            aria-label="Command" spellcheck="false" autocapitalize="off";
                        button.term-connect type="button" { "Connect" }
                        button.term-fs type="button" title="Toggle fullscreen"
                            aria-label="Toggle fullscreen" { "⛶" }
                    }
                }
            }
            @if interactive {
                div.term-view id="term-view" {}
            } @else if read_only {
                p.empty { "This host is read-only — the terminal is disabled." }
            } @else {
                p.empty { "Container is not running." }
            }
        }
    }
}

/// The shared table header of every container table. The column classes carry
/// fixed widths (see dockdoe.css), so tables in different stack sections line
/// up with each other — keep this the single definition.
fn container_table_head() -> Markup {
    html! {
        thead {
            tr {
                th { "Container" }
                th.col-image { "Image" }
                th.col-state { "State" }
                th.num.col-cpu { "CPU" }
                th.num.col-mem { "Memory" }
                th.actions-col { "Actions" }
            }
        }
    }
}

/// A stack's member containers as a table (live region on the stack page).
pub(in crate::web) fn stack_members_table(
    members: &[&ContainerMetrics],
    cpu_count: usize,
    r: &Render,
) -> Markup {
    html! {
        section.stack {
            table {
                (container_table_head())
                tbody {
                    @for c in members { (container_row(c, cpu_count, r)) }
                }
            }
        }
    }
}

/// The live-updating part of a container detail page: state badge, health, and
/// the facts grid. Re-rendered and pushed via the `detail` SSE event.
pub(in crate::web) fn container_detail_live(c: &ContainerMetrics, links: &PortLinks) -> Markup {
    html! {
        div.status-line {
            span.badge.(state_name(c.state)) { (state_name(c.state)) }
            (health_marker(c.health))
            (port_pills(&c.ports, links))
        }
        section.facts {
            (fact("Image", short_image(&c.image)))
            (fact("Container ID", &c.id.chars().take(12).collect::<String>()))
            (fact("Status", &c.status))
            (fact(
                "Memory limit",
                &c.mem_limit.map_or_else(|| "—".to_string(), fmt_bytes),
            ))
        }
    }
}

/// Body of a stack detail page: aggregate charts, stack actions, and the
/// stack's containers.
pub(in crate::web) fn stack_detail_main(
    name: &str,
    members: &[ContainerMetrics],
    cpu_count: usize,
    r: &Render,
) -> Markup {
    let host = r.host;
    html! {
        section.detail-head {
            div.detail-title {
                a.back href=(format!("/host/{host}")) { "← Dashboard" }
                h1 { (name) }
                span.count { "(" (members.len()) ")" }
            }
            (stack_action_buttons(host, name, r.read_only))
        }
        (charts_section(
            &format!("{name} · CPU (sum)"),
            &format!("{name} · Memory (sum)"),
        ))
        (io_charts_section())
        // Live region: the `containers` SSE event swaps the member table so its
        // states/metrics track reality.
        div id="containers" { (stack_members_table(&members.iter().collect::<Vec<_>>(), cpu_count, r)) }
        section.panel {
            div.panel-head {
                h3 { "compose.yml" }
                button.refresh type="button"
                    hx-get=(format!("/host/{host}/api/stack/{name}/compose"))
                    hx-target="#compose" hx-swap="innerHTML" { "↻ Refresh" }
            }
            div id="compose"
                hx-get=(format!("/host/{host}/api/stack/{name}/compose"))
                hx-trigger="load" hx-swap="innerHTML" { "Loading…" }
        }
    }
}

/// Start/stop/restart-all buttons for a whole stack.
pub(in crate::web) fn stack_action_buttons(host: &str, name: &str, read_only: bool) -> Markup {
    html! {
        span.actions title=[read_only.then_some("host is read-only")] {
            button.act.start type="button" disabled[read_only]
                hx-post=(format!("/host/{host}/api/stack/{name}/start"))
                hx-target="closest .actions" hx-swap="outerHTML"
                title="Start all" { "▶" }
            button.act.restart type="button" disabled[read_only]
                hx-post=(format!("/host/{host}/api/stack/{name}/restart"))
                hx-target="closest .actions" hx-swap="outerHTML"
                hx-confirm=(format!("Restart all containers in {name}?"))
                title="Restart all" { "⟳" }
            button.act.stop type="button" disabled[read_only]
                hx-post=(format!("/host/{host}/api/stack/{name}/stop"))
                hx-target="closest .actions" hx-swap="outerHTML"
                hx-confirm=(format!("Stop all containers in {name}?"))
                title="Stop all" { "■" }
        }
    }
}

/// A labelled fact for the detail meta grid.
fn fact(label: &str, value: &str) -> Markup {
    html! {
        div.fact {
            span.fact-label { (label) }
            span.fact-value { (value) }
        }
    }
}

/// Container tally for the header, bucketed the way the badge colours are:
/// running (green), exited (red), stopped and everything else (grey), the
/// latter lumped as "other".
#[derive(Debug, PartialEq, Eq)]
pub(super) struct ContainerCounts {
    total: usize,
    running: usize,
    exited: usize,
    stopped: usize,
    other: usize,
    unhealthy: usize,
}

impl ContainerCounts {
    pub(super) fn of(containers: &[ContainerMetrics]) -> Self {
        let mut counts = ContainerCounts {
            total: containers.len(),
            running: 0,
            exited: 0,
            stopped: 0,
            other: 0,
            unhealthy: 0,
        };
        for c in containers {
            match c.state {
                ContainerState::Running => counts.running += 1,
                ContainerState::Exited => counts.exited += 1,
                ContainerState::Stopped => counts.stopped += 1,
                _ => counts.other += 1,
            }
            if c.health == HealthState::Unhealthy {
                counts.unhealthy += 1;
            }
        }
        counts
    }
}

/// The header's container tally. Zero buckets are omitted ("0 exited" is
/// noise), except running — "0 running" is exactly the alarm worth seeing.
pub(super) fn container_counts_metric(counts: &ContainerCounts) -> Markup {
    html! {
        div.metric {
            span.label { "Containers" }
            span.value {
                (counts.total)
                span.count-ok { " · " (counts.running) " running" }
                @if counts.exited > 0 {
                    span.count-err { " · " (counts.exited) " exited" }
                }
                @if counts.stopped > 0 {
                    span.count-idle { " · " (counts.stopped) " stopped" }
                }
                @if counts.other > 0 {
                    span.count-idle { " · " (counts.other) " other" }
                }
                @if counts.unhealthy > 0 {
                    span.count-err { " · " (counts.unhealthy) " unhealthy" }
                }
            }
        }
    }
}

/// Render all containers, grouped by compose stack. Standalone containers
/// (no compose project) are grouped last under "Standalone".
pub(in crate::web) fn container_section(
    containers: &[ContainerMetrics],
    cpu_count: usize,
    r: &Render,
) -> Markup {
    if containers.is_empty() {
        return html! { p.empty { "No containers found." } };
    }

    // BTreeMap keyed so that named stacks sort alphabetically and standalone
    // (None) sorts last; members within each stack are sorted by name.
    let mut groups: BTreeMap<StackKey<'_>, Vec<&ContainerMetrics>> = BTreeMap::new();
    for c in containers {
        groups.entry(stack_key(c)).or_default().push(c);
    }
    for members in groups.values_mut() {
        members.sort_by(|a, b| a.name.cmp(&b.name));
    }

    html! {
        @for (key, members) in &groups {
            @let title = match key {
                StackKey::Named(name) => *name,
                StackKey::Standalone => "Standalone",
            };
            section.stack {
                h2 {
                    @match key {
                        StackKey::Named(name) => a.stack-link href=(format!("/host/{}/stack/{name}", r.host)) { (title) },
                        StackKey::Standalone => span { (title) },
                    }
                    " " span.count { "(" (members.len()) ")" }
                }
                table {
                    (container_table_head())
                    tbody {
                        @for c in members { (container_row(c, cpu_count, r)) }
                    }
                }
            }
        }
    }
}

/// One container table row. `cpu_count` scales the CPU bar: container CPU% is
/// per-core cumulative (a busy 4-core container reads 400%), so full bar =
/// the whole host, and the bar matches what the host CPU chart would show.
fn container_row(c: &ContainerMetrics, cpu_count: usize, r: &Render) -> Markup {
    html! {
        tr {
            td.name { a href=(format!("/host/{}/container/{}", r.host, c.id)) { (c.name) } }
            td.image { (short_image(&c.image)) }
            td {
                span.badge.(state_name(c.state)) { (state_name(c.state)) }
                (health_marker(c.health))
                (port_chips(&c.ports, r.links))
            }
            td.num {
                @match c.cpu_percent {
                    Some(pct) => {
                        (format!("{pct:.1}%"))
                        (bar(pct, cpu_count.max(1) as f64 * 100.0))
                    }
                    None => span style="color:var(--muted)" { "–" }
                }
            }
            td.num {
                @match c.mem_used {
                    Some(used) => {
                        (fmt_bytes(used))
                        @if let Some(limit) = c.mem_limit {
                            (bar(used as f64, limit as f64))
                        }
                    }
                    None => span style="color:var(--muted)" { "–" }
                }
            }
            td.actions-cell { (action_buttons(r.host, &c.id, r.read_only)) }
        }
    }
}

/// Start/stop/restart buttons for one container. Stateless so it can be reused
/// verbatim in the row and as the HTMX response after an action. Destructive
/// actions ask for confirmation.
pub(in crate::web) fn action_buttons(host: &str, id: &str, read_only: bool) -> Markup {
    html! {
        span.actions title=[read_only.then_some("host is read-only")] {
            button.act.start type="button" disabled[read_only]
                hx-post=(format!("/host/{host}/api/container/{id}/start"))
                hx-target="closest .actions" hx-swap="outerHTML"
                title="Start" { "▶" }
            button.act.restart type="button" disabled[read_only]
                hx-post=(format!("/host/{host}/api/container/{id}/restart"))
                hx-target="closest .actions" hx-swap="outerHTML"
                hx-confirm="Restart this container?"
                title="Restart" { "⟳" }
            button.act.stop type="button" disabled[read_only]
                hx-post=(format!("/host/{host}/api/container/{id}/stop"))
                hx-target="closest .actions" hx-swap="outerHTML"
                hx-confirm="Stop this container?"
                title="Stop" { "■" }
        }
    }
}

/// A horizontal fill bar; turns amber above 70% and red above 90%.
fn bar(value: f64, max: f64) -> Markup {
    let ratio = if max > 0.0 {
        (value / max).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let pct = ratio * 100.0;
    let class = if ratio >= 0.9 {
        "bar err"
    } else if ratio >= 0.7 {
        "bar warn"
    } else {
        "bar"
    };
    html! {
        span class=(class) { span style=(format!("width:{pct:.1}%")) {} }
    }
}

fn health_marker(health: HealthState) -> Markup {
    let (class, label) = match health {
        HealthState::Healthy => ("healthy", "● healthy"),
        HealthState::Unhealthy => ("unhealthy", "● unhealthy"),
        HealthState::Starting => ("starting", "● starting"),
        HealthState::None => return html! {},
    };
    html! { span class=(format!("health {class}")) { (label) } }
}

/// Key that sorts named stacks alphabetically before standalone containers.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::web) enum StackKey<'a> {
    Named(&'a str),
    Standalone,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn container_counts_bucket_by_state_and_health() {
        let c = |state, health| ContainerMetrics {
            id: "x".to_string(),
            name: "c-x".to_string(),
            image: "img".to_string(),
            state,
            status: String::new(),
            health,
            stack: None,
            cpu_percent: None,
            mem_used: None,
            mem_limit: None,
            net_rx_bps: None,
            net_tx_bps: None,
            disk_read_bps: None,
            disk_write_bps: None,
            ports: Vec::new(),
        };
        let containers = [
            c(ContainerState::Running, HealthState::Healthy),
            c(ContainerState::Running, HealthState::Unhealthy),
            c(ContainerState::Exited, HealthState::None),
            c(ContainerState::Stopped, HealthState::None),
            c(ContainerState::Paused, HealthState::None),
            c(ContainerState::Created, HealthState::None),
        ];
        assert_eq!(
            ContainerCounts::of(&containers),
            ContainerCounts {
                total: 6,
                running: 2,
                exited: 1,
                stopped: 1,
                other: 2,
                unhealthy: 1,
            }
        );
        assert_eq!(
            ContainerCounts::of(&[]),
            ContainerCounts {
                total: 0,
                running: 0,
                exited: 0,
                stopped: 0,
                other: 0,
                unhealthy: 0,
            }
        );
    }

    #[test]
    fn stack_key_sorts_standalone_last() {
        let mut keys = vec![
            StackKey::Standalone,
            StackKey::Named("alpha"),
            StackKey::Named("beta"),
        ];
        keys.sort();
        assert_eq!(
            keys,
            vec![
                StackKey::Named("alpha"),
                StackKey::Named("beta"),
                StackKey::Standalone,
            ]
        );
    }
}
