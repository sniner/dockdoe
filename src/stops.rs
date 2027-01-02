//! Tells a container that was stopped on request from one that ended by itself.
//!
//! Docker reports both as `exited`. The daemon does record the difference (it
//! needs it for `restart: unless-stopped`), but its API does not expose it. The
//! exit code is no substitute: a crashing program can return 0. What the API
//! does offer is the `stop` event, sent only after a requested stop succeeded.
//! So [`listen`] records these events, and the collector reports an exited
//! container as stopped only if one was recorded for that exit.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use anyhow::Result;
use futures_util::StreamExt;
use tracing::{debug, warn};

use crate::docker::{DockerHandle, StopEvent};
use crate::store::Store;

/// Pause before subscribing again after the event stream ended.
const RETRY: Duration = Duration::from_secs(10);

/// Subscribe again after this long without an event. A TCP connection that was
/// dropped without notice looks the same as a quiet host.
const IDLE: Duration = Duration::from_secs(600);

/// The stop requests seen on one host: container id to the time of the latest
/// one, in Unix nanoseconds. Kept in the store so they survive a restart.
#[derive(Clone)]
pub struct Stops {
    host: String,
    store: Store,
    seen: Arc<Mutex<HashMap<String, i64>>>,
}

impl Stops {
    /// Load the stop requests recorded earlier for `host`.
    pub fn load(host: String, store: Store) -> Result<Self> {
        let seen = Arc::new(Mutex::new(store.container_stops(&host)?));
        Ok(Self { host, store, seen })
    }

    /// When the container was last stopped on request, in Unix nanoseconds.
    pub fn requested_at(&self, id: &str) -> Option<i64> {
        self.lock().get(id).copied()
    }

    /// Record a stop request. An event that is already known, or older than the
    /// recorded one, changes nothing: every new subscription repeats events.
    async fn record(&self, event: StopEvent) {
        {
            let mut seen = self.lock();
            if seen.get(&event.id).is_some_and(|&at| at >= event.at_ns) {
                return;
            }
            seen.insert(event.id.clone(), event.at_ns);
        }
        debug!(host = %self.host, id = %event.id, "container stopped on request");
        let (store, host) = (self.store.clone(), self.host.clone());
        let result = tokio::task::spawn_blocking(move || {
            store.insert_container_stop(&host, &event.id, event.at_ns)
        })
        .await;
        match result {
            Ok(Ok(())) => {}
            Ok(Err(err)) => warn!(err = %format!("{err:#}"), "storing a container stop failed"),
            Err(join_err) => warn!(%join_err, "storing a container stop panicked"),
        }
    }

    /// Forget containers that no longer exist. Blocks on the database.
    pub fn retain(&self, existing: &HashSet<&str>) -> Result<()> {
        let gone: Vec<String> = {
            let mut seen = self.lock();
            let gone = seen
                .keys()
                .filter(|id| !existing.contains(id.as_str()))
                .cloned()
                .collect();
            seen.retain(|id, _| existing.contains(id.as_str()));
            gone
        };
        self.store.delete_container_stops(&self.host, &gone)
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, i64>> {
        // Nothing that runs under the lock can leave the map half-updated.
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Record the stop events of one host, forever. Without access to the events (a
/// socket proxy may deny it) containers keep being reported as exited.
pub async fn listen(docker: DockerHandle, stops: Stops) {
    let mut warned = false;
    loop {
        let mut events = std::pin::pin!(docker.stop_events());
        while let Ok(next) = tokio::time::timeout(IDLE, events.next()).await {
            match next {
                Some(Ok(event)) => {
                    warned = false;
                    stops.record(event).await;
                }
                Some(Err(err)) => {
                    // Warn once, not on every retry.
                    if warned {
                        debug!(host = %stops.host, err = format!("{err:#}"), "reading Docker events failed");
                    } else {
                        warn!(host = %stops.host, err = format!("{err:#}"), "reading Docker events failed; \
                            stopped containers are shown as exited");
                        warned = true;
                    }
                    break;
                }
                None => break,
            }
        }
        tokio::time::sleep(RETRY).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicU8, Ordering};

    use axum::Json;
    use axum::body::Body;
    use axum::extract::{Path, Query, State};
    use axum::routing::get;
    use serde_json::json;

    use crate::config::HostConfig;
    use crate::docker::DockerClient;
    use crate::model::ContainerState;

    const HOST: &str = "local";
    /// 2026-01-02T03:04:06Z, just after the first `FinishedAt` of the fake daemon.
    const STOPPED_AT_NS: i64 = 1_767_323_046_000_000_000;

    fn event(id: &str, at_ns: i64) -> StopEvent {
        StopEvent {
            id: id.into(),
            at_ns,
        }
    }

    #[tokio::test]
    async fn recorded_stops_survive_a_restart_and_keep_the_latest() {
        let store = Store::open_in_memory().unwrap();
        let stops = Stops::load(HOST.into(), store.clone()).unwrap();
        stops.record(event("a", 20)).await;
        stops.record(event("a", 10)).await;
        stops.record(event("b", 5)).await;
        assert_eq!(stops.requested_at("a"), Some(20));

        let reloaded = Stops::load(HOST.into(), store.clone()).unwrap();
        assert_eq!(reloaded.requested_at("a"), Some(20));
        let other_host = Stops::load("nas".into(), store.clone()).unwrap();
        assert_eq!(other_host.requested_at("a"), None);

        reloaded.retain(&HashSet::from(["b"])).unwrap();
        assert_eq!(reloaded.requested_at("a"), None);
        let reloaded = Stops::load(HOST.into(), store).unwrap();
        assert_eq!(reloaded.requested_at("a"), None);
        assert_eq!(reloaded.requested_at("b"), Some(5));
    }

    /// A daemon with two exited containers, `asked` and `crashed`, both with exit
    /// code 0. It sends a stop event for `asked` only. The shared counter is the
    /// run `asked` is in: in run 1 it was started again and ended by itself.
    async fn fake_daemon(run: Arc<AtomicU8>) -> HostConfig {
        let list = || async {
            let c = |id: &str| {
                json!({"Id": id, "Names": [format!("/{id}")], "State": "exited",
                       "Status": "Exited (0) 2 hours ago"})
            };
            Json(json!([c("asked"), c("crashed")]))
        };
        let inspect = |State(run): State<Arc<AtomicU8>>, Path(id): Path<String>| async move {
            let finished = match run.load(Ordering::SeqCst) {
                0 => "2026-01-02T03:04:05.123456789Z",
                _ => "2026-01-03T08:00:00.000000001Z",
            };
            Json(
                json!({"Id": id, "State": {"Status": "exited", "ExitCode": 0,
                        "FinishedAt": finished}}),
            )
        };
        let events = |Query(query): Query<HashMap<String, String>>| async move {
            assert!(query["filters"].contains("stop"), "{query:?}");
            let line = json!({"Type": "container", "Action": "stop",
                              "Actor": {"ID": "asked"}, "timeNano": STOPPED_AT_NS});
            let first = futures_util::stream::iter([Ok::<_, std::io::Error>(format!("{line}\n"))]);
            Body::from_stream(first.chain(futures_util::stream::pending()))
        };
        let app = axum::Router::new()
            .route("/containers/json", get(list))
            .route("/containers/{id}/json", get(inspect))
            .route("/events", get(events))
            .with_state(run);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        toml::from_str(&format!("name = {HOST:?}\ndocker = \"tcp://{addr}\"")).unwrap()
    }

    #[tokio::test]
    async fn only_the_exit_a_stop_event_belongs_to_counts_as_stopped() {
        let run = Arc::new(AtomicU8::new(0));
        let cfg = fake_daemon(Arc::clone(&run)).await;
        let stops = Stops::load(HOST.into(), Store::open_in_memory().unwrap()).unwrap();
        let mut client = DockerClient::connect_from(&cfg, stops.clone()).unwrap();

        // No event read yet.
        let states = |containers: Vec<crate::model::ContainerMetrics>| {
            containers.iter().map(|c| c.state).collect::<Vec<_>>()
        };
        let before = client.collect().await.unwrap();
        assert_eq!(states(before), [ContainerState::Exited; 2]);

        let handle = DockerHandle::connect_from(&cfg).unwrap();
        let listener = tokio::spawn(listen(handle, stops.clone()));
        tokio::time::timeout(Duration::from_secs(5), async {
            while stops.requested_at("asked").is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("stop event recorded");
        listener.abort();

        let after = client.collect().await.unwrap();
        assert_eq!(
            states(after),
            [ContainerState::Stopped, ContainerState::Exited]
        );

        // Started again and ended by itself while nobody was listening.
        run.store(1, Ordering::SeqCst);
        let crashed = client.collect().await.unwrap();
        assert_eq!(states(crashed), [ContainerState::Exited; 2]);
    }
}
