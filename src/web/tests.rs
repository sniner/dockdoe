//! Tests of the handlers over HTTP, against a fake Docker daemon.

use std::sync::Mutex;

use axum::Json;
use axum::extract::{Path, State};
use axum::routing::post;
use serde_json::json;

use super::*;
use crate::config::{HostConfig, ScaleMode};

/// A Docker daemon with the containers `a` and `b` of the stack `shop`. It
/// records the start and stop calls and takes a moment to stop a container.
#[derive(Clone)]
struct FakeDaemon {
    calls: Arc<Mutex<Vec<String>>>,
    /// Container id to whether the last successful call started it.
    started: Arc<Mutex<HashMap<String, bool>>>,
    /// Whether the containers are running at first.
    running: bool,
    /// A container that ends as soon as it was started.
    one_shot: Option<&'static str>,
    /// The answer to a call, given how often it was made before.
    answer: fn(&str, usize) -> StatusCode,
}

impl Default for FakeDaemon {
    fn default() -> Self {
        Self {
            calls: Arc::default(),
            started: Arc::default(),
            running: true,
            one_shot: None,
            answer: |_, _| StatusCode::NO_CONTENT,
        }
    }
}

impl FakeDaemon {
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    /// Wait until the daemon has received `n` calls.
    async fn called(&self, n: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.calls().len() < n {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("expected {n} calls, got {:?}", self.calls()));
    }

    async fn action(
        State(daemon): State<Self>,
        Path((id, action)): Path<(String, String)>,
    ) -> Response {
        if !["a", "b"].contains(&id.as_str()) {
            let message = json!({"message": format!("No such container: {id}")});
            return (StatusCode::NOT_FOUND, Json(message)).into_response();
        }
        let call = format!("{action} {id}");
        let before = daemon.calls().iter().filter(|c| **c == call).count();
        let status = (daemon.answer)(&call, before);
        daemon.calls.lock().unwrap().push(call);
        if action == "stop" {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if status.is_success() {
            let mut started = daemon.started.lock().unwrap();
            started.insert(id, action == "start");
            return status.into_response();
        }
        let message = json!({"message": format!("cannot {action} {id}")});
        (status, Json(message)).into_response()
    }

    /// Start the daemon and a DockDoe that monitors it as host `local`.
    /// Returns DockDoe's address.
    async fn with_dockdoe(&self) -> String {
        let list = || async {
            let container = |id: &str| {
                json!({"Id": id, "Names": [format!("/{id}")], "State": "running",
                       "Labels": {"com.docker.compose.project": "shop",
                                  "com.docker.compose.service": id}})
            };
            Json(json!([container("a"), container("b")]))
        };
        let inspect = |State(daemon): State<Self>, Path(id): Path<String>| async move {
            let started = daemon.started.lock().unwrap().get(&id).copied();
            let running = started.unwrap_or(daemon.running) && daemon.one_shot != Some(id.as_str());
            Json(json!({"Id": id, "State": {"Running": running}}))
        };
        let daemon = Router::new()
            .route("/containers/json", get(list))
            .route("/containers/{id}/json", get(inspect))
            .route("/containers/{id}/{action}", post(Self::action))
            .with_state(self.clone());
        let addr = serve(daemon).await;
        let cfg: HostConfig =
            toml::from_str(&format!("name = \"local\"\ndocker = \"tcp://{addr}\"")).unwrap();
        let runtime = HostRuntime {
            shared: SharedDashboard::default(),
            source: HostSource::Docker(DockerHandle::connect_from(&cfg).unwrap()),
            links: PortLinks::Off,
            read_only: Arc::default(),
        };
        serve(router(AppState {
            hosts: Arc::new(HashMap::from([(cfg.name.clone(), runtime)])),
            host_order: Arc::from([cfg.name]),
            store: Store::open_in_memory().unwrap(),
            seed_window: Duration::ZERO,
            allowed_hosts: Arc::from([]),
            auth: None,
            api_token: None,
            overview: OverviewConfig {
                cpu_scale: ScaleMode::Log,
                mem_scale: ScaleMode::Log,
                mem_cap: 1 << 36,
            },
        }))
        .await
    }
}

/// Click an action button: POST `path` below host `local`.
async fn click(addr: &str, path: &str) -> (StatusCode, String) {
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/host/local/api/{path}"))
        .header("HX-Request", "true")
        .send()
        .await
        .unwrap();
    (response.status(), response.text().await.unwrap())
}

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move { axum::serve(listener, app).await });
    addr
}

#[tokio::test]
async fn a_stack_restart_is_completed_after_the_client_left() {
    let daemon = FakeDaemon::default();
    let addr = daemon.with_dockdoe().await;
    let request = reqwest::Client::new()
        .post(format!("http://{addr}/host/local/api/stack/shop/restart"))
        .header("HX-Request", "true")
        .send();

    // Dropping the request closes the connection while `b` is stopping.
    tokio::select! {
        _ = request => panic!("answered before the stack was restarted"),
        () = daemon.called(1) => {}
    }
    daemon.called(4).await;
    assert_eq!(daemon.calls(), ["stop b", "stop a", "start a", "start b"]);
}

#[tokio::test]
async fn a_container_that_was_started_is_not_started_again() {
    // `a` runs once and ends, as a migration does. `b` needs a second try.
    let daemon = FakeDaemon {
        running: false,
        one_shot: Some("a"),
        answer: |call, before| match (call, before) {
            ("start b", 0) => StatusCode::INTERNAL_SERVER_ERROR,
            _ => StatusCode::NO_CONTENT,
        },
        ..FakeDaemon::default()
    };
    let addr = daemon.with_dockdoe().await;
    let (status, _) = click(&addr, "stack/shop/start").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(daemon.calls(), ["start a", "start b", "start b"]);
}

#[tokio::test]
async fn a_stack_action_reports_the_members_it_failed_for() {
    for action in ["stop", "restart"] {
        let daemon = FakeDaemon {
            answer: |call, _| match call {
                "stop a" => StatusCode::INTERNAL_SERVER_ERROR,
                _ => StatusCode::NO_CONTENT,
            },
            ..FakeDaemon::default()
        };
        let addr = daemon.with_dockdoe().await;
        let (status, body) = click(&addr, &format!("stack/shop/{action}")).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{action}");
        assert!(body.contains("1 of 2 containers"), "{body}");
        assert!(body.contains("cannot stop a"), "{body}");
        // The rest of the stack is still dealt with.
        let expected: &[&str] = match action {
            "stop" => &["stop b", "stop a"],
            _ => &["stop b", "stop a", "start b"],
        };
        assert_eq!(daemon.calls(), expected);
    }
}

#[tokio::test]
async fn a_denied_stack_action_makes_the_host_read_only() {
    for (running, action) in [(true, "stop"), (false, "start")] {
        let daemon = FakeDaemon {
            running,
            answer: |_, _| StatusCode::FORBIDDEN,
            ..FakeDaemon::default()
        };
        let addr = daemon.with_dockdoe().await;
        let (status, body) = click(&addr, &format!("stack/shop/{action}")).await;
        assert_eq!(status, StatusCode::OK, "{action}");
        assert!(body.contains("host is read-only"), "{body}");
        assert_eq!(daemon.calls().len(), 1, "one refusal is enough");
    }
}

#[tokio::test]
async fn a_failed_action_names_the_cause() {
    let addr = FakeDaemon::default().with_dockdoe().await;
    let (status, body) = click(&addr, "container/gone/start").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(body.contains("No such container: gone"), "{body}");
}

#[tokio::test]
async fn the_terminal_is_only_open_to_our_own_pages() {
    let addr = FakeDaemon::default().with_dockdoe().await;
    let connect = async |origin: Option<&str>| {
        let mut request = reqwest::Client::new()
            .get(format!("http://{addr}/host/local/ws/container/a/exec"))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
        if let Some(origin) = origin {
            request = request.header("Origin", origin);
        }
        request.send().await.unwrap().status()
    };

    let own = format!("http://{addr}");
    assert_eq!(connect(Some(&own)).await, StatusCode::SWITCHING_PROTOCOLS);
    // Not a browser: a federation hub or a script.
    assert_eq!(connect(None).await, StatusCode::SWITCHING_PROTOCOLS);

    // Another site, another application on the same machine, a sandboxed frame.
    for origin in ["https://site.example", "http://127.0.0.1:1", "null"] {
        assert_eq!(
            connect(Some(origin)).await,
            StatusCode::FORBIDDEN,
            "{origin}"
        );
    }
}
