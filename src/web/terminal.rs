//! The container terminal: a WebSocket bridged to a Docker exec session, or to
//! the terminal of a federated node.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use futures_util::{SinkExt, StreamExt};
use tokio::io::AsyncWriteExt;

use super::{AppState, HostSource};
use crate::docker::{DockerHandle, ExecSession, is_forbidden};
use crate::federation::NodeClient;

/// Query for the exec WebSocket: the command to run (defaults to `/bin/sh`).
#[derive(serde::Deserialize)]
pub(super) struct ExecQuery {
    cmd: Option<String>,
}

/// A terminal resize message from the client.
#[derive(serde::Deserialize)]
struct ResizeMsg {
    cols: u16,
    rows: u16,
}

/// WebSocket endpoint backing the container terminal. Authentication (when on)
/// is already enforced by the middleware on the upgrade request, which carries
/// the session cookie. Binary frames are stdin, text frames are resize JSON.
pub(super) async fn ws_exec(
    State(state): State<AppState>,
    axum::extract::Path((host, id)): axum::extract::Path<(String, String)>,
    Query(q): Query<ExecQuery>,
    ws: WebSocketUpgrade,
) -> Response {
    let Some(rt) = state.hosts.get(&host) else {
        return (StatusCode::NOT_FOUND, "unknown host").into_response();
    };
    let cmd = q.cmd.unwrap_or_default();
    let read_only = Arc::clone(&rt.read_only);
    match &rt.source {
        HostSource::Docker(docker) => {
            let docker = docker.clone();
            ws.on_upgrade(move |socket| exec_bridge(socket, docker, host, id, cmd, read_only))
        }
        HostSource::Node(node) => {
            let node = node.clone();
            ws.on_upgrade(move |socket| {
                federated_exec_bridge(socket, node, host, id, cmd, read_only)
            })
        }
    }
}

/// Bridge the browser's terminal WebSocket to the node's exec WebSocket. The
/// hub dials the node itself (it can attach the bearer token; a browser
/// can't) and then just relays frames: stdin/stdout stay binary, the resize
/// JSON stays text — the same protocol on both legs, nothing to translate.
async fn federated_exec_bridge(
    mut socket: WebSocket,
    node: NodeClient,
    host: String,
    id: String,
    cmd: String,
    read_only: Arc<AtomicBool>,
) {
    use tokio_tungstenite::tungstenite::Message as NodeMessage;

    let upstream = match node.exec_socket(&id, &cmd).await {
        Ok(upstream) => upstream,
        Err(err) => {
            // The node denying the upgrade latches read-only, mirroring a
            // socket proxy denying exec.
            if crate::federation::ws_denied(&err) && !read_only.swap(true, Ordering::Relaxed) {
                tracing::warn!(%host, "node denied exec; marking host read-only");
            }
            tracing::warn!(%host, %id, error = %format!("{err:#}"), "opening node terminal failed");
            let msg =
                format!("\r\n\x1b[31mfailed to reach the node's terminal: {err:#}\x1b[0m\r\n");
            let _ = socket.send(Message::Text(msg.into())).await;
            let _ = socket.close().await;
            return;
        }
    };
    let (mut node_tx, mut node_rx) = upstream.split();
    let (mut ws_tx, mut ws_rx) = socket.split();

    // Node → browser: terminal output. Ping/pong stays leg-local (each
    // library answers its own); a close ends the loop.
    let to_client = async {
        while let Some(Ok(msg)) = node_rx.next().await {
            let out = match msg {
                NodeMessage::Binary(bytes) => Message::Binary(bytes),
                NodeMessage::Text(text) => Message::Text(text.as_str().into()),
                NodeMessage::Close(_) => break,
                _ => continue,
            };
            if ws_tx.send(out).await.is_err() {
                break;
            }
        }
    };

    // Browser → node: stdin bytes and resize JSON, relayed unchanged.
    let from_client = async {
        while let Some(Ok(msg)) = ws_rx.next().await {
            let fwd = match msg {
                Message::Binary(bytes) => NodeMessage::Binary(bytes),
                Message::Text(text) => NodeMessage::Text(text.as_str().into()),
                Message::Close(_) => break,
                _ => continue,
            };
            if node_tx.send(fwd).await.is_err() {
                break;
            }
        }
    };

    // Whichever side ends first tears down the other: dropping the node half
    // closes the upstream socket (ending the exec on the node), dropping the
    // browser half ends the page's session.
    tokio::select! {
        () = to_client => {},
        () = from_client => {},
    }
}

/// Bridge a WebSocket to a container exec session: engine output → client
/// (binary), client input → engine stdin (binary), client resize JSON →
/// `resize_exec` (text). Ends — closing the exec — as soon as either side does.
async fn exec_bridge(
    mut socket: WebSocket,
    docker: DockerHandle,
    host: String,
    id: String,
    cmd: String,
    read_only: Arc<AtomicBool>,
) {
    let session = match docker.exec_start(&id, &cmd).await {
        Ok(session) => session,
        Err(err) => {
            // A proxy denying exec (403) latches the host read-only, so the
            // detail page disables the terminal on its next render.
            if is_forbidden(&err) && !read_only.swap(true, Ordering::Relaxed) {
                tracing::warn!(%host, "host is read-only (proxy denied exec); disabling terminal");
            }
            // Surface the failure in the terminal itself, then close.
            let msg = format!("\r\n\x1b[31mfailed to start terminal: {err:#}\x1b[0m\r\n");
            let _ = socket.send(Message::Text(msg.into())).await;
            let _ = socket.close().await;
            return;
        }
    };
    let ExecSession {
        exec_id,
        mut output,
        mut input,
    } = session;
    let (mut ws_tx, mut ws_rx) = socket.split();

    // Engine → client.
    let to_client = async {
        while let Some(chunk) = output.next().await {
            let Ok(out) = chunk else { break };
            if ws_tx.send(Message::Binary(out.into_bytes())).await.is_err() {
                break;
            }
        }
    };

    // Client → engine (stdin) and resize control.
    let from_client = async {
        while let Some(Ok(msg)) = ws_rx.next().await {
            match msg {
                Message::Binary(bytes) => {
                    if input.write_all(&bytes).await.is_err() {
                        break;
                    }
                    let _ = input.flush().await;
                }
                Message::Text(text) => {
                    if let Ok(r) = serde_json::from_str::<ResizeMsg>(text.as_str()) {
                        let _ = docker.exec_resize(&exec_id, r.cols, r.rows).await;
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    };

    // Whichever side ends first tears down the other (dropping `input` ends the
    // exec, closing the socket ends the browser session).
    tokio::select! {
        () = to_client => {},
        () = from_client => {},
    }
}
