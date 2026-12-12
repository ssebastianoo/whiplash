//! Control socket: newline-delimited JSON `timeline::Request`s over a Unix
//! socket, executed on the GPUI main thread against the same `Editor` the
//! UI uses, so every change shows up in the live UI immediately.
//!
//! Threads: an accept loop on a std thread, one std thread per connection.
//! Each parsed request (with `import` already probed on the connection
//! thread, since probing blocks) is sent with a reply channel to a
//! foreground task that holds a `WeakEntity<AppState>`.

#[cfg(unix)]
use std::io::{BufRead, BufReader, Write};
#[cfg(unix)]
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::mpsc;
#[cfg(unix)]
use std::time::Duration;

use gpui::*;
use timeline::MediaInfo;
use timeline::protocol::{Request, Response, socket_path};

#[cfg(unix)]
use crate::state::probe_safely;
use crate::state::AppState;

struct ControlMsg {
    request: Request,
    /// For `Request::Import`: the probe result, computed off the UI thread.
    probed: Option<Result<MediaInfo, String>>,
    reply: mpsc::Sender<Response>,
}

/// Starts the socket server; returns the foreground task that executes
/// requests (keep it alive).
pub fn start(cx: &mut Context<AppState>) -> Task<()> {
    let (tx, rx) = async_channel::unbounded::<ControlMsg>();
    let path = socket_path();
    spawn_listener(path, tx);

    cx.spawn(async move |this: WeakEntity<AppState>, cx: &mut AsyncApp| {
        while let Ok(msg) = rx.recv().await {
            let ControlMsg {
                request,
                probed,
                reply,
            } = msg;
            let response = this
                .update(cx, |state, cx| {
                    let r = handle(state, request, probed, cx);
                    cx.notify();
                    r
                })
                .unwrap_or_else(|_| Response::error("application is shutting down"));
            let _ = reply.send(response);
        }
    })
}

#[cfg(not(unix))]
fn spawn_listener(path: PathBuf, _tx: async_channel::Sender<ControlMsg>) {
    eprintln!(
        "control socket: Unix domain sockets are not supported on this platform ({})",
        path.display()
    );
}

#[cfg(unix)]
fn spawn_listener(path: PathBuf, tx: async_channel::Sender<ControlMsg>) {
    // Remove a stale socket file from a previous run.
    if path.exists() {
        if UnixStream::connect(&path).is_ok() {
            eprintln!(
                "warning: another instance is listening on {}; taking over the socket path",
                path.display()
            );
        }
        let _ = std::fs::remove_file(&path);
    }
    let listener = match UnixListener::bind(&path) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("control socket: cannot bind {}: {e}", path.display());
            return;
        }
    };
    eprintln!("control socket listening on {}", path.display());
    std::thread::Builder::new()
        .name("control-accept".into())
        .spawn(move || {
            for stream in listener.incoming() {
                match stream {
                    Ok(stream) => {
                        let tx = tx.clone();
                        let _ = std::thread::Builder::new()
                            .name("control-conn".into())
                            .spawn(move || serve_connection(stream, tx));
                    }
                    Err(e) => eprintln!("control socket accept error: {e}"),
                }
            }
        })
        .expect("spawn control thread");
}

#[cfg(unix)]
fn serve_connection(stream: UnixStream, tx: async_channel::Sender<ControlMsg>) {
    let Ok(read_half) = stream.try_clone() else {
        return;
    };
    let reader = BufReader::new(read_half);
    let mut writer = stream;
    for line in reader.lines() {
        let Ok(line) = line else { break };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let response = match serde_json::from_str::<Request>(line) {
            Err(e) => Response::error(format!("invalid request: {e}")),
            Ok(request) => {
                let probed = match &request {
                    Request::Import { path, .. } => Some(probe_safely(path)),
                    _ => None,
                };
                let (reply_tx, reply_rx) = mpsc::channel();
                if tx
                    .send_blocking(ControlMsg {
                        request,
                        probed,
                        reply: reply_tx,
                    })
                    .is_err()
                {
                    Response::error("application is shutting down")
                } else {
                    reply_rx
                        .recv_timeout(Duration::from_secs(60))
                        .unwrap_or_else(|_| Response::error("timed out waiting for the UI thread"))
                }
            }
        };
        let mut out = serde_json::to_string(&response).unwrap_or_else(|e| {
            format!("{{\"status\":\"error\",\"message\":\"cannot serialize response: {e}\"}}")
        });
        out.push('\n');
        if writer
            .write_all(out.as_bytes())
            .and_then(|_| writer.flush())
            .is_err()
        {
            break;
        }
    }
}

/// Executes one request on the UI thread.
fn handle(
    state: &mut AppState,
    request: Request,
    probed: Option<Result<MediaInfo, String>>,
    cx: &mut Context<AppState>,
) -> Response {
    match request {
        Request::Edit { command } => match state.apply(command, cx) {
            Ok(outcome) => Response::outcome(outcome),
            Err(e) => Response::error(e),
        },
        Request::Import {
            path,
            track,
            start,
            place,
        } => {
            let info = match probed {
                Some(Ok(info)) => info,
                Some(Err(e)) => {
                    state.error(format!("Import of {} failed: {e}", path.display()), cx);
                    return Response::error(e);
                }
                None => return Response::error("import was not probed"),
            };
            match state.import_info(info, track, start, place, cx) {
                Ok(outcome) => {
                    state.info(format!("Imported {}", path.display()), cx);
                    Response::outcome(outcome)
                }
                Err(e) => Response::error(e),
            }
        }
        Request::State => {
            // Bring the playhead up to date even if no frame was rendered
            // recently (e.g. the window is occluded).
            state.tick();
            Response::State {
                timeline: Box::new(state.timeline().clone()),
                session: state.session_state(),
            }
        }
        Request::Undo => {
            if state.undo(cx) {
                Response::ok()
            } else {
                Response::error("nothing to undo")
            }
        }
        Request::Redo => {
            if state.redo(cx) {
                Response::ok()
            } else {
                Response::error("nothing to redo")
            }
        }
        Request::Seek { frame } => {
            state.seek(frame, cx);
            state.ensure_playhead_visible();
            Response::ok()
        }
        Request::Play => {
            state.play(cx);
            if state.playing {
                Response::ok()
            } else {
                Response::error("nothing to play")
            }
        }
        Request::Pause => {
            state.pause(cx);
            Response::ok()
        }
        Request::Select { clips } => {
            let tl = state.timeline();
            if let Some(bad) = clips.iter().find(|c| tl.clip(**c).is_err()) {
                return Response::error(format!("clip {bad} not found"));
            }
            if let Some(first) = clips.first() {
                state.selected_track = tl.clip_track(*first).ok().or(state.selected_track);
            }
            state.selected_clips = clips;
            state.selected_gap = None;
            Response::ok()
        }
        Request::Save { path } => match state.save_project(&path, cx) {
            Ok(()) => Response::ok(),
            Err(e) => Response::error(e),
        },
        Request::Load { path } => match state.load_project(&path, cx) {
            Ok(()) => Response::ok(),
            Err(e) => Response::error(e),
        },
        Request::GenerateProxies { size, media, force } => match state.start_proxy_job(size, media, force, cx) {
            Ok(n) => Response::outcome(timeline::Outcome::Count { count: n }),
            Err(e) => Response::error(e),
        },
        Request::CancelProxies => {
            if state.cancel_proxy_job(cx) {
                Response::ok()
            } else {
                Response::error("no proxy job is running")
            }
        }
        Request::Export { path, overwrite } => match state.start_export(path, overwrite, cx) {
            Ok(()) => Response::ok(),
            Err(e) => Response::error(e),
        },
        Request::CancelExport => {
            if state.cancel_export(cx) {
                Response::ok()
            } else {
                Response::error("no export is running")
            }
        }
        Request::Zoom { pixels_per_second } => {
            if !(pixels_per_second.is_finite() && pixels_per_second > 0.0) {
                return Response::error("pixels_per_second must be a positive number");
            }
            let anchor = state.lane_width() / 2.0;
            // Clamped to the valid range; `state` reports the effective value.
            state.zoom_to(pixels_per_second, anchor);
            Response::ok()
        }
    }
}
