//! Live (socket) and offline (project file) request execution.

#[cfg(unix)]
use std::io::{BufRead, BufReader};
use std::io::Write;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use timeline::{Command, Editor, FrameRate, Outcome, Request, Response, SessionState, Timeline};

pub enum Backend {
    Live(Live),
    Offline(Offline),
}

impl Backend {
    pub fn live(socket: PathBuf) -> Result<Self> {
        Ok(Backend::Live(Live::connect(&socket)?))
    }

    pub fn offline(path: PathBuf, rate: FrameRate, width: u32, height: u32) -> Result<Self> {
        Ok(Backend::Offline(Offline::open(path, rate, width, height)?))
    }

    /// Polls the app until its running export (if any) has ended and returns
    /// how it ended. Live only.
    pub fn wait_for_export(&mut self) -> Result<Option<timeline::protocol::ExportResult>> {
        loop {
            match self.send(Request::State)? {
                Response::State { session, .. } => {
                    if session.export_job.is_none() {
                        return Ok(session.last_export);
                    }
                }
                Response::Error { message } => bail!("{message}"),
                other => bail!("unexpected reply to state request: {other:?}"),
            }
            std::thread::sleep(Duration::from_millis(300));
        }
    }

    pub fn is_live(&self) -> bool {
        matches!(self, Backend::Live(_))
    }

    /// Sends a request. `Err` only for transport/IO failures; edit errors
    /// come back as `Response::Error`.
    pub fn send(&mut self, req: Request) -> Result<Response> {
        match self {
            Backend::Live(l) => l.send(&req),
            Backend::Offline(o) => o.handle(req),
        }
    }

    pub fn frame_rate(&mut self) -> Result<FrameRate> {
        Ok(self.timeline()?.frame_rate)
    }

    /// Current document (fetched from the app in live mode).
    pub fn timeline(&mut self) -> Result<timeline::Timeline> {
        match self {
            Backend::Offline(o) => Ok(o.editor.timeline().clone()),
            Backend::Live(l) => match l.send(&Request::State)? {
                Response::State { timeline, .. } => Ok(*timeline),
                Response::Error { message } => bail!("could not fetch the project frame rate: {message}"),
                other => bail!("unexpected reply to state request: {other:?}"),
            },
        }
    }

    /// Persists offline changes.
    pub fn finish(self) -> Result<()> {
        match self {
            Backend::Live(_) => Ok(()),
            Backend::Offline(o) => o.save_if_dirty(),
        }
    }
}

// ----------------------------------------------------------------------
// Live
// ----------------------------------------------------------------------

#[cfg(unix)]
pub struct Live {
    socket: PathBuf,
    reader: BufReader<UnixStream>,
    writer: UnixStream,
}

#[cfg(unix)]
impl Live {
    fn connect(socket: &Path) -> Result<Self> {
        let stream = UnixStream::connect(socket).with_context(|| {
            format!(
                "cannot connect to the app at {} (is it running? use --project FILE for offline editing)",
                socket.display()
            )
        })?;
        // Imports probe media in the app, so allow some time.
        stream.set_read_timeout(Some(Duration::from_secs(120)))?;
        let writer = stream.try_clone()?;
        Ok(Self { socket: socket.to_path_buf(), reader: BufReader::new(stream), writer })
    }

    fn send(&mut self, req: &Request) -> Result<Response> {
        let mut line = serde_json::to_string(req)?;
        line.push('\n');
        self.writer.write_all(line.as_bytes()).with_context(|| format!("writing to {}", self.socket.display()))?;
        self.writer.flush()?;
        let mut reply = String::new();
        let n = self.reader.read_line(&mut reply).with_context(|| format!("reading from {}", self.socket.display()))?;
        if n == 0 {
            bail!("the app closed the connection without replying");
        }
        serde_json::from_str(reply.trim_end()).with_context(|| format!("invalid response from the app: {}", reply.trim_end()))
    }
}

#[cfg(not(unix))]
pub struct Live;

#[cfg(not(unix))]
impl Live {
    fn connect(socket: &Path) -> Result<Self> {
        bail!(
            "live control socket is only supported on Unix (cannot connect to {}; use --project FILE for offline editing)",
            socket.display()
        )
    }

    fn send(&mut self, _req: &Request) -> Result<Response> {
        unreachable!("Live::connect always fails on non-Unix platforms")
    }
}

// ----------------------------------------------------------------------
// Offline
// ----------------------------------------------------------------------

pub struct Offline {
    path: PathBuf,
    pub editor: Editor,
    dirty: bool,
}

fn live_only(what: &str) -> Response {
    Response::error(format!("`{what}` requires the live app (not available with --project)"))
}

impl Offline {
    fn open(path: PathBuf, rate: FrameRate, width: u32, height: u32) -> Result<Self> {
        // A missing project is created on the first successful edit, so
        // read-only commands never write files.
        let editor = if path.exists() { load(&path)? } else { Editor::new(Timeline::new(rate, width, height)) };
        Ok(Self { path, editor, dirty: false })
    }

    /// Same semantics as the app's request handler.
    fn handle(&mut self, req: Request) -> Result<Response> {
        Ok(match req {
            Request::Edit { command } => match self.editor.apply(&command) {
                Ok(o) => {
                    self.dirty = true;
                    Response::outcome(o)
                }
                Err(e) => Response::error(e),
            },
            Request::Import { path, track, start, place } => match self.import(&path, track, start, place) {
                Ok(o) => {
                    self.dirty = true;
                    Response::outcome(o)
                }
                Err(e) => Response::error(format!("{e:#}")),
            },
            Request::State => Response::State {
                timeline: Box::new(self.editor.timeline().clone()),
                session: SessionState { revision: self.editor.revision(), ..Default::default() },
            },
            Request::Save { path } => match write_atomic(&path, &self.editor.to_json()) {
                Ok(()) => Response::ok(),
                Err(e) => Response::error(format!("{e:#}")),
            },
            Request::Load { path } => match load(&path).and_then(|ed| {
                self.editor.replace(ed.timeline().clone()).map_err(|e| anyhow!(e))
            }) {
                Ok(()) => {
                    self.dirty = true;
                    Response::ok()
                }
                Err(e) => Response::error(format!("{e:#}")),
            },
            Request::Undo => Response::error("undo/redo history is not kept between offline invocations"),
            Request::Redo => Response::error("undo/redo history is not kept between offline invocations"),
            Request::Seek { .. } => live_only("seek"),
            Request::Play => live_only("play"),
            Request::Pause => live_only("pause"),
            Request::Select { .. } => live_only("select"),
            Request::Zoom { .. } => live_only("zoom"),
            Request::CancelProxies => live_only("cancel-proxies"),
            Request::CancelExport => live_only("cancel-export"),
            Request::Export { path, overwrite } => match self.export(&path, overwrite) {
                Ok(()) => Response::ok(),
                Err(e) => Response::error(format!("{e:#}")),
            },
            Request::GenerateProxies { size, media, force } => match self.proxies(size, media, force) {
                Ok(n) => Response::outcome(Outcome::Count { count: n }),
                Err(e) => Response::error(format!("{e:#}")),
            },
        })
    }

    /// Offline export: renders synchronously and prints progress on stderr.
    fn export(&mut self, path: &Path, overwrite: bool) -> Result<()> {
        use std::sync::atomic::AtomicBool;
        if path.is_dir() {
            bail!("{} is a folder", path.display());
        }
        if path.exists() && !overwrite {
            bail!("{} already exists (use --overwrite to replace it)", path.display());
        }
        let mut shown = -1.0;
        media::export(self.editor.timeline(), path, &AtomicBool::new(false), |p| {
            if p - shown >= 0.02 || p >= 1.0 {
                shown = p;
                eprint!("\rexporting {:3.0}%", p * 100.0);
                if p >= 1.0 {
                    eprintln!();
                }
            }
        })
        .with_context(|| format!("exporting to {}", path.display()))
    }

    /// Offline proxy generation: encodes synchronously (progress on stderr)
    /// and attaches each proxy. Unless `force`, videos whose proxy file
    /// exists are skipped and proxy files already on disk at the target size
    /// are attached without encoding. Returns how many files were encoded.
    fn proxies(&mut self, size: timeline::ProxySize, only: Option<Vec<timeline::MediaId>>, force: bool) -> Result<usize> {
        use std::sync::atomic::AtomicBool;
        let videos: Vec<timeline::Media> = self
            .editor
            .timeline()
            .media
            .iter()
            .filter(|m| m.info.kind == timeline::MediaKind::Video)
            .filter(|m| only.as_ref().is_none_or(|ids| ids.contains(&m.id)))
            .cloned()
            .collect();
        if videos.is_empty() {
            bail!("there are no matching videos in the project");
        }
        let total = videos.len();
        let (mut created, mut skipped) = (0, 0);
        for (i, m) in videos.into_iter().enumerate() {
            let (w, h) = size.dimensions(m.info.width, m.info.height).context("invalid proxy size")?;
            let dst = media::proxy_path(&m.info.path, w, h);
            if let Some(p) = m.proxy.as_ref().filter(|p| !force && p.path.is_file()) {
                eprintln!("[{}/{total}] {}: has a {}x{} proxy, skipped", i + 1, m.name, p.width, p.height);
                skipped += 1;
                continue;
            }
            if !force && dst.is_file() {
                eprintln!("[{}/{total}] {}: attaching existing {}", i + 1, m.name, dst.display());
                skipped += 1;
            } else {
                created += 1;
                eprintln!("[{}/{total}] {}: {}x{} -> {w}x{h}", i + 1, m.name, m.info.width, m.info.height);
                let dur = m.info.duration_seconds.unwrap_or(0.0);
                media::generate_proxy(&m.info.path, &dst, w, h, m.info.has_alpha, dur, &AtomicBool::new(false), |_| {})
                    .with_context(|| format!("proxy for {}", m.name))?;
            }
            let proxy = timeline::Proxy { path: dst, width: w, height: h };
            self.editor.apply(&Command::SetMediaProxy { media: m.id, proxy: Some(proxy) }).map_err(|e| anyhow!(e))?;
            self.dirty = true;
        }
        eprintln!("{created} created, {skipped} skipped (already had a proxy)");
        Ok(created)
    }

    /// Probe + AddMedia + optional AddClip, as one atomic edit. `track`
    /// defaults to the first track (created if there is none), `start` to
    /// the end of that track.
    fn import(
        &mut self,
        path: &Path,
        track: Option<timeline::TrackId>,
        start: Option<timeline::Frame>,
        place: bool,
    ) -> Result<Outcome> {
        let info = media::probe(path).with_context(|| format!("probing {}", path.display()))?;
        // Work on a copy so a failed placement leaves the project untouched.
        let mut tl = self.editor.timeline().clone();
        let mut outcomes = vec![Command::AddMedia { info }.apply_to(&mut tl)?];
        let Outcome::Media { media } = outcomes[0] else { unreachable!() };
        if place || track.is_some() {
            let track = match track {
                Some(t) => t,
                None => match tl.tracks.first() {
                    Some(t) => t.id,
                    None => {
                        let o = Command::AddTrack { name: None, index: None }.apply_to(&mut tl)?;
                        let Outcome::Track { track } = o else { unreachable!() };
                        outcomes.push(o);
                        track
                    }
                },
            };
            let start = match start {
                Some(s) => s,
                None => tl.track(track)?.end(),
            };
            outcomes.push(Command::AddClip { track, media, start, source_in: 0, duration: None }.apply_to(&mut tl)?);
        }
        self.editor.replace(tl)?;
        Ok(Outcome::Batch { outcomes })
    }

    fn save_if_dirty(self) -> Result<()> {
        if self.dirty { write_atomic(&self.path, &self.editor.to_json()) } else { Ok(()) }
    }
}

fn load(path: &Path) -> Result<Editor> {
    let json = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    Editor::from_json(&json).map_err(|e| anyhow!("invalid project {}: {e}", path.display()))
}

/// Writes `contents` to a temporary file next to `path`, then renames it
/// over `path`, so readers never see a half-written project.
fn write_atomic(path: &Path, contents: &str) -> Result<()> {
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d.to_path_buf(),
        _ => PathBuf::from("."),
    };
    let name = path.file_name().ok_or_else(|| anyhow!("invalid project path {}", path.display()))?;
    let tmp = dir.join(format!(".{}.tmp-{}", name.to_string_lossy(), std::process::id()));
    let result = (|| {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(contents.as_bytes())?;
        f.write_all(b"\n")?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result.with_context(|| format!("saving {}", path.display()))
}
