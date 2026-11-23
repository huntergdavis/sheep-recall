//! `memory::jsonl` (T51, ingest slice 2): the JSONL session parsers, ported from
//! `dunk_memory.MemoryStore._ingest_jsonl` plus `_iso_time` / `_event_time`.
//!
//! One function, four layouts: `codex` rollouts, `claude` projects, `pi` sessions and the
//! generic `{role, text, session_id, cwd, timestamp}` row. The layout is chosen by the
//! `harness` argument exactly as in the Python. Not here: the codex thread-history and
//! opencode SQLite sources, `ingest_path`'s dispatch, the ingestor loop.
//!
//! Known difference, stated: a timestamp string with NO offset is read by Python's
//! `datetime.fromisoformat(...).timestamp()` in the machine's LOCAL zone; this does the
//! same through `chrono::Local`, and anything `fromisoformat` accepts beyond RFC 3339 and
//! `YYYY-MM-DD[T ]HH:MM:SS[.f]` is treated as unparseable (the Python's `None`).

use super::ingest::MemoryWrite;
#[cfg(test)]
use rusqlite::Connection;
use std::collections::BTreeSet;
use std::io::BufRead;
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Local, NaiveDateTime, TimeZone};

use serde_json::{Map, Value};

use super::ingest::{project_from_cwd, text_from_content};
use super::pure::chunk_text;
use super::pure::{DEFAULT_CHUNK_CHARS, DEFAULT_OVERLAP_CHARS};
use crate::clock::now_s;
use crate::error::DunkError;

/// What `_ingest_jsonl` returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestStats {
    pub sessions: usize,
    pub chunks: usize,
    pub harness: String,
    pub stopped: bool,
}

/// `_iso_time`: seconds since the epoch from a number (milliseconds when above 1e12) or an
/// ISO-8601 string; falsy values and anything unparseable are `None`.
pub fn iso_time(value: &Value) -> Option<f64> {
    match value {
        Value::Null | Value::Bool(false) => None,
        Value::Number(number) => {
            let seconds = number.as_f64()?;
            if seconds == 0.0 {
                return None;
            }
            Some(if seconds > 1e12 {
                seconds / 1000.0
            } else {
                seconds
            })
        }
        Value::String(text) if text.is_empty() => None,
        Value::String(text) => parse_iso(text),
        other => parse_iso(&other.to_string()),
    }
}

fn parse_iso(text: &str) -> Option<f64> {
    let text = text.replace('Z', "+00:00");
    if let Ok(stamp) = DateTime::parse_from_rfc3339(&text) {
        return Some(stamp.timestamp_millis() as f64 / 1000.0);
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d"] {
        let naive = NaiveDateTime::parse_from_str(&text, format)
            .ok()
            .or_else(|| {
                chrono::NaiveDate::parse_from_str(&text, format)
                    .ok()
                    .and_then(|date| date.and_hms_opt(0, 0, 0))
            });
        if let Some(naive) = naive {
            let local = Local.from_local_datetime(&naive).earliest()?;
            return Some(local.timestamp_millis() as f64 / 1000.0);
        }
    }
    None
}

/// `_event_time`: the first of timestamp/time/created_at that parses to something truthy,
/// else now.
pub fn event_time(event: &Map<String, Value>) -> f64 {
    for key in ["timestamp", "time", "created_at"] {
        if let Some(value) = event.get(key) {
            if let Some(parsed) = iso_time(value) {
                if parsed != 0.0 {
                    return parsed;
                }
            }
        }
    }
    now_s()
}

/// Python truthiness of a JSON value, as a string when it is a usable id/label.
fn truthy(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Number(number) if number.as_f64() != Some(0.0) => Some(number.to_string()),
        Value::Bool(true) => Some("True".to_string()),
        _ => None,
    }
}

/// `event.get(key) or {}` as an object.
fn object<'a>(
    map: &'a Map<String, Value>,
    key: &str,
    empty: &'a Map<String, Value>,
) -> &'a Map<String, Value> {
    map.get(key).and_then(Value::as_object).unwrap_or(empty)
}

fn role_of(value: Option<&Value>) -> Option<&'static str> {
    match value.and_then(Value::as_str) {
        Some("user") => Some("user"),
        Some("assistant") => Some("assistant"),
        _ => None,
    }
}

struct Pending {
    chunks: Vec<String>,
    role: Option<&'static str>,
    at: Option<f64>,
}

/// Legacy Duration callers retain their timing; startup supplies an unvalidated Python float.
#[derive(Clone, Copy, Debug)]
pub enum Throttle {
    Duration(Duration),
    Python(f64),
}
impl From<Duration> for Throttle {
    fn from(value: Duration) -> Self {
        Self::Duration(value)
    }
}
impl Throttle {
    pub fn seconds(self) -> f64 {
        match self {
            Self::Duration(value) => value.as_secs_f64(),
            Self::Python(value) => value,
        }
    }
    fn after_flush(self, should_stop: &dyn Fn() -> bool) -> Result<(), SleepFailure> {
        let duration = match self {
            Self::Duration(duration) => duration,
            Self::Python(0.0) => return Ok(()), // Python truthiness, including -0.0
            Self::Python(seconds) => python_sleep_duration(seconds)?,
        };
        sleep_unless_stopped(duration, should_stop);
        Ok(())
    }
}

/// Native Python time.sleep failures, kept typed until the existing DunkError boundary.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SleepFailure {
    Negative,
    Nan,
    Overflow,
}
impl SleepFailure {
    pub(crate) fn message(&self) -> &'static str {
        match self {
            Self::Negative => "sleep length must be non-negative",
            Self::Nan => "Invalid value NaN (not a number)",
            Self::Overflow => "timestamp out of range for platform time_t",
        }
    }
}

// CPython time.sleep converts to signed 64-bit nanoseconds before checking negativity.
// Positive fractional nanoseconds round up (_PyTime_ROUND_TIMEOUT); no cast may saturate.
fn python_sleep_duration(seconds: f64) -> Result<Duration, SleepFailure> {
    if seconds.is_nan() {
        return Err(SleepFailure::Nan);
    }
    let nanos = seconds * 1_000_000_000.0;
    if !nanos.is_finite()
        || !(-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&nanos)
    {
        return Err(SleepFailure::Overflow);
    }
    if seconds < 0.0 {
        return Err(SleepFailure::Negative);
    }
    Ok(Duration::from_nanos(nanos.ceil() as u64))
}

#[derive(Debug)]
pub(crate) enum IngestFailure {
    Store(DunkError),
    Sleep(SleepFailure),
}
impl From<DunkError> for IngestFailure {
    fn from(error: DunkError) -> Self {
        Self::Store(error)
    }
}
impl From<std::io::Error> for IngestFailure {
    fn from(error: std::io::Error) -> Self {
        Self::Store(error.into())
    }
}
impl From<SleepFailure> for IngestFailure {
    fn from(error: SleepFailure) -> Self {
        Self::Sleep(error)
    }
}
impl From<IngestFailure> for DunkError {
    fn from(error: IngestFailure) -> Self {
        match error {
            IngestFailure::Store(error) => error,
            IngestFailure::Sleep(error) => DunkError::Refused(error.message().into()),
        }
    }
}

/// The throttle pause after a flush, ENDED EARLY by a stop. A plain `sleep(throttle)` made
/// `Ingestor::stop` block for the whole interval (its join waited on the sleeping worker) and
/// made any test of a mid-file stop depend on wall-clock timing (t1440). The pause is taken in
/// short slices and abandoned as soon as `should_stop` is true; the line loop then sees the stop
/// before reading further, exactly as it would after the sleep.
fn sleep_unless_stopped(total: Duration, should_stop: &dyn Fn() -> bool) {
    const SLICE: Duration = Duration::from_millis(5);
    let deadline = std::time::Instant::now() + total;
    while !total.is_zero() && !should_stop() {
        let now = std::time::Instant::now();
        if now >= deadline {
            return;
        }
        std::thread::sleep(SLICE.min(deadline - now));
    }
}

/// `_ingest_jsonl`. `should_stop` is polled before every line; on a stop the pending batch
/// is flushed and the stats carry `stopped: true`. `throttle` sleeps after each flush.
pub fn ingest_jsonl<W: MemoryWrite>(
    connection: &mut W,
    path: &Path,
    harness: &str,
    project: Option<&str>,
    should_stop: &dyn Fn() -> bool,
    throttle: impl Into<Throttle>,
) -> Result<IngestStats, DunkError> {
    ingest_jsonl_classified(
        connection,
        path,
        harness,
        project,
        should_stop,
        throttle.into(),
    )
    .map_err(Into::into)
}

pub(crate) fn ingest_jsonl_classified<W: MemoryWrite>(
    connection: &mut W,
    path: &Path,
    harness: &str,
    project: Option<&str>,
    should_stop: &dyn Fn() -> bool,
    throttle: Throttle,
) -> Result<IngestStats, IngestFailure> {
    let mut session_id = path
        .file_stem()
        .map(|stem| stem.to_string_lossy().into_owned())
        .unwrap_or_default();
    let mut project: Option<String> = project.map(String::from);
    let (mut cwd, mut title, mut started_at): (Option<String>, Option<String>, Option<f64>) =
        (None, None, None);
    let mut sessions: BTreeSet<String> = BTreeSet::new();
    let mut chunk_count = 0usize;
    let mut pending = Pending {
        chunks: Vec::new(),
        role: None,
        at: None,
    };
    let mut last_at: Option<f64> = None;
    let empty = Map::new();

    let flush = |connection: &mut W,
                 pending: &mut Pending,
                 session_id: &str,
                 chunk_count: &mut usize|
     -> Result<(), IngestFailure> {
        if !pending.chunks.is_empty() {
            let inserted = connection.insert_chunks(
                session_id,
                &pending.chunks,
                pending.role,
                None,
                pending.at,
                None,
            )?;
            *chunk_count += inserted;
            pending.chunks.clear();
            // The throttle yields to readers after a write. A re-read of an
            // already-ingested prefix writes nothing, so it must not sleep: on a
            // large live transcript that sleep dominated every pass.
            if inserted > 0 {
                throttle.after_flush(should_stop)?;
            }
        }
        Ok(())
    };

    let file = std::fs::File::open(path)
        .map_err(|error| DunkError::Refused(format!("{}: {error}", path.display())))?;
    let mut reader = std::io::BufReader::new(file);
    let mut raw = Vec::new();
    loop {
        raw.clear();
        if reader.read_until(b'\n', &mut raw)? == 0 {
            break;
        }
        if should_stop() {
            flush(connection, &mut pending, &session_id, &mut chunk_count)?;
            return Ok(IngestStats {
                sessions: sessions.len().max(1),
                chunks: chunk_count,
                harness: harness.to_string(),
                stopped: true,
            });
        }
        let line = String::from_utf8_lossy(&raw);
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let Ok(Value::Object(event)) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let mut now = event_time(&event);
        let role: &'static str;
        let text: String;
        match harness {
            "codex" => {
                let kind = event.get("type").and_then(Value::as_str);
                let payload = object(&event, "payload", &empty);
                match kind {
                    Some("session_meta") => {
                        session_id = truthy(payload.get("session_id"))
                            .or_else(|| truthy(payload.get("id")))
                            .unwrap_or(session_id);
                        cwd = truthy(payload.get("cwd")).or(cwd);
                        started_at =
                            started_at.or_else(|| payload.get("timestamp").and_then(iso_time));
                        title = title.or_else(|| truthy(payload.get("originator")));
                        connection.upsert_session(
                            &session_id,
                            harness,
                            project
                                .clone()
                                .or_else(|| project_from_cwd(cwd.as_deref()))
                                .as_deref(),
                            cwd.as_deref(),
                            title.as_deref(),
                            started_at,
                            Some(now),
                            None,
                        )?;
                        continue;
                    }
                    Some("turn_context") => {
                        cwd = truthy(payload.get("cwd")).or(cwd);
                        continue;
                    }
                    Some("response_item") => {}
                    _ => continue,
                }
                if payload.get("type").and_then(Value::as_str) != Some("message") {
                    continue;
                }
                let Some(found) = role_of(payload.get("role")) else {
                    continue;
                };
                role = found;
                text = text_from_content(payload.get("content").unwrap_or(&Value::Null));
            }
            "claude" => {
                let kind = event.get("type").and_then(Value::as_str);
                if !matches!(kind, Some("user" | "assistant")) {
                    if kind == Some("ai-title") {
                        title = truthy(event.get("title")).or(title);
                    }
                    continue;
                }
                let message = object(&event, "message", &empty);
                let Some(found) =
                    role_of(message.get("role")).or_else(|| role_of(event.get("type")))
                else {
                    continue;
                };
                role = found;
                text = text_from_content(message.get("content").unwrap_or(&Value::Null));
                session_id = truthy(event.get("sessionId")).unwrap_or(session_id);
                cwd = truthy(event.get("cwd")).or(cwd);
                started_at = started_at.or_else(|| event.get("timestamp").and_then(iso_time));
                now = event.get("timestamp").and_then(iso_time).unwrap_or(now);
                title = title.or_else(|| truthy(event.get("slug")));
            }
            "pi" => {
                match event.get("type").and_then(Value::as_str) {
                    Some("session") => {
                        session_id = truthy(event.get("id")).unwrap_or(session_id);
                        cwd = truthy(event.get("cwd")).or(cwd);
                        started_at =
                            started_at.or_else(|| event.get("timestamp").and_then(iso_time));
                        connection.upsert_session(
                            &session_id,
                            harness,
                            project
                                .clone()
                                .or_else(|| project_from_cwd(cwd.as_deref()))
                                .as_deref(),
                            cwd.as_deref(),
                            title.as_deref(),
                            started_at,
                            Some(now),
                            None,
                        )?;
                        continue;
                    }
                    Some("message") => {}
                    _ => continue,
                }
                let message = object(&event, "message", &empty);
                let Some(found) = role_of(message.get("role")) else {
                    continue;
                };
                role = found;
                text = text_from_content(message.get("content").unwrap_or(&Value::Null));
            }
            _ => {
                let message = object(&event, "message", &empty);
                let Some(found) = role_of(event.get("role").filter(|v| !v.is_null()))
                    .or_else(|| role_of(message.get("role")))
                else {
                    continue;
                };
                role = found;
                text = match truthy(event.get("text")) {
                    Some(own) => own,
                    None => text_from_content(message.get("content").unwrap_or(&Value::Null)),
                };
                session_id = truthy(event.get("session_id")).unwrap_or(session_id);
                cwd = truthy(event.get("cwd")).or(cwd);
                now = event.get("timestamp").and_then(iso_time).unwrap_or(now);
            }
        }

        if text.trim().is_empty() {
            continue;
        }
        if project.is_none() {
            if let Some(found) = project_from_cwd(cwd.as_deref()) {
                project = Some(found);
            }
        }
        connection.upsert_session(
            &session_id,
            harness,
            project.as_deref(),
            cwd.as_deref(),
            title.as_deref(),
            started_at,
            Some(now),
            None,
        )?;
        // Flush when the role changes so chunks keep role semantics.
        if !pending.chunks.is_empty() && Some(role) != pending.role {
            flush(connection, &mut pending, &session_id, &mut chunk_count)?;
        }
        pending.role = Some(role);
        pending.at = pending.at.or(Some(now));
        last_at = Some(now);
        pending.chunks.extend(chunk_text(
            &text,
            DEFAULT_CHUNK_CHARS,
            DEFAULT_OVERLAP_CHARS,
        ));
        sessions.insert(session_id.clone());
        if pending.chunks.len() >= 500 {
            flush(connection, &mut pending, &session_id, &mut chunk_count)?;
        }
    }
    flush(connection, &mut pending, &session_id, &mut chunk_count)?;
    connection.upsert_session(
        &session_id,
        harness,
        project.as_deref(),
        cwd.as_deref(),
        title.as_deref(),
        started_at,
        Some(last_at.unwrap_or_else(now_s)),
        None,
    )?;
    Ok(IngestStats {
        sessions: sessions.len().max(1),
        chunks: chunk_count,
        harness: harness.to_string(),
        stopped: false,
    })
}

#[cfg(test)]
#[path = "jsonl_tests.rs"]
mod tests;
