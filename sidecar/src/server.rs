//! Shared bridge dispatch + transports (stdio NDJSON and HTTP/SSE).
//!
//! Port of `common/bridge-server.mjs`: one `dispatch(method, params)` used
//! by BOTH transports, with the same semantics as the HTTP routes.
//! HTTP error bodies are `{error}`, stdio errors are `{code,message}`.
//! Pagination: default limit 50 / max 200, bad cursor -> 410, no
//! limit/before params -> legacy bare array. `getMedia` inline is capped by
//! `STRAWBERRY_MEDIA_INLINE_MAX_BYTES` (default 8 MiB -> 413); `getMediaFile`
//! writes under `<session>/media/` (max 256 MiB). Auth (HTTP only): Bearer
//! `STRAWBERRY_BRIDGE_TOKEN` or `X-Bridge-Token`; `?token=` fallback only
//! for `/events`; `/health` is unauthenticated. Search and setup are 501 in
//! the Rust build; unknown methods are 404.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{Path as AxumPath, Query, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use serde_json::{Map, Value};
use sha1::{Digest, Sha1};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::sync::{mpsc, Mutex};

use crate::backend::{
    require_logged_in, BridgeError, BridgeResult, DeleteRequest, EditRequest, MediaBytes,
    QuoteRequest, ReactRequest, ReadGroup, SendRequest, SignalBackend, TypingRequest,
};
use crate::format::markers_to_signal_styles;
use crate::normalize::{
    appended_edit_history, build_message, field, field_string, js_string, now_ms, truthy,
    BuildMessageInput, NormalizedEnvelope, CAPABILITIES, PROVIDER_ID,
};
use crate::store::{FindRecordQuery, PresentOpts, RecordHit, Store};

pub const MESSAGES_PAGE_DEFAULT_LIMIT: usize = 50;
pub const MESSAGES_PAGE_MAX_LIMIT: usize = 200;
pub const MEDIA_FILE_MAX_BYTES: usize = 256 * 1024 * 1024;
pub const MEDIA_INLINE_MAX_DEFAULT_BYTES: u64 = 8 * 1024 * 1024;
pub const MAX_IMAGE_BYTES: usize = 10 * 1024 * 1024;

/// `STRAWBERRY_MEDIA_INLINE_MAX_BYTES`: digits-only positive int, else 8 MiB.
pub fn media_inline_max_bytes_from(raw: Option<&str>) -> u64 {
    if let Some(raw) = raw {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && trimmed.chars().all(|c| c.is_ascii_digit()) {
            if let Ok(n) = trimmed.parse::<u64>() {
                if n > 0 {
                    return n;
                }
            }
        }
    }
    MEDIA_INLINE_MAX_DEFAULT_BYTES
}

// ---------------------------------------------------------------------------
// Pagination (bridge-server.mjs paginateMessages)
// ---------------------------------------------------------------------------

pub fn parse_message_limit(raw: Option<&Value>) -> BridgeResult<usize> {
    let Some(raw) = raw.filter(|v| !v.is_null()) else {
        return Ok(MESSAGES_PAGE_DEFAULT_LIMIT);
    };
    let n: f64 = match raw {
        Value::Number(num) => num.as_f64().unwrap_or(f64::NAN),
        Value::String(s) => {
            let t = s.trim();
            if t.is_empty() || !t.chars().all(|c| c.is_ascii_digit()) {
                return Err(BridgeError::new("limit inválido", 400));
            }
            t.parse::<f64>().unwrap_or(f64::NAN)
        }
        _ => return Err(BridgeError::new("limit inválido", 400)),
    };
    if !n.is_finite() || n.fract() != 0.0 || n <= 0.0 {
        return Err(BridgeError::new("limit inválido", 400));
    }
    Ok((n as usize).min(MESSAGES_PAGE_MAX_LIMIT))
}

/// `list` is an ascending Message[] already serialized to Values.
/// Without limit/before: the bare legacy array. Otherwise a page object.
pub fn paginate_messages(list: Vec<Value>, params: &Value) -> BridgeResult<Value> {
    let has_limit = field(params, "limit").is_some();
    let has_before = field(params, "before").is_some();
    if !has_limit && !has_before {
        return Ok(Value::Array(list));
    }
    let limit = parse_message_limit(field(params, "limit"))?;
    let mut end = list.len();
    if let Some(before) = field_string(params, "before") {
        if !before.is_empty() {
            let idx = list
                .iter()
                .position(|m| m.get("id").and_then(Value::as_str) == Some(before.as_str()));
            match idx {
                Some(i) => end = i,
                None => return Err(BridgeError::new("cursor inválido", 410)),
            }
        }
    }
    let start = end.saturating_sub(limit);
    let messages: Vec<Value> = list[start..end].to_vec();
    let has_more = start > 0;
    let mut page = Map::new();
    page.insert("messages".to_string(), Value::Array(messages.clone()));
    page.insert("hasMore".to_string(), Value::Bool(has_more));
    if has_more {
        if let Some(first) = messages.first() {
            if let Some(id) = first.get("id").cloned() {
                page.insert("nextCursor".to_string(), id);
            }
        }
    }
    page.insert("total".to_string(), Value::from(list.len()));
    Ok(Value::Object(page))
}

/// Categorias de apresentação (D3.5), espelho de `attachmentCategory`
/// (`people.ts`): sticker manda primeiro, depois image, video, audio
/// (`voice` conta como audio), e o resto é `file`.
fn attachment_category(att: &Value) -> &'static str {
    let kind = att.get("kind").and_then(Value::as_str);
    let mime = att.get("mimeType").and_then(Value::as_str);
    if kind == Some("sticker") {
        return "sticker";
    }
    if kind == Some("image") || mime.is_some_and(|m| m.starts_with("image/")) {
        return "image";
    }
    if kind == Some("video") || mime.is_some_and(|m| m.starts_with("video/")) {
        return "video";
    }
    if kind == Some("audio") || kind == Some("voice") || mime.is_some_and(|m| m.starts_with("audio/"))
    {
        return "audio";
    }
    "file"
}

/// Allowlist D3.6 por anexo: só estes campos saem, e só quando presentes.
const ATTACHMENT_ALLOWLIST: [&str; 8] = [
    "name",
    "kind",
    "mimeType",
    "url",
    "sizeBytes",
    "meta",
    "waveform",
    "durationMs",
];

fn sanitized_attachment(att: &Value) -> Value {
    let mut obj = Map::new();
    for key in ATTACHMENT_ALLOWLIST {
        if let Some(v) = field(att, key) {
            obj.insert(key.to_string(), v.clone());
        }
    }
    Value::Object(obj)
}

/// `list` é um Message[] ascendente já apresentado (o mesmo de
/// `paginate_messages`). Devolve sempre uma página `{entries, hasMore,
/// nextCursor?, total}` (D3): ordem mais-recente→mais-antiga, anexos da
/// mesma mensagem contíguos em ordem original, `limit` conta ENTRADAS
/// pós-filtro `kind` e uma mensagem nunca é cortada entre páginas (a 1.ª
/// mensagem da página pode exceder o `limit` inteira). `nextCursor` é o
/// `messageId` da última mensagem incluída; `before` continua
/// estritamente antes dela (cursor inexistente→410, `limit` inválido→400
/// via `parse_message_limit`, `kind` inválido→400). Mensagens apagadas e
/// sem anexos (pós-filtro) ficam de fora; `total` conta as entradas
/// elegíveis pós-filtro de toda a conversa.
pub fn paginate_attachments(list: Vec<Value>, params: &Value) -> BridgeResult<Value> {
    let limit = parse_message_limit(field(params, "limit"))?;
    let kind_filter: Option<String> = match field(params, "kind") {
        None => None,
        Some(v) => {
            let s = v.as_str().unwrap_or("");
            if !matches!(s, "image" | "video" | "audio" | "sticker" | "file") {
                return Err(BridgeError::new("kind inválido", 400));
            }
            Some(s.to_string())
        }
    };

    // Grupos [messageId, entradas] das mensagens elegíveis, em ordem
    // ascendente; a página consome-os ao contrário.
    let build_groups = |msgs: &[Value]| -> Vec<(String, Vec<Value>)> {
        let mut groups: Vec<(String, Vec<Value>)> = Vec::new();
        for m in msgs {
            if m.get("deleted").and_then(Value::as_bool) == Some(true) {
                continue;
            }
            let Some(message_id) = m.get("id").and_then(Value::as_str) else {
                continue;
            };
            let Some(atts) = m.get("attachments").and_then(Value::as_array) else {
                continue;
            };
            let mut entries: Vec<Value> = Vec::new();
            for att in atts {
                if !att.is_object() {
                    continue;
                }
                if let Some(kind) = &kind_filter {
                    if attachment_category(att) != kind.as_str() {
                        continue;
                    }
                }
                let mut entry = Map::new();
                entry.insert(
                    "messageId".to_string(),
                    Value::String(message_id.to_string()),
                );
                if let Some(ts) = field(m, "ts").filter(|v| v.is_number()).or_else(|| {
                    field(m, "sentAt").filter(|v| v.is_number())
                }) {
                    entry.insert("ts".to_string(), ts.clone());
                }
                entry.insert("attachment".to_string(), sanitized_attachment(att));
                entries.push(Value::Object(entry));
            }
            if !entries.is_empty() {
                groups.push((message_id.to_string(), entries));
            }
        }
        groups
    };

    let total: usize = build_groups(&list).iter().map(|g| g.1.len()).sum();

    let mut end = list.len();
    if let Some(before) = field_string(params, "before") {
        if !before.is_empty() {
            let idx = list
                .iter()
                .position(|m| m.get("id").and_then(Value::as_str) == Some(before.as_str()));
            match idx {
                Some(i) => end = i,
                None => return Err(BridgeError::new("cursor inválido", 410)),
            }
        }
    }

    let mut groups = build_groups(&list[..end]);
    groups.reverse();
    let mut entries: Vec<Value> = Vec::new();
    let mut last_included: Option<String> = None;
    let mut has_more = false;
    for (message_id, group_entries) in groups {
        if !entries.is_empty() && entries.len() + group_entries.len() > limit {
            has_more = true;
            break;
        }
        entries.extend(group_entries);
        last_included = Some(message_id);
    }

    let mut page = Map::new();
    page.insert("entries".to_string(), Value::Array(entries));
    page.insert("hasMore".to_string(), Value::Bool(has_more));
    if has_more {
        if let Some(id) = last_included {
            page.insert("nextCursor".to_string(), Value::String(id));
        }
    }
    page.insert("total".to_string(), Value::from(total));
    Ok(Value::Object(page))
}

// ---------------------------------------------------------------------------
// Media file naming / cache (bridge-server.mjs + server.mjs cacheMedia)
// ---------------------------------------------------------------------------

fn served_ext(content_type: &str, filename: Option<&str>) -> String {
    let mime = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_lowercase();
    let known = match mime.as_str() {
        "image/jpeg" => Some("jpg"),
        "image/png" => Some("png"),
        "image/webp" => Some("webp"),
        "image/gif" => Some("gif"),
        "image/svg+xml" => Some("svg"),
        "video/mp4" => Some("mp4"),
        "video/webm" => Some("webm"),
        "audio/mpeg" => Some("mp3"),
        "audio/ogg" => Some("ogg"),
        "audio/mp4" => Some("m4a"),
        "audio/wav" | "audio/x-wav" => Some("wav"),
        "application/pdf" => Some("pdf"),
        _ => None,
    };
    if let Some(ext) = known {
        return ext.to_string();
    }
    if let Some(name) = filename {
        if let Some(dot) = name.rfind('.') {
            let suffix = &name[dot + 1..];
            if !suffix.is_empty()
                && suffix.len() <= 10
                && suffix.chars().all(|c| c.is_ascii_alphanumeric())
            {
                return suffix.to_lowercase();
            }
        }
    }
    "bin".to_string()
}

pub fn served_media_file_name(id: &str, content_type: &str, filename: Option<&str>) -> String {
    let safe: String = id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .take(64)
        .collect();
    let safe = if safe.is_empty() {
        "media".to_string()
    } else {
        safe
    };
    let digest = Sha1::digest(id.as_bytes());
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "served-{safe}-{}.{}",
        &hex[..8],
        served_ext(content_type, filename)
    )
}

fn cache_ext_for_mime(content_type: &str) -> Option<&'static str> {
    let base = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_lowercase();
    Some(match base.as_str() {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/gif" => "gif",
        "image/webp" => "webp",
        "image/svg+xml" => "svg",
        "image/avif" => "avif",
        "video/mp4" => "mp4",
        "audio/ogg" => "ogg",
        "audio/opus" => "opus",
        "audio/webm" => "webm",
        "audio/mp4" => "m4a",
        "audio/mpeg" => "mp3",
        "audio/wav" | "audio/x-wav" => "wav",
        "audio/aac" => "aac",
        "audio/flac" => "flac",
        _ => return None,
    })
}

fn mime_for_cache_ext(ext: &str) -> Option<&'static str> {
    Some(match ext {
        "png" => "image/png",
        "jpg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "avif" => "image/avif",
        "mp4" => "video/mp4",
        "ogg" => "audio/ogg",
        "opus" => "audio/opus",
        "webm" => "audio/webm",
        "m4a" => "audio/mp4",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "aac" => "audio/aac",
        "flac" => "audio/flac",
        _ => return None,
    })
}

fn sanitize_cache_id(id: &str) -> String {
    id.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

pub fn media_cache_file_path(session_dir: &Path, id: &str, content_type: &str) -> PathBuf {
    let safe = sanitize_cache_id(id);
    let suffix = safe.rsplit('.').next().unwrap_or("");
    let ext = cache_ext_for_mime(content_type)
        .map(str::to_string)
        .unwrap_or_else(|| {
            if safe.contains('.') && !suffix.is_empty() && suffix.len() <= 5 {
                suffix.to_string()
            } else {
                "bin".to_string()
            }
        });
    session_dir.join("media").join(format!("{safe}.{ext}"))
}

pub fn cache_media(session_dir: &Path, id: &str, buffer: &[u8], content_type: &str) {
    let path = media_cache_file_path(session_dir, id, content_type);
    match std::fs::create_dir_all(path.parent().unwrap_or(session_dir))
        .and_then(|()| std::fs::write(&path, buffer))
    {
        Ok(()) => {}
        Err(err) => eprintln!("[signal] não consegui guardar media em cache: {err}"),
    }
}

pub fn read_cached_media(session_dir: &Path, id: &str) -> Option<MediaBytes> {
    let dir = session_dir.join("media");
    let prefix = format!("{}.", sanitize_cache_id(id));
    let mut names: Vec<std::path::PathBuf> = Vec::new();
    for entry in std::fs::read_dir(&dir).ok()? {
        let entry = entry.ok()?;
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with(&prefix) {
            names.push(entry.path());
        }
    }
    names.sort();
    let path = names.first()?;
    let buffer = std::fs::read(path).ok()?;
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_string();
    Some(MediaBytes {
        buffer,
        content_type: mime_for_cache_ext(&ext)
            .unwrap_or("application/octet-stream")
            .to_string(),
        filename: None,
    })
}

fn rand_suffix_6() -> String {
    const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut x = (now_ms() as u64) ^ ((std::process::id() as u64) << 32) ^ 0x9E3779B97F4A7C15;
    let mut out = String::with_capacity(6);
    for _ in 0..6 {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let idx = ((x >> 33) % 62) as usize;
        out.push(CHARS[idx] as char);
    }
    out
}

// ---------------------------------------------------------------------------
// App: store + backend + shared dispatch
// ---------------------------------------------------------------------------

pub struct App<B: SignalBackend> {
    store: Arc<Mutex<Store>>,
    backend: B,
    session_dir: PathBuf,
    token: Option<String>,
    media_inline_max: u64,
    // Per-subscriber unbounded channels (HTTP SSE + stdio event writer).
    // A std Mutex is fine here: sends are non-blocking. The Arc lets the
    // Wave-3 presage receive loop share the same hub/store via BridgeSink.
    event_subscribers: Arc<std::sync::Mutex<Vec<mpsc::UnboundedSender<Value>>>>,
    save_task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    shutting_down: AtomicBool,
}

/// Cloneable handles to the app's store + broadcast hub + debounced saver.
///
/// Wave-3 wiring: the presage backend's receive loop is spawned from the
/// backend itself, so it cannot borrow `App` directly. `main.rs` hands the
/// backend a `BridgeSink` (via `App::sink()`) after the `App` is built, and
/// the receive loop drives ingestion/broadcasts through these same handles
/// the dispatch layer uses. `UnlinkedBackend`/`FakeBackend` never use it.
#[derive(Clone)]
pub struct BridgeSink {
    store: Arc<Mutex<Store>>,
    event_subscribers: Arc<std::sync::Mutex<Vec<mpsc::UnboundedSender<Value>>>>,
    save_task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl BridgeSink {
    pub fn store(&self) -> Arc<Mutex<Store>> {
        Arc::clone(&self.store)
    }

    pub fn broadcast_event(&self, event: Value) {
        // No receivers (tests, early dispatch) is fine; closed subscribers
        // are pruned lazily on the next broadcast.
        let mut subs = self
            .event_subscribers
            .lock()
            .expect("event subscribers lock");
        subs.retain(|tx| tx.send(event.clone()).is_ok());
    }

    pub fn broadcast_typed(&self, event_type: &str, fields: Vec<(String, Value)>) {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String(event_type.to_string()));
        for (k, v) in fields {
            obj.insert(k, v);
        }
        self.broadcast_event(Value::Object(obj));
    }

    /// Debounced save: resets a 250 ms timer on every call (store.rs owns
    /// the dirty flag; this schedules the actual write).
    pub async fn schedule_save(&self) {
        let mut slot = self.save_task.lock().await;
        if let Some(handle) = slot.take() {
            handle.abort();
        }
        let store = Arc::clone(&self.store);
        let handle = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(250)).await;
            store.lock().await.save_now();
        });
        *slot = Some(handle);
    }
}

impl<B: SignalBackend> App<B> {
    /// Handles for a backend receive loop (see [`BridgeSink`]).
    pub fn sink(&self) -> BridgeSink {
        BridgeSink {
            store: Arc::clone(&self.store),
            event_subscribers: Arc::clone(&self.event_subscribers),
            save_task: Arc::clone(&self.save_task),
        }
    }

    pub fn new(
        store: Store,
        backend: B,
        session_dir: impl Into<PathBuf>,
        token: Option<String>,
        media_inline_max: u64,
    ) -> Self {
        let session_dir = session_dir.into();
        Self {
            store: Arc::new(Mutex::new(store)),
            backend,
            session_dir,
            token,
            media_inline_max,
            event_subscribers: Arc::new(std::sync::Mutex::new(Vec::new())),
            save_task: Arc::new(Mutex::new(None)),
            shutting_down: AtomicBool::new(false),
        }
    }

    pub fn backend(&self) -> &B {
        &self.backend
    }

    pub fn subscribe_events(&self) -> mpsc::UnboundedReceiver<Value> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.event_subscribers
            .lock()
            .expect("event subscribers lock")
            .push(tx);
        rx
    }

    pub fn broadcast_event(&self, event: Value) {
        // No receivers (tests, early dispatch) is fine; closed subscribers
        // are pruned lazily on the next broadcast.
        let mut subs = self
            .event_subscribers
            .lock()
            .expect("event subscribers lock");
        subs.retain(|tx| tx.send(event.clone()).is_ok());
    }

    fn broadcast_typed(&self, event_type: &str, fields: Vec<(String, Value)>) {
        let mut obj = Map::new();
        obj.insert("type".to_string(), Value::String(event_type.to_string()));
        for (k, v) in fields {
            obj.insert(k, v);
        }
        self.broadcast_event(Value::Object(obj));
    }

    /// Debounced save: resets a 250 ms timer on every call (store.rs owns
    /// the dirty flag; this schedules the actual write).
    pub async fn schedule_save(&self) {
        self.sink().schedule_save().await;
    }

    pub async fn shutdown(&self) {
        if self.shutting_down.swap(true, Ordering::SeqCst) {
            return;
        }
        {
            let mut slot = self.save_task.lock().await;
            if let Some(handle) = slot.take() {
                handle.abort();
            }
        }
        self.store.lock().await.save_now();
    }

    fn authorized(&self, headers: &HeaderMap) -> bool {
        let Some(token) = &self.token else {
            return true;
        };
        if let Some(auth) = headers.get(header::AUTHORIZATION) {
            if let Ok(s) = auth.to_str() {
                let mut parts = s.split_whitespace();
                if let (Some(scheme), Some(presented)) = (parts.next(), parts.next()) {
                    if scheme.eq_ignore_ascii_case("bearer") && presented == token.as_str() {
                        return true;
                    }
                }
            }
        }
        if let Some(h) = headers.get("x-bridge-token") {
            if h.to_str().ok() == Some(token.as_str()) {
                return true;
            }
        }
        false
    }

    fn authorized_events(&self, headers: &HeaderMap, query_token: Option<&str>) -> bool {
        if self.authorized(headers) {
            return true;
        }
        match (&self.token, query_token) {
            (Some(token), Some(q)) => q == token.as_str(),
            _ => false,
        }
    }

    fn present_opts(&self) -> PresentOpts {
        PresentOpts {
            my_number: self.backend.my_number(),
            my_ids: self.backend.my_ids(),
            my_name: self.backend.my_name(),
            own_profile_name: self.backend.own_profile_name(),
        }
    }

    pub fn capabilities_payload(&self) -> Value {
        let mut features: Vec<Value> = vec![
            Value::String("messages.page".to_string()),
            Value::String("attachments.page".to_string()),
        ];
        if self.backend.supports_media_file() {
            features.push(Value::String("media.file".to_string()));
        }
        let mut obj = Map::new();
        obj.insert(
            "capabilities".to_string(),
            Value::Array(
                CAPABILITIES
                    .iter()
                    .map(|c| Value::String(c.to_string()))
                    .collect(),
            ),
        );
        obj.insert(
            "protocol".to_string(),
            Value::String("bridge/1.7".to_string()),
        );
        obj.insert("features".to_string(), Value::Array(features));
        Value::Object(obj)
    }

    async fn resolve_get_media(&self, id: &str) -> BridgeResult<Option<MediaBytes>> {
        if let Some(cached) = read_cached_media(&self.session_dir, id) {
            if !cached.buffer.is_empty() {
                return Ok(Some(cached));
            }
        }
        let (context, meta) = {
            let store = self.store.lock().await;
            (store.attachment_context(id), store.find_attachment_meta(id))
        };
        // The Node getMedia handler swallows RPC failures (returns null);
        // mirror that: backend errors degrade to "not found".
        let media = match self.backend.get_media(id, &context).await {
            Ok(m) => m,
            Err(err) => {
                eprintln!("[signal] download de anexo falhou: {err}");
                None
            }
        };
        let Some(media) = media else {
            return Ok(None);
        };
        if media.buffer.is_empty() {
            return Ok(None);
        }
        let content_type = if media.content_type.is_empty() {
            meta.as_ref()
                .and_then(|m| m.mime_type.clone())
                .unwrap_or_else(|| "application/octet-stream".to_string())
        } else {
            media.content_type.clone()
        };
        cache_media(&self.session_dir, id, &media.buffer, &content_type);
        Ok(Some(MediaBytes {
            filename: media.filename.or_else(|| meta.map(|m| m.name)),
            content_type,
            buffer: media.buffer,
        }))
    }

    fn file_for_media_sync(&self, id: &str, media: &MediaBytes) -> BridgeResult<Value> {
        if media.buffer.len() > MEDIA_FILE_MAX_BYTES {
            return Err(BridgeError::new("media demasiado grande", 413));
        }
        let dir = self.session_dir.join("media");
        std::fs::create_dir_all(&dir).map_err(|e| BridgeError::new(e.to_string(), 500))?;
        let file_name = served_media_file_name(id, &media.content_type, media.filename.as_deref());
        let dest = dir.join(&file_name);
        let up_to_date = std::fs::metadata(&dest)
            .map(|m| m.len() as usize == media.buffer.len())
            .unwrap_or(false);
        if !up_to_date {
            let tmp = dir.join(format!(
                ".{file_name}.{}.{}.{}.tmp",
                std::process::id(),
                now_ms(),
                rand_suffix_6()
            ));
            std::fs::write(&tmp, &media.buffer)
                .map_err(|e| BridgeError::new(e.to_string(), 500))?;
            if let Err(err) = std::fs::rename(&tmp, &dest) {
                let _ = std::fs::remove_file(&tmp);
                return Err(BridgeError::new(err.to_string(), 500));
            }
        }
        let mut obj = Map::new();
        obj.insert(
            "path".to_string(),
            Value::String(format!("media/{file_name}")),
        );
        obj.insert(
            "contentType".to_string(),
            Value::String(media.content_type.clone()),
        );
        obj.insert("sizeBytes".to_string(), Value::from(media.buffer.len()));
        if let Some(name) = &media.filename {
            obj.insert("filename".to_string(), Value::String(name.clone()));
        }
        Ok(Value::Object(obj))
    }

    // -- dispatch ---------------------------------------------------------------

    pub async fn dispatch(&self, method: &str, params: &Value) -> BridgeResult<Value> {
        match method {
            "health" => Ok(ok_value()),
            "capabilities" => Ok(self.capabilities_payload()),
            "conversations" => {
                let my_ids = self.backend.my_ids();
                let my_name = self.backend.my_name();
                let mut store = self.store.lock().await;
                let list = store.conversations_list(&my_ids, &my_name);
                Ok(serde_json::to_value(&list).unwrap_or(Value::Array(vec![])))
            }
            "messages" => {
                let conversation_id = field_string(params, "conversationId").unwrap_or_default();
                let opts = self.present_opts();
                let messages = {
                    let store = self.store.lock().await;
                    store.messages_list(&conversation_id, &opts)
                };
                let list = serde_json::to_value(&messages)
                    .ok()
                    .and_then(|v| v.as_array().cloned())
                    .unwrap_or_default();
                paginate_messages(list, params)
            }
            "attachments" => {
                let conversation_id = field_string(params, "conversationId").unwrap_or_default();
                let opts = self.present_opts();
                let messages = {
                    let store = self.store.lock().await;
                    store.messages_list(&conversation_id, &opts)
                };
                let list = serde_json::to_value(&messages)
                    .ok()
                    .and_then(|v| v.as_array().cloned())
                    .unwrap_or_default();
                paginate_attachments(list, params)
            }
            "send" => self.handle_send(params).await,
            "edit" => {
                self.handle_edit(params).await?;
                Ok(ok_value())
            }
            "react" => {
                self.handle_react(params).await?;
                Ok(ok_value())
            }
            "typing" => {
                self.handle_typing(params).await?;
                Ok(ok_value())
            }
            "read" => {
                self.handle_read(params).await?;
                Ok(ok_value())
            }
            "delete" => {
                self.handle_delete(params).await?;
                Ok(ok_value())
            }
            "search" => Err(BridgeError::new(
                "search não implementado nesta bridge",
                501,
            )),
            "hide" => self.handle_hide(params).await,
            "getMedia" => {
                let id = field_string(params, "id").unwrap_or_default();
                let media = self
                    .resolve_get_media(&id)
                    .await?
                    .ok_or_else(|| BridgeError::new(format!("media not found: {id}"), 404))?;
                if media.buffer.len() as u64 > self.media_inline_max {
                    return Err(BridgeError::new(
                        "media demasiado grande para getMedia inline; usa getMediaFile",
                        413,
                    ));
                }
                let mut obj = Map::new();
                obj.insert(
                    "contentType".to_string(),
                    Value::String(media.content_type.clone()),
                );
                if let Some(name) = &media.filename {
                    obj.insert("filename".to_string(), Value::String(name.clone()));
                }
                obj.insert(
                    "dataBase64".to_string(),
                    Value::String(BASE64.encode(&media.buffer)),
                );
                Ok(Value::Object(obj))
            }
            "getMediaFile" => {
                let id = field_string(params, "id").unwrap_or_default();
                let media = self
                    .resolve_get_media(&id)
                    .await?
                    .ok_or_else(|| BridgeError::new("media não encontrada", 404))?;
                self.file_for_media_sync(&id, &media)
            }
            "authStatus" => {
                let status = self.backend.status().await?;
                Ok(auth_status_value(&status))
            }
            "authQr" => {
                let qr = self.backend.qr().await?;
                let mut obj = Map::new();
                obj.insert(
                    "qr".to_string(),
                    qr.map(Value::String).unwrap_or(Value::Null),
                );
                Ok(Value::Object(obj))
            }
            "authCookie" => {
                let status = self.backend.cookie().await?;
                Ok(auth_status_value(&status))
            }
            "authLogout" => {
                self.backend.logout().await?;
                Ok(ok_value())
            }
            "setupInstall" => Err(BridgeError::new("setup não suportado nesta bridge", 501)),
            "setupCancel" => Err(BridgeError::new("setup não suportado nesta bridge", 501)),
            _ => Err(BridgeError::new(
                format!("método desconhecido: {method}"),
                404,
            )),
        }
    }

    // -- handlers (server.mjs semantics) ----------------------------------------

    async fn handle_send(&self, params: &Value) -> BridgeResult<Value> {
        require_logged_in(self.backend.is_logged_in())?;
        let raw_conv = field_string(params, "conversationId").unwrap_or_default();
        let external_id = strip_after_first_colon(&raw_conv);

        let (is_group, chat_title) = {
            let store = self.store.lock().await;
            (
                store.is_group_external(&external_id),
                store.chat_title(&external_id),
            )
        };

        // Reply resolution happens before any send (never send silently
        // without the quote the user asked for).
        let reply_param = field(params, "replyTo").filter(|v| truthy(v)).cloned();
        let mut record_hit: Option<RecordHit> = None;
        if let Some(reply) = &reply_param {
            let hit = {
                let store = self.store.lock().await;
                store.find_record(&FindRecordQuery {
                    id: field_string(reply, "id"),
                    text: field_string(reply, "text"),
                    author: field_string(reply, "author"),
                    external_id: Some(external_id.clone()),
                })
            };
            let Some(hit) = hit else {
                return Err(BridgeError::new(
                    "mensagem citada não encontrada nesta sessão — não consigo fazer reply",
                    404,
                ));
            };
            if hit.external_id != external_id {
                return Err(BridgeError::new(
                    "a mensagem citada pertence a outra conversa",
                    400,
                ));
            }
            record_hit = Some(hit);
        }

        // Attachments with bytes are validated + cached; metadata-only
        // attachments are ignored (nothing to send).
        let raw_attachments: Vec<Value> = field(params, "attachments")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut sent_attachments: Vec<Value> = Vec::new();
        let mut data_uris: Vec<String> = Vec::new();
        for a in &raw_attachments {
            let Some(data_b64) = field_string(a, "dataBase64").filter(|s| !s.is_empty()) else {
                continue;
            };
            let mime_type = field_string(a, "mimeType")
                .or_else(|| field_string(a, "contentType"))
                .unwrap_or_else(|| "application/octet-stream".to_string());
            let buffer = BASE64
                .decode(data_b64.trim())
                .map_err(|_| BridgeError::new("anexo inválido (base64)", 400))?;
            if buffer.len() > MAX_IMAGE_BYTES {
                return Err(BridgeError::new(
                    "imagem demasiado grande (máx. 10 MB)",
                    400,
                ));
            }
            let name = field_string(a, "name")
                .unwrap_or_else(|| "imagem".to_string())
                .chars()
                .map(|c| {
                    if matches!(c, ';' | '\r' | '\n') {
                        '_'
                    } else {
                        c
                    }
                })
                .collect::<String>();
            data_uris.push(format!(
                "data:{mime_type};filename={name};base64,{data_b64}"
            ));
            let media_id = format!("upload-{}-{}", now_ms(), rand_suffix_6());
            cache_media(&self.session_dir, &media_id, &buffer, &mime_type);
            let kind_raw = field_string(a, "kind").unwrap_or_default();
            let kind = if ["image", "audio", "voice", "video", "file"].contains(&kind_raw.as_str())
            {
                kind_raw.clone()
            } else if mime_type.starts_with("image/") {
                "image".to_string()
            } else {
                "file".to_string()
            };
            let meta = field_string(a, "meta").unwrap_or_else(|| {
                crate::normalize::format_attachment_meta(
                    Some(&mime_type),
                    Some(buffer.len() as i64),
                )
            });
            let att = crate::normalize::AttachmentRef {
                name: name.clone(),
                meta,
                kind: Some(kind),
                mime_type: Some(mime_type.clone()),
                size_bytes: Some(buffer.len() as i64),
                duration_ms: field(a, "durationMs").and_then(crate::normalize::value_to_i64),
                width: field(a, "width").and_then(crate::normalize::value_to_i64),
                height: field(a, "height").and_then(crate::normalize::value_to_i64),
                id: Some(media_id.clone()),
                url: Some(format!("/media/{media_id}")),
                extra: Map::new(),
            };
            sent_attachments.push(serde_json::to_value(&att).unwrap_or(Value::Null));
        }

        let text_raw = field_string(params, "text").unwrap_or_default();
        let text_present = !text_raw.is_empty();
        if !raw_attachments.is_empty() && data_uris.is_empty() && !text_present {
            return Err(BridgeError::new(
                "anexos sem dados — os bytes perderam-se ao reiniciar; anexa outra vez",
                400,
            ));
        }

        let styled = markers_to_signal_styles(&text_raw);
        let quote_req = record_hit.as_ref().map(|hit| {
            let reply_text = reply_param
                .as_ref()
                .and_then(|r| field_string(r, "text"))
                .unwrap_or_default();
            QuoteRequest {
                timestamp: hit.signal_ts,
                author: hit
                    .author_number
                    .clone()
                    .or_else(|| hit.author_id.clone())
                    .unwrap_or_default(),
                message_plain: markers_to_signal_styles(if hit.message_text.is_empty() {
                    &reply_text
                } else {
                    &hit.message_text
                })
                .text,
            }
        });

        let ts = self
            .backend
            .send_message(SendRequest {
                external_id: external_id.clone(),
                is_group,
                text_plain: styled.text.clone(),
                text_styles: styled.text_styles.clone(),
                attachment_data_uris: data_uris,
                quote: quote_req,
            })
            .await?;

        let reply_to_value: Option<Value> = match &record_hit {
            Some(hit) => {
                let mut extra = Map::new();
                extra.insert("id".to_string(), Value::String(hit.id.clone()));
                let author = if hit.side == "out" {
                    self.backend.my_name()
                } else {
                    hit.author_name.clone().unwrap_or_else(|| {
                        reply_param
                            .as_ref()
                            .and_then(|r| field_string(r, "author"))
                            .unwrap_or_default()
                    })
                };
                extra.insert("author".to_string(), Value::String(author));
                if hit.side == "out" {
                    extra.insert("authorIsYou".to_string(), Value::Bool(true));
                }
                extra.insert("text".to_string(), Value::String(hit.message_text.clone()));
                Some(Value::Object(extra))
            }
            None => reply_param.clone(),
        };

        let message = build_message(BuildMessageInput {
            id: format!("{external_id}:{ts}"),
            conversation_id: format!("{PROVIDER_ID}:{external_id}"),
            side: "out".to_string(),
            author_name: self.backend.my_name(),
            text: text_raw,
            ts: Some(ts),
            platform_name: crate::normalize::PLATFORM_NAME.to_string(),
            status: Some("sent".to_string()),
            edited: false,
            edit_history: None,
            deleted: false,
            reply_to: reply_to_value,
            reactions: None,
            attachments: if sent_attachments.is_empty() {
                None
            } else {
                Some(sent_attachments)
            },
        });
        let norm = NormalizedEnvelope {
            external_id: external_id.clone(),
            title: chat_title.unwrap_or_else(|| external_id.clone()),
            is_group,
            is_outgoing: true,
            author_id: self.backend.my_number(),
            author_number: self.backend.my_number(),
            message,
            reaction: None,
            remote_delete: false,
            edit: None,
            target_timestamp: None,
        };
        let outcome = {
            let mut store = self.store.lock().await;
            store.apply_normalized(&norm)
        };
        self.schedule_save().await;
        // Stored attachments never carry dataBase64 (build/normalize strip it).
        Ok(serde_json::to_value(&outcome.message).unwrap_or(Value::Null))
    }

    fn own_target_id(params: &Value) -> String {
        field_string(params, "messageId")
            .or_else(|| field_string(params, "id"))
            .unwrap_or_default()
    }

    async fn handle_edit(&self, params: &Value) -> BridgeResult<()> {
        require_logged_in(self.backend.is_logged_in())?;
        let text = field_string(params, "text").unwrap_or_default();
        if text.trim().is_empty() {
            return Err(BridgeError::new("texto vazio", 400));
        }
        let target_id = Self::own_target_id(params);
        let (rec, _msg) = {
            let store = self.store.lock().await;
            store.own_outgoing_record(&target_id)?
        };
        let is_group = {
            let store = self.store.lock().await;
            store.is_group_external(&rec.external_id)
        };
        let styled = markers_to_signal_styles(&text);
        self.backend
            .edit_message(EditRequest {
                external_id: rec.external_id.clone(),
                is_group,
                text_plain: styled.text,
                text_styles: styled.text_styles,
                edit_timestamp: rec.signal_ts,
            })
            .await?;
        let updated = {
            let mut store = self.store.lock().await;
            let msg = store
                .get_message_mut(&rec.external_id, &target_id)
                .ok_or_else(|| BridgeError::new("mensagem desconhecida nesta sessão", 404))?;
            // SIGNAL2: snapshot da versão anterior + nova ANTES de sobrescrever.
            let edit_ts = now_ms();
            let old_text = msg.text.clone();
            let old_at = msg.ts.unwrap_or(edit_ts);
            let history = appended_edit_history(
                msg.edit_history.as_deref(),
                &old_text,
                old_at,
                &text,
                edit_ts,
            );
            msg.edit_history = Some(history);
            msg.text = text;
            msg.edited = Some(true);
            msg.clone()
        };
        self.broadcast_typed(
            "message.updated",
            vec![
                (
                    "conversationId".to_string(),
                    Value::String(updated.conversation_id.clone()),
                ),
                (
                    "message".to_string(),
                    serde_json::to_value(&updated).unwrap_or(Value::Null),
                ),
            ],
        );
        self.schedule_save().await;
        Ok(())
    }

    async fn handle_delete(&self, params: &Value) -> BridgeResult<()> {
        require_logged_in(self.backend.is_logged_in())?;
        let target_id = Self::own_target_id(params);
        let (rec, _msg) = {
            let store = self.store.lock().await;
            store.own_outgoing_record(&target_id)?
        };
        let is_group = {
            let store = self.store.lock().await;
            store.is_group_external(&rec.external_id)
        };
        self.backend
            .delete_message(DeleteRequest {
                external_id: rec.external_id.clone(),
                is_group,
                target_timestamp: rec.signal_ts,
            })
            .await?;
        let updated = {
            let mut store = self.store.lock().await;
            let msg = store
                .get_message_mut(&rec.external_id, &target_id)
                .ok_or_else(|| BridgeError::new("mensagem desconhecida nesta sessão", 404))?;
            msg.text = "[mensagem apagada]".to_string();
            msg.deleted = Some(true);
            msg.attachments = None;
            msg.reactions = None;
            msg.clone()
        };
        self.broadcast_typed(
            "message.updated",
            vec![
                (
                    "conversationId".to_string(),
                    Value::String(updated.conversation_id.clone()),
                ),
                (
                    "message".to_string(),
                    serde_json::to_value(&updated).unwrap_or(Value::Null),
                ),
            ],
        );
        self.schedule_save().await;
        Ok(())
    }

    async fn handle_react(&self, params: &Value) -> BridgeResult<()> {
        require_logged_in(self.backend.is_logged_in())?;
        let target_id = Self::own_target_id(params);
        // Resolve: by id first (raw record), else text+author fallback.
        let (external_id, signal_ts, author_number, author_id) = if !target_id.is_empty() {
            let rec = {
                let store = self.store.lock().await;
                store.record_raw(&target_id)
            };
            let Some(rec) = rec else {
                return Err(BridgeError::new("mensagem desconhecida nesta sessão", 404));
            };
            (
                rec.external_id.clone(),
                rec.signal_ts,
                rec.author_number.clone(),
                rec.author_id.clone(),
            )
        } else {
            let hit = {
                let store = self.store.lock().await;
                store.find_record(&FindRecordQuery {
                    text: field_string(params, "text"),
                    author: field_string(params, "author"),
                    id: None,
                    external_id: None,
                })
            };
            let Some(hit) = hit else {
                return Err(BridgeError::new("mensagem desconhecida nesta sessão", 404));
            };
            (
                hit.external_id.clone(),
                hit.signal_ts,
                hit.author_number.clone(),
                hit.author_id.clone(),
            )
        };
        let emoji = field_string(params, "reaction")
            .or_else(|| field_string(params, "emoji"))
            .unwrap_or_default();
        let is_group = {
            let store = self.store.lock().await;
            store.is_group_external(&external_id)
        };
        self.backend
            .react(ReactRequest {
                external_id: external_id.clone(),
                is_group,
                emoji: emoji.clone(),
                target_author: author_number.or(author_id).unwrap_or_default(),
                target_timestamp: signal_ts,
            })
            .await?;
        // beginReaction only when addressed by id (Node parity).
        if !target_id.is_empty() {
            let updated = {
                let mut store = self.store.lock().await;
                store.get_message_mut(&external_id, &target_id).map(|msg| {
                    msg.reactions = if emoji.is_empty() {
                        None
                    } else {
                        Some(vec![emoji.clone()])
                    };
                    msg.clone()
                })
            };
            if let Some(updated) = updated {
                self.broadcast_typed(
                    "message.updated",
                    vec![
                        (
                            "conversationId".to_string(),
                            Value::String(updated.conversation_id.clone()),
                        ),
                        (
                            "message".to_string(),
                            serde_json::to_value(&updated).unwrap_or(Value::Null),
                        ),
                    ],
                );
                self.schedule_save().await;
            }
        }
        Ok(())
    }

    fn resolve_external_for_fire_and_forget(
        store: &Store,
        params: &Value,
    ) -> Result<String, BridgeError> {
        let raw = field_string(params, "conversationId")
            .or_else(|| field_string(params, "externalId"))
            .unwrap_or_default();
        let stripped = strip_provider_or_first(&raw);
        let external_id = store.alias_of(&stripped).unwrap_or(stripped);
        if external_id.is_empty() {
            return Err(BridgeError::new("conversationId é obrigatório", 400));
        }
        Ok(external_id)
    }

    async fn handle_typing(&self, params: &Value) -> BridgeResult<()> {
        let external_id = {
            let store = self.store.lock().await;
            Self::resolve_external_for_fire_and_forget(&store, params)?
        };
        if !self.backend.is_logged_in() {
            return Ok(());
        }
        let is_group = {
            let store = self.store.lock().await;
            store.is_group_external(&external_id)
        };
        let stop = field(params, "typing").is_some_and(|v| v.as_bool() == Some(false));
        if let Err(err) = self
            .backend
            .typing(TypingRequest {
                external_id,
                is_group,
                stop,
            })
            .await
        {
            // Fire-and-forget: backend failures are logged, never surfaced.
            eprintln!("[signal] sendTyping falhou: {err}");
        }
        Ok(())
    }

    async fn handle_read(&self, params: &Value) -> BridgeResult<()> {
        let (external_id, is_group, groups, message_ids) = {
            let store = self.store.lock().await;
            let external_id = Self::resolve_external_for_fire_and_forget(&store, params)?;
            let is_group = store.is_group_external(&external_id);
            let my_number = self.backend.my_number();
            let mut groups: Vec<ReadGroup> = Vec::new();
            let mut message_ids: Vec<String> = Vec::new();
            let ids: Vec<Value> = field(params, "messageIds")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            for raw_id in &ids {
                let Some(id) = js_string(raw_id) else {
                    continue;
                };
                if !message_ids.contains(&id) {
                    message_ids.push(id.clone());
                }
                let rec = store.record_raw(&id);
                let ts = rec
                    .as_ref()
                    .and_then(|r| (r.signal_ts > 0).then_some(r.signal_ts))
                    .or_else(|| id.rsplit(':').next().and_then(|s| s.parse::<i64>().ok()))
                    .unwrap_or(0);
                if ts <= 0 {
                    continue;
                }
                let author_raw = rec
                    .as_ref()
                    .and_then(|r| r.author_number.clone().or_else(|| r.author_id.clone()))
                    .or_else(|| (!is_group).then(|| external_id.clone()));
                let Some(author_raw) = author_raw else {
                    continue;
                };
                if author_raw.is_empty() || my_number.as_deref() == Some(author_raw.as_str()) {
                    continue;
                }
                let author = store.alias_of(&author_raw).unwrap_or(author_raw);
                match groups.iter_mut().find(|g| g.author == author) {
                    Some(g) => {
                        if !g.timestamps.contains(&ts) {
                            g.timestamps.push(ts);
                        }
                    }
                    None => groups.push(ReadGroup {
                        author,
                        timestamps: vec![ts],
                    }),
                }
            }
            (external_id, is_group, groups, message_ids)
        };
        let _ = (external_id, is_group);
        if !self.backend.is_logged_in() {
            return Ok(());
        }
        if let Err(err) = self.backend.read_receipts(groups).await {
            eprintln!("[signal] sendReceipt falhou: {err}");
            return Ok(());
        }
        // Backend accepted the receipts: keep the local store coherent.
        // Decrement unread per resolved incoming message (deduped,
        // floor 0, exactly once via the read transition), persist and
        // tell the app which conversations changed.
        let touched = {
            let mut store = self.store.lock().await;
            store.mark_incoming_messages_read(&message_ids)
        };
        if !touched.is_empty() {
            self.schedule_save().await;
            for ext in touched {
                self.broadcast_typed(
                    "conversation.updated",
                    vec![(
                        "conversationId".to_string(),
                        Value::String(format!("{PROVIDER_ID}:{ext}")),
                    )],
                );
            }
        }
        Ok(())
    }

    async fn handle_hide(&self, params: &Value) -> BridgeResult<Value> {
        let raw = field_string(params, "conversationId")
            .or_else(|| field_string(params, "externalId"))
            .unwrap_or_default();
        let external_id = strip_after_first_colon(&raw);
        let message_id = field_string(params, "messageId").unwrap_or_default();
        {
            let mut store = self.store.lock().await;
            store.hide(&external_id, &message_id)?;
        }
        self.schedule_save().await;
        Ok(ok_value())
    }
}

fn ok_value() -> Value {
    let mut obj = Map::new();
    obj.insert("ok".to_string(), Value::Bool(true));
    Value::Object(obj)
}

fn auth_status_value(status: &crate::backend::AuthStatus) -> Value {
    let mut obj = Map::new();
    obj.insert("state".to_string(), Value::String(status.state.clone()));
    obj.insert("detail".to_string(), Value::String(status.detail.clone()));
    if let Some(label) = &status.account_label {
        obj.insert("accountLabel".to_string(), Value::String(label.clone()));
    }
    Value::Object(obj)
}

/// JS send/hide extraction: everything after the first ':'.
fn strip_after_first_colon(raw: &str) -> String {
    match raw.find(':') {
        Some(i) => raw[i + 1..].to_string(),
        None => raw.to_string(),
    }
}

/// JS typing/read extraction: strip `com.strawberry.signal:` prefix when
/// present, else everything after the first ':'.
fn strip_provider_or_first(raw: &str) -> String {
    if let Some(stripped) = raw.strip_prefix(&format!("{PROVIDER_ID}:")) {
        stripped.to_string()
    } else {
        strip_after_first_colon(raw)
    }
}

// ---------------------------------------------------------------------------
// HTTP transport (axum)
// ---------------------------------------------------------------------------

fn add_cors(headers: &mut HeaderMap) {
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("Content-Type, Authorization, X-Bridge-Token"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, OPTIONS"),
    );
}

fn response_with_headers(status: StatusCode, headers: HeaderMap, body: Body) -> Response {
    let mut builder = Response::builder().status(status);
    for (name, value) in headers.iter() {
        builder = builder.header(name.clone(), value.clone());
    }
    builder.body(body).expect("response")
}

fn json_response(status: StatusCode, body: &Value) -> Response {
    let mut headers = HeaderMap::new();
    add_cors(&mut headers);
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response_with_headers(
        status,
        headers,
        Body::from(serde_json::to_string(body).unwrap_or_else(|_| "{}".into())),
    )
}

fn error_response(err: &BridgeError) -> Response {
    let status = StatusCode::from_u16(err.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut obj = Map::new();
    obj.insert("error".to_string(), Value::String(err.message.clone()));
    json_response(status, &Value::Object(obj))
}

fn unauthorized_response() -> Response {
    error_response(&BridgeError::new(
        "não autorizado: token da bridge em falta ou inválido",
        401,
    ))
}

async fn dispatch_response<B: SignalBackend>(
    app: &App<B>,
    method: &str,
    params: &Value,
) -> Response {
    match app.dispatch(method, params).await {
        Ok(result) => json_response(StatusCode::OK, &result),
        Err(err) => {
            eprintln!("[bridge] {method} falhou: {}", err.message);
            error_response(&err)
        }
    }
}

async fn health_handler() -> Response {
    json_response(StatusCode::OK, &ok_value())
}

async fn capabilities_handler<B: SignalBackend>(
    State(app): State<Arc<App<B>>>,
    headers: HeaderMap,
) -> Response {
    if !app.authorized(&headers) {
        return unauthorized_response();
    }
    json_response(StatusCode::OK, &app.capabilities_payload())
}

async fn conversations_handler<B: SignalBackend>(
    State(app): State<Arc<App<B>>>,
    headers: HeaderMap,
) -> Response {
    if !app.authorized(&headers) {
        return unauthorized_response();
    }
    dispatch_response(&app, "conversations", &Value::Object(Map::new())).await
}

async fn messages_handler<B: SignalBackend>(
    State(app): State<Arc<App<B>>>,
    headers: HeaderMap,
    AxumPath(external_id): AxumPath<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if !app.authorized(&headers) {
        return unauthorized_response();
    }
    let mut params = Map::new();
    params.insert("conversationId".to_string(), Value::String(external_id));
    if let Some(limit) = query.get("limit") {
        params.insert("limit".to_string(), Value::String(limit.clone()));
    }
    if let Some(before) = query.get("before") {
        params.insert("before".to_string(), Value::String(before.clone()));
    }
    dispatch_response(&app, "messages", &Value::Object(params)).await
}

async fn attachments_handler<B: SignalBackend>(
    State(app): State<Arc<App<B>>>,
    headers: HeaderMap,
    AxumPath(external_id): AxumPath<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if !app.authorized(&headers) {
        return unauthorized_response();
    }
    let mut params = Map::new();
    params.insert("conversationId".to_string(), Value::String(external_id));
    if let Some(limit) = query.get("limit") {
        params.insert("limit".to_string(), Value::String(limit.clone()));
    }
    if let Some(before) = query.get("before") {
        params.insert("before".to_string(), Value::String(before.clone()));
    }
    if let Some(kind) = query.get("kind") {
        params.insert("kind".to_string(), Value::String(kind.clone()));
    }
    dispatch_response(&app, "attachments", &Value::Object(params)).await
}

async fn search_handler<B: SignalBackend>(
    State(app): State<Arc<App<B>>>,
    headers: HeaderMap,
    AxumPath(external_id): AxumPath<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if !app.authorized(&headers) {
        return unauthorized_response();
    }
    let mut params = Map::new();
    params.insert("conversationId".to_string(), Value::String(external_id));
    params.insert(
        "q".to_string(),
        Value::String(query.get("q").cloned().unwrap_or_default()),
    );
    if let Some(limit) = query
        .get("limit")
        .filter(|s| !s.is_empty() && s.chars().all(|c| c.is_ascii_digit()))
        .and_then(|s| s.parse::<i64>().ok())
    {
        params.insert("limit".to_string(), Value::from(limit));
    }
    dispatch_response(&app, "search", &Value::Object(params)).await
}

struct EventStream {
    rx: mpsc::UnboundedReceiver<Value>,
    started: bool,
}

impl futures_core::Stream for EventStream {
    type Item = Result<axum::response::sse::Event, std::convert::Infallible>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = &mut *self;
        if !this.started {
            this.started = true;
            return std::task::Poll::Ready(Some(Ok(
                axum::response::sse::Event::default().comment("strawberry-bridge")
            )));
        }
        match this.rx.poll_recv(cx) {
            std::task::Poll::Ready(Some(value)) => {
                let event = axum::response::sse::Event::default().json_data(&value);
                let event = match event {
                    Ok(e) => e,
                    Err(_) => axum::response::sse::Event::default().data(value.to_string()),
                };
                std::task::Poll::Ready(Some(Ok(event)))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

async fn events_handler<B: SignalBackend>(
    State(app): State<Arc<App<B>>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if !app.authorized_events(&headers, query.get("token").map(String::as_str)) {
        return unauthorized_response();
    }
    let rx = app.subscribe_events();
    let stream = EventStream { rx, started: false };
    let mut response = axum::response::Sse::new(stream)
        .keep_alive(
            axum::response::sse::KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("ping"),
        )
        .into_response();
    response.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    response
}

fn sanitize_filename_for_header(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c == '"' || c == '\r' || c == '\n' || !(c.is_ascii_graphic() || c == ' ') {
                '_'
            } else {
                c
            }
        })
        .collect()
}

async fn media_handler<B: SignalBackend>(
    State(app): State<Arc<App<B>>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if !app.authorized(&headers) {
        return unauthorized_response();
    }
    let media = match app.resolve_get_media(&id).await {
        Ok(m) => m,
        Err(err) => {
            eprintln!("[bridge] media falhou: {}", err.message);
            None
        }
    };
    let Some(media) = media else {
        return error_response(&BridgeError::new(format!("media not found: {id}"), 404));
    };
    let mut header_map = HeaderMap::new();
    add_cors(&mut header_map);
    header_map.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(&media.content_type)
            .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream")),
    );
    header_map.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=86400"),
    );
    if let Some(name) = &media.filename {
        let disposition = format!(
            "inline; filename=\"{}\"",
            sanitize_filename_for_header(name)
        );
        if let Ok(v) = HeaderValue::from_str(&disposition) {
            header_map.insert(header::CONTENT_DISPOSITION, v);
        }
    }
    response_with_headers(StatusCode::OK, header_map, Body::from(media.buffer))
}

fn parse_body_json(body: &Bytes) -> Result<Value, Response> {
    if body.is_empty() {
        return Ok(Value::Object(Map::new()));
    }
    serde_json::from_slice::<Value>(body).map_err(|e| {
        // Node readJson throws and the route catch maps it to 500 {error}.
        error_response(&BridgeError::new(e.to_string(), 500))
    })
}

async fn post_handler<B: SignalBackend>(
    app: &App<B>,
    headers: &HeaderMap,
    body: Bytes,
    method: &str,
    read_body: bool,
) -> Response {
    if !app.authorized(headers) {
        return unauthorized_response();
    }
    let params = if read_body {
        match parse_body_json(&body) {
            Ok(p) => p,
            Err(r) => return r,
        }
    } else {
        Value::Object(Map::new())
    };
    dispatch_response(app, method, &params).await
}

async fn auth_status_handler<B: SignalBackend>(
    State(app): State<Arc<App<B>>>,
    headers: HeaderMap,
) -> Response {
    if !app.authorized(&headers) {
        return unauthorized_response();
    }
    dispatch_response(&app, "authStatus", &Value::Object(Map::new())).await
}

async fn auth_qr_handler<B: SignalBackend>(
    State(app): State<Arc<App<B>>>,
    headers: HeaderMap,
) -> Response {
    if !app.authorized(&headers) {
        return unauthorized_response();
    }
    dispatch_response(&app, "authQr", &Value::Object(Map::new())).await
}

async fn fallback_handler<B: SignalBackend>(
    State(app): State<Arc<App<B>>>,
    req: Request<Body>,
) -> Response {
    if req.method() == Method::OPTIONS {
        let mut headers = HeaderMap::new();
        add_cors(&mut headers);
        return response_with_headers(StatusCode::NO_CONTENT, headers, Body::empty());
    }
    if !app.authorized(req.headers()) {
        return unauthorized_response();
    }
    error_response(&BridgeError::new(
        format!("not found: {} {}", req.method(), req.uri().path()),
        404,
    ))
}

pub async fn run_http<B: SignalBackend + 'static>(
    app: Arc<App<B>>,
    port: u16,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let router = Router::new()
        .route("/health", get(health_handler))
        .route("/capabilities", get(capabilities_handler::<B>))
        .route("/conversations", get(conversations_handler::<B>))
        .route("/conversations/:id/messages", get(messages_handler::<B>))
        .route(
            "/conversations/:id/attachments",
            get(attachments_handler::<B>),
        )
        .route(
            "/conversations/:id/messages/search",
            get(search_handler::<B>),
        )
        .route("/events", get(events_handler::<B>))
        .route("/media/:id", get(media_handler::<B>))
        .route(
            "/messages/send",
            post(
                |state: State<Arc<App<B>>>, headers: HeaderMap, body: Bytes| async move {
                    post_handler(&state.0, &headers, body, "send", true).await
                },
            ),
        )
        .route(
            "/messages/edit",
            post(
                |state: State<Arc<App<B>>>, headers: HeaderMap, body: Bytes| async move {
                    post_handler(&state.0, &headers, body, "edit", true).await
                },
            ),
        )
        .route(
            "/messages/react",
            post(
                |state: State<Arc<App<B>>>, headers: HeaderMap, body: Bytes| async move {
                    post_handler(&state.0, &headers, body, "react", true).await
                },
            ),
        )
        .route(
            "/messages/typing",
            post(
                |state: State<Arc<App<B>>>, headers: HeaderMap, body: Bytes| async move {
                    post_handler(&state.0, &headers, body, "typing", true).await
                },
            ),
        )
        .route(
            "/messages/read",
            post(
                |state: State<Arc<App<B>>>, headers: HeaderMap, body: Bytes| async move {
                    post_handler(&state.0, &headers, body, "read", true).await
                },
            ),
        )
        .route(
            "/messages/delete",
            post(
                |state: State<Arc<App<B>>>, headers: HeaderMap, body: Bytes| async move {
                    post_handler(&state.0, &headers, body, "delete", true).await
                },
            ),
        )
        .route(
            "/messages/hide",
            post(
                |state: State<Arc<App<B>>>, headers: HeaderMap, body: Bytes| async move {
                    post_handler(&state.0, &headers, body, "hide", true).await
                },
            ),
        )
        .route("/auth/status", get(auth_status_handler::<B>))
        .route("/auth/qr", get(auth_qr_handler::<B>))
        .route(
            "/auth/cookie",
            post(
                |state: State<Arc<App<B>>>, headers: HeaderMap, body: Bytes| async move {
                    post_handler(&state.0, &headers, body, "authCookie", true).await
                },
            ),
        )
        .route(
            "/auth/logout",
            post(
                |state: State<Arc<App<B>>>, headers: HeaderMap, body: Bytes| async move {
                    post_handler(&state.0, &headers, body, "authLogout", false).await
                },
            ),
        )
        .route(
            "/setup/install",
            post(
                |state: State<Arc<App<B>>>, headers: HeaderMap, body: Bytes| async move {
                    post_handler(&state.0, &headers, body, "setupInstall", true).await
                },
            ),
        )
        .route(
            "/setup/cancel",
            post(
                |state: State<Arc<App<B>>>, headers: HeaderMap, body: Bytes| async move {
                    post_handler(&state.0, &headers, body, "setupCancel", false).await
                },
            ),
        )
        .fallback(fallback_handler::<B>)
        .with_state(app);

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            wait_for_shutdown_signal().await;
        })
        .await?;
    Ok(())
}

pub async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

// ---------------------------------------------------------------------------
// stdio transport (NDJSON)
// ---------------------------------------------------------------------------

async fn write_stdout_line(
    stdout: &Arc<Mutex<BufWriter<tokio::io::Stdout>>>,
    line: &str,
) -> std::io::Result<()> {
    let mut out = stdout.lock().await;
    out.write_all(line.as_bytes()).await?;
    out.write_all(b"\n").await?;
    out.flush().await
}

pub async fn run_stdio<B: SignalBackend>(app: Arc<App<B>>) -> BridgeResult<()> {
    let (line_tx, mut line_rx) = mpsc::channel::<String>(64);
    let reader = tokio::spawn(async move {
        let stdin = tokio::io::stdin();
        let mut lines = BufReader::new(stdin).lines();
        loop {
            match lines.next_line().await {
                Ok(Some(line)) => {
                    if line_tx.send(line).await.is_err() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(_) => break,
            }
        }
    });

    let stdout = Arc::new(Mutex::new(BufWriter::new(tokio::io::stdout())));
    let mut events = app.subscribe_events();

    loop {
        tokio::select! {
            biased;
            line = line_rx.recv() => {
                let Some(line) = line else { break; }; // stdin EOF
                if line.trim().is_empty() {
                    continue;
                }
                let response = match serde_json::from_str::<Value>(&line) {
                    Ok(req) => {
                        let id = req.get("id").cloned().unwrap_or(Value::Null);
                        let method = req
                            .get("method")
                            .and_then(js_string)
                            .unwrap_or_default();
                        let params = req
                            .get("params")
                            .filter(|p| !p.is_null())
                            .cloned()
                            .unwrap_or_else(|| Value::Object(Map::new()));
                        let mut obj = Map::new();
                        obj.insert("id".to_string(), id);
                        match app.dispatch(&method, &params).await {
                            Ok(result) => {
                                obj.insert("result".to_string(), result);
                            }
                            Err(err) => {
                                eprintln!("[bridge:stdio] {}", err.message);
                                // Shape: {id, error:{code,message}}
                                let mut inner = Map::new();
                                inner.insert(
                                    "code".to_string(),
                                    Value::from(err.status),
                                );
                                inner.insert(
                                    "message".to_string(),
                                    Value::String(err.message.clone()),
                                );
                                obj.insert("error".to_string(), Value::Object(inner));
                            }
                        }
                        Value::Object(obj)
                    }
                    Err(err) => {
                        let mut obj = Map::new();
                        obj.insert("id".to_string(), Value::Null);
                        let mut inner = Map::new();
                        inner.insert("code".to_string(), Value::from(500));
                        inner.insert(
                            "message".to_string(),
                            Value::String(err.to_string()),
                        );
                        obj.insert("error".to_string(), Value::Object(inner));
                        Value::Object(obj)
                    }
                };
                let text = serde_json::to_string(&response).unwrap_or_else(|_| "{}".into());
                if write_stdout_line(&stdout, &text).await.is_err() {
                    break;
                }
            }
            event = events.recv() => {
                match event {
                    Some(ev) => {
                        let mut obj = Map::new();
                        obj.insert(
                            "method".to_string(),
                            Value::String("event".to_string()),
                        );
                        obj.insert("params".to_string(), ev);
                        let text = serde_json::to_string(&Value::Object(obj))
                            .unwrap_or_else(|_| "{}".into());
                        if write_stdout_line(&stdout, &text).await.is_err() {
                            break;
                        }
                    }
                    None => break,
                }
            }
        }
    }
    reader.abort();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{FakeBackend, MediaBytes, UnlinkedBackend};
    use crate::normalize::{build_message, BuildMessageInput};
    use crate::store::{Store, MAX_HIDDEN_IDS_PER_CONV};
    use serde_json::json;

    fn temp_session(name: &str) -> PathBuf {
        let unique = format!(
            "strawberry-sidecar-server-test-{}-{name}-{}",
            std::process::id(),
            now_ms()
        );
        let dir = std::env::temp_dir().join(unique);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    fn make_app(name: &str, logged_in: bool) -> (Arc<App<FakeBackend>>, PathBuf) {
        let dir = temp_session(name);
        let store = Store::load(dir.clone());
        let app = Arc::new(App::new(
            store,
            FakeBackend::new(logged_in),
            dir.clone(),
            None,
            MEDIA_INLINE_MAX_DEFAULT_BYTES,
        ));
        (app, dir)
    }

    fn seed_message(app: &App<FakeBackend>, ext: &str, ts: i64, side: &str, text: &str) {
        // Synchronous spawn_blocking-free seeding via a runtime-independent
        // path: tests run inside #[tokio::test], so block_on the lock.
        let ext = ext.to_string();
        let side = side.to_string();
        let text = text.to_string();
        let store = Arc::clone(&app.store);
        tokio::task::block_in_place(|| {
            let mut guard = store.blocking_lock();
            let m = build_message(BuildMessageInput {
                id: format!("{ext}:{ts}"),
                conversation_id: format!("com.strawberry.signal:{ext}"),
                side: side.clone(),
                author_name: if side == "out" { "Eu" } else { "Ana Martins" }.into(),
                text,
                ts: Some(ts),
                platform_name: "Signal".into(),
                status: Some(if side == "out" { "sent" } else { "received" }.into()),
                edited: false,
                edit_history: None,
                deleted: false,
                reply_to: None,
                reactions: None,
                attachments: None,
            });
            guard.apply_stored_message(
                &ext,
                "Ana Martins",
                false,
                Some(ext.clone()),
                Some(ext.clone()),
                m,
            );
        });
    }

    #[test]
    fn pagination_default_max_410_and_legacy() {
        let list: Vec<Value> = (0..120)
            .map(|i| json!({"id": format!("ext:{i}"), "text": format!("m{i}")}))
            .collect();
        // Legacy: no params -> bare array.
        let legacy = paginate_messages(list.clone(), &json!({})).unwrap();
        assert_eq!(legacy.as_array().unwrap().len(), 120);
        // Default limit 50 (last page).
        let page = paginate_messages(list.clone(), &json!({"limit": 50})).unwrap();
        assert_eq!(page["messages"].as_array().unwrap().len(), 50);
        assert_eq!(page["hasMore"], true);
        assert_eq!(page["nextCursor"], "ext:70");
        assert_eq!(page["total"], 120);
        // before without limit -> default 50 ending at cursor.
        let before = paginate_messages(list.clone(), &json!({"before": "ext:60"})).unwrap();
        assert_eq!(before["messages"].as_array().unwrap().len(), 50);
        assert_eq!(before["messages"][0]["id"], "ext:10");
        // Max clamp 200.
        let clamped = paginate_messages(list.clone(), &json!({"limit": "999"})).unwrap();
        assert_eq!(clamped["messages"].as_array().unwrap().len(), 120);
        assert_eq!(clamped["hasMore"], false);
        assert!(clamped.get("nextCursor").is_none());
        // Bad cursor -> 410.
        let err = paginate_messages(list.clone(), &json!({"before": "ext:nope"})).unwrap_err();
        assert_eq!(err.status, 410);
        // Bad limits -> 400.
        assert_eq!(
            paginate_messages(list.clone(), &json!({"limit": 0}))
                .unwrap_err()
                .status,
            400
        );
        assert_eq!(
            paginate_messages(list.clone(), &json!({"limit": "abc"}))
                .unwrap_err()
                .status,
            400
        );
        assert_eq!(
            paginate_messages(list.clone(), &json!({"limit": 1.5}))
                .unwrap_err()
                .status,
            400
        );
    }

    fn att_page_fixture() -> Vec<Value> {
        vec![
            json!({
                "id": "ext:100", "ts": 100, "text": "segredo-1",
                "editHistory": [{"text": "antes", "at": 100}],
                "attachments": [{
                    "name": "img1.png", "kind": "image", "mimeType": "image/png",
                    "url": "/media/img1", "sizeBytes": 11, "meta": "PNG · 1 KB",
                    "id": "att-img1", "width": 8, "height": 6,
                    "dataBase64": "AAAA", "text": "junk no anexo",
                    "editHistory": [{"text": "x", "at": 1}]
                }]
            }),
            json!({
                "id": "ext:200", "ts": 200, "text": "[mensagem apagada]",
                "deleted": true,
                "attachments": [{
                    "name": "apagado.png", "kind": "image", "mimeType": "image/png",
                    "url": "/media/apagado"
                }]
            }),
            json!({"id": "ext:300", "ts": 300, "text": "sem anexos"}),
            json!({
                "id": "ext:400", "ts": 400, "text": "segredo-4",
                "attachments": [
                    {
                        "name": "stk.webp", "kind": "sticker", "mimeType": "image/webp",
                        "url": "/media/stk", "sizeBytes": 22, "meta": "WEBP",
                        "waveform": [0.1, 0.2], "durationMs": 77,
                        "dataBase64": "BBBB", "id": "att-stk"
                    },
                    {
                        "name": "img2.png", "kind": "image", "mimeType": "image/png",
                        "url": "/media/img2", "sizeBytes": 33, "meta": "PNG"
                    },
                    {
                        "name": "voz.ogg", "kind": "voice", "mimeType": "audio/ogg",
                        "url": "/media/voz", "sizeBytes": 44, "meta": "OGG",
                        "durationMs": 1234, "waveform": [0.9]
                    }
                ]
            }),
            json!({
                "id": "ext:500", "ts": 500, "text": "segredo-5",
                "attachments": [
                    {
                        "name": "vid1.mp4", "kind": "video", "mimeType": "video/mp4",
                        "url": "/media/vid1", "sizeBytes": 55, "meta": "MP4"
                    },
                    {
                        "name": "file1.pdf", "kind": "file",
                        "mimeType": "application/pdf", "url": "/media/file1",
                        "sizeBytes": 66, "meta": "PDF"
                    },
                    {
                        "name": "img3.jpg", "mimeType": "image/jpeg",
                        "url": "/media/img3", "sizeBytes": 77, "meta": "JPG"
                    }
                ]
            }),
        ]
    }

    fn attachment_entry_names(page: &Value) -> Vec<String> {
        page["entries"]
            .as_array()
            .expect("entries")
            .iter()
            .map(|e| e["attachment"]["name"].as_str().expect("name").to_string())
            .collect()
    }

    #[test]
    fn attachments_pagination_entries_never_cuts_message() {
        let all_names = [
            "vid1.mp4", "file1.pdf", "img3.jpg", "stk.webp", "img2.png", "voz.ogg", "img1.png",
        ];
        // Default limit (50): tudo, mais-recente→mais-antiga, ordem original
        // dentro de cada mensagem; apagada/sem-anexos fora.
        let page = paginate_attachments(att_page_fixture(), &json!({})).unwrap();
        assert_eq!(attachment_entry_names(&page), all_names);
        assert_eq!(page["total"], 7);
        assert_eq!(page["hasMore"], false);
        assert!(page.get("nextCursor").is_none());
        let ids: Vec<&str> = page["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["messageId"].as_str().unwrap())
            .collect();
        assert_eq!(
            ids,
            ["ext:500", "ext:500", "ext:500", "ext:400", "ext:400", "ext:400", "ext:100"]
        );
        assert_eq!(page["entries"][0]["ts"], 500);
        assert_eq!(page["entries"][6]["ts"], 100);

        // limit conta ENTRADAS: 4 cabe a msg de 3 mas a seguinte (3) excede
        // → página para antes dela (mensagem nunca cortada).
        let p1 = paginate_attachments(att_page_fixture(), &json!({"limit": 4})).unwrap();
        assert_eq!(attachment_entry_names(&p1), ["vid1.mp4", "file1.pdf", "img3.jpg"]);
        assert_eq!(p1["hasMore"], true);
        assert_eq!(p1["nextCursor"], "ext:500");
        assert_eq!(p1["total"], 7);
        let p2 = paginate_attachments(
            att_page_fixture(),
            &json!({"limit": 4, "before": "ext:500"}),
        )
        .unwrap();
        assert_eq!(
            attachment_entry_names(&p2),
            ["stk.webp", "img2.png", "voz.ogg", "img1.png"]
        );
        assert_eq!(p2["hasMore"], false);
        assert!(p2.get("nextCursor").is_none());

        // 1.ª mensagem da página pode exceder o limit inteira: cadeia com
        // limit=2 devolve cada mensagem inteira, sem repetir nem saltar.
        let mut chained: Vec<String> = Vec::new();
        let c1 = paginate_attachments(att_page_fixture(), &json!({"limit": 2})).unwrap();
        assert_eq!(attachment_entry_names(&c1), ["vid1.mp4", "file1.pdf", "img3.jpg"]);
        assert_eq!(c1["nextCursor"], "ext:500");
        chained.extend(attachment_entry_names(&c1));
        let c2 = paginate_attachments(
            att_page_fixture(),
            &json!({"limit": 2, "before": c1["nextCursor"].clone()}),
        )
        .unwrap();
        assert_eq!(attachment_entry_names(&c2), ["stk.webp", "img2.png", "voz.ogg"]);
        assert_eq!(c2["nextCursor"], "ext:400");
        chained.extend(attachment_entry_names(&c2));
        let c3 = paginate_attachments(
            att_page_fixture(),
            &json!({"limit": 2, "before": c2["nextCursor"].clone()}),
        )
        .unwrap();
        assert_eq!(attachment_entry_names(&c3), ["img1.png"]);
        assert_eq!(c3["hasMore"], false);
        chained.extend(attachment_entry_names(&c3));
        assert_eq!(chained, all_names);
        let unique: std::collections::HashSet<&String> = chained.iter().collect();
        assert_eq!(unique.len(), chained.len(), "sem repetir entradas");

        // limit exato no fim de uma mensagem: hasMore continua true.
        let exact = paginate_attachments(att_page_fixture(), &json!({"limit": 3})).unwrap();
        assert_eq!(exact["entries"].as_array().unwrap().len(), 3);
        assert_eq!(exact["hasMore"], true);
        assert_eq!(exact["nextCursor"], "ext:500");

        // before exclui o cursor e continua estritamente antes (inclui
        // cursor de mensagem sem anexos, que existe na lista).
        let before = paginate_attachments(att_page_fixture(), &json!({"before": "ext:400"})).unwrap();
        assert_eq!(attachment_entry_names(&before), ["img1.png"]);
        let before_no_att = paginate_attachments(att_page_fixture(), &json!({"before": "ext:300"})).unwrap();
        assert_eq!(attachment_entry_names(&before_no_att), ["img1.png"]);

        // Lista vazia: página vazia honesta; cursor sobre ela → 410.
        let empty = paginate_attachments(vec![], &json!({})).unwrap();
        assert_eq!(empty["entries"], json!([]));
        assert_eq!(empty["hasMore"], false);
        assert_eq!(empty["total"], 0);
        assert!(empty.get("nextCursor").is_none());
        assert_eq!(
            paginate_attachments(vec![], &json!({"before": "ext:1"}))
                .unwrap_err()
                .status,
            410
        );
    }

    #[test]
    fn attachments_kind_filter_allowlist_and_errors() {
        // kind=image: categoria pelo mime quando kind falta (img3), sticker
        // webp NÃO entra (precedência sticker→image).
        let images = paginate_attachments(att_page_fixture(), &json!({"kind": "image"})).unwrap();
        assert_eq!(attachment_entry_names(&images), ["img3.jpg", "img2.png", "img1.png"]);
        assert_eq!(images["total"], 3);
        // Campos ausentes são omitidos: img3 não tem kind na fonte.
        assert!(images["entries"][0]["attachment"].get("kind").is_none());

        let sticker = paginate_attachments(att_page_fixture(), &json!({"kind": "sticker"})).unwrap();
        assert_eq!(attachment_entry_names(&sticker), ["stk.webp"]);
        assert_eq!(sticker["entries"][0]["attachment"]["waveform"], json!([0.1, 0.2]));
        assert_eq!(sticker["entries"][0]["attachment"]["durationMs"], 77);

        // voice conta como audio.
        let audio = paginate_attachments(att_page_fixture(), &json!({"kind": "audio"})).unwrap();
        assert_eq!(attachment_entry_names(&audio), ["voz.ogg"]);
        assert_eq!(audio["entries"][0]["attachment"]["durationMs"], 1234);

        let video = paginate_attachments(att_page_fixture(), &json!({"kind": "video"})).unwrap();
        assert_eq!(attachment_entry_names(&video), ["vid1.mp4"]);
        let file = paginate_attachments(att_page_fixture(), &json!({"kind": "file"})).unwrap();
        assert_eq!(attachment_entry_names(&file), ["file1.pdf"]);

        // Paginação com filtro: limit=1 encadeia por mensagem filtrada.
        let f1 = paginate_attachments(
            att_page_fixture(),
            &json!({"kind": "image", "limit": 1}),
        )
        .unwrap();
        assert_eq!(attachment_entry_names(&f1), ["img3.jpg"]);
        assert_eq!(f1["nextCursor"], "ext:500");
        let f2 = paginate_attachments(
            att_page_fixture(),
            &json!({"kind": "image", "limit": 1, "before": "ext:500"}),
        )
        .unwrap();
        assert_eq!(attachment_entry_names(&f2), ["img2.png"]);
        assert_eq!(f2["nextCursor"], "ext:400");
        let f3 = paginate_attachments(
            att_page_fixture(),
            &json!({"kind": "image", "limit": 1, "before": "ext:400"}),
        )
        .unwrap();
        assert_eq!(attachment_entry_names(&f3), ["img1.png"]);
        assert_eq!(f3["hasMore"], false);

        // Allowlist: entrada só {messageId, ts, attachment}; anexo só com os
        // 8 campos permitidos presentes — nunca text/editHistory/dataBase64
        // nem id/width/height, nem texto da mensagem.
        let allowed = [
            "name", "kind", "mimeType", "url", "sizeBytes", "meta", "waveform", "durationMs",
        ];
        let page = paginate_attachments(att_page_fixture(), &json!({})).unwrap();
        for entry in page["entries"].as_array().unwrap() {
            let ekeys: Vec<&String> = entry.as_object().unwrap().keys().collect();
            assert_eq!(ekeys.len(), 3, "entrada: {ekeys:?}");
            assert!(entry.get("text").is_none() && entry.get("editHistory").is_none());
            let att = entry["attachment"].as_object().unwrap();
            for k in att.keys() {
                assert!(allowed.contains(&k.as_str()), "campo fora da allowlist: {k}");
                assert!(!matches!(k.as_str(), "text" | "editHistory" | "dataBase64"));
            }
        }
        let img1 = &page["entries"][6]["attachment"];
        let mut img1_keys: Vec<&str> = img1.as_object().unwrap().keys().map(String::as_str).collect();
        img1_keys.sort();
        assert_eq!(
            img1_keys,
            ["kind", "meta", "mimeType", "name", "sizeBytes", "url"]
        );

        // Erros: kind inválido→400, limit inválido→400, cursor→410.
        for params in [
            json!({"kind": "bogus"}),
            json!({"kind": ""}),
            json!({"kind": 123}),
            json!({"limit": 0}),
            json!({"limit": "abc"}),
            json!({"limit": 1.5}),
        ] {
            assert_eq!(
                paginate_attachments(att_page_fixture(), &params)
                    .unwrap_err()
                    .status,
                400,
                "{params}"
            );
        }
        let err = paginate_attachments(att_page_fixture(), &json!({"before": "ext:nope"})).unwrap_err();
        assert_eq!(err.status, 410);
        assert!(err.message.contains("cursor inválido"), "{}", err.message);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatch_attachments_presented_feature_and_hidden() {
        let dir = temp_session("attachments-dispatch");
        let mut store = Store::load(dir.clone());
        let seed = |store: &mut Store, id: &str, ts: i64, text: &str, atts: Option<Vec<Value>>| {
            store.apply_stored_message(
                "ext1",
                "Ana Martins",
                false,
                Some("ext1".into()),
                Some("ext1".into()),
                build_message(BuildMessageInput {
                    id: id.into(),
                    conversation_id: "com.strawberry.signal:ext1".into(),
                    side: "in".into(),
                    author_name: "Ana Martins".into(),
                    text: text.into(),
                    ts: Some(ts),
                    platform_name: "Signal".into(),
                    status: Some("received".into()),
                    edited: false,
                    edit_history: None,
                    deleted: false,
                    reply_to: None,
                    reactions: None,
                    attachments: atts,
                }),
            );
        };
        seed(
            &mut store,
            "ext1:1000",
            1000,
            "com imagem",
            Some(vec![json!({
                "name": "foto.png", "kind": "image", "mimeType": "image/png",
                "url": "/media/foto", "sizeBytes": 10, "width": 8, "id": "att-foto"
            })]),
        );
        seed(
            &mut store,
            "ext1:2000",
            2000,
            "vídeo e ficheiro",
            Some(vec![
                json!({
                    "name": "clip.mp4", "kind": "video", "mimeType": "video/mp4",
                    "url": "/media/clip", "sizeBytes": 20
                }),
                json!({
                    "name": "doc.pdf", "kind": "file",
                    "mimeType": "application/pdf", "url": "/media/doc", "sizeBytes": 30
                }),
            ]),
        );
        seed(&mut store, "ext1:3000", 3000, "sem anexos", None);
        let app = Arc::new(App::new(
            store,
            FakeBackend::new(true),
            dir.clone(),
            None,
            MEDIA_INLINE_MAX_DEFAULT_BYTES,
        ));

        // Feature anunciada, protocolo intocado.
        let caps = app.dispatch("capabilities", &json!({})).await.unwrap();
        assert_eq!(caps["protocol"], "bridge/1.7");
        assert!(caps["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == "attachments.page"));

        // limit=2 por entradas: a msg de 2 sai inteira, hasMore pelo
        // anexo mais antigo; URLs/visibilidade vêm do pipeline de mensagens.
        let page = app
            .dispatch(
                "attachments",
                &json!({"conversationId": "ext1", "limit": 2}),
            )
            .await
            .unwrap();
        assert_eq!(attachment_entry_names(&page), ["clip.mp4", "doc.pdf"]);
        assert_eq!(page["hasMore"], true);
        assert_eq!(page["nextCursor"], "ext1:2000");
        assert_eq!(page["entries"][0]["attachment"]["url"], "/media/clip");
        assert!(page["entries"][0]["attachment"].get("id").is_none());
        assert!(page["entries"][0]["attachment"].get("dataBase64").is_none());
        let rest = app
            .dispatch(
                "attachments",
                &json!({"conversationId": "ext1", "before": "ext1:2000"}),
            )
            .await
            .unwrap();
        assert_eq!(attachment_entry_names(&rest), ["foto.png"]);
        assert_eq!(rest["hasMore"], false);

        assert_eq!(
            app.dispatch(
                "attachments",
                &json!({"conversationId": "ext1", "kind": "bogus"})
            )
            .await
            .unwrap_err()
            .status,
            400
        );
        assert_eq!(
            app.dispatch(
                "attachments",
                &json!({"conversationId": "ext1", "before": "ext1:9999"})
            )
            .await
            .unwrap_err()
            .status,
            410
        );

        // Ocultar (hide) tira a mensagem também dos anexos, como em messages.
        app.dispatch(
            "hide",
            &json!({"conversationId": "ext1", "messageId": "ext1:2000"}),
        )
        .await
        .unwrap();
        let after_hide = app
            .dispatch(
                "attachments",
                &json!({"conversationId": "ext1", "limit": 200}),
            )
            .await
            .unwrap();
        assert_eq!(attachment_entry_names(&after_hide), ["foto.png"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn media_inline_cap_env_parsing() {
        assert_eq!(media_inline_max_bytes_from(None), 8 * 1024 * 1024);
        assert_eq!(media_inline_max_bytes_from(Some("1024")), 1024);
        assert_eq!(media_inline_max_bytes_from(Some(" 2048 ")), 2048);
        assert_eq!(media_inline_max_bytes_from(Some("0")), 8 * 1024 * 1024);
        assert_eq!(media_inline_max_bytes_from(Some("-5")), 8 * 1024 * 1024);
        assert_eq!(media_inline_max_bytes_from(Some("1.5")), 8 * 1024 * 1024);
    }

    #[test]
    fn served_media_file_name_shape() {
        let name = served_media_file_name("att/img 1", "image/png", None);
        assert!(name.starts_with("served-att_img_1-"), "{name}");
        assert!(name.ends_with(".png"), "{name}");
        // sha1("att/img 1")[..8] — computed independently here.
        let digest = Sha1::digest(b"att/img 1");
        let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        assert!(name.contains(&hex[..8]), "{name} vs {hex}");
        assert!(served_media_file_name("", "application/pdf", None).starts_with("served-media-"));
        assert!(served_media_file_name("x", "", Some("photo.JPEG")).ends_with(".jpeg"));
        assert!(served_media_file_name("x", "", None).ends_with(".bin"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatch_health_caps_unknown_search_setup() {
        let (app, dir) = make_app("smoke", true);
        assert_eq!(
            app.dispatch("health", &json!({})).await.unwrap(),
            json!({"ok": true})
        );
        let caps = app.dispatch("capabilities", &json!({})).await.unwrap();
        assert_eq!(caps["protocol"], "bridge/1.7");
        assert!(caps["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c == "sendText"));
        assert!(caps["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c == "messages.page"));
        assert_eq!(
            app.dispatch("nope", &json!({})).await.unwrap_err().status,
            404
        );
        assert_eq!(
            app.dispatch("search", &json!({})).await.unwrap_err().status,
            501
        );
        assert_eq!(
            app.dispatch("setupInstall", &json!({}))
                .await
                .unwrap_err()
                .status,
            501
        );
        assert_eq!(
            app.dispatch("setupCancel", &json!({}))
                .await
                .unwrap_err()
                .status,
            501
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatch_messages_pagination_legacy_and_410() {
        let (app, dir) = make_app("page", true);
        for i in 0..3 {
            seed_message(&app, "ext1", 1000 + i, "in", &format!("m{i}"));
        }
        let legacy = app
            .dispatch("messages", &json!({"conversationId": "ext1"}))
            .await
            .unwrap();
        assert_eq!(legacy.as_array().unwrap().len(), 3);
        let page = app
            .dispatch("messages", &json!({"conversationId": "ext1", "limit": 2}))
            .await
            .unwrap();
        assert_eq!(page["messages"].as_array().unwrap().len(), 2);
        let err = app
            .dispatch(
                "messages",
                &json!({"conversationId": "ext1", "before": "ext1:9999"}),
            )
            .await
            .unwrap_err();
        assert_eq!(err.status, 410);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatch_send_reply_missing_404_and_wrong_conv_400() {
        let (app, dir) = make_app("reply", true);
        seed_message(&app, "ext1", 1000, "in", "Olá Signal");
        seed_message(&app, "ext2", 2000, "in", "outra conversa");

        // Missing quote -> 404, nothing sent to the backend.
        let err = app
            .dispatch(
                "send",
                &json!({
                    "conversationId": "ext1", "text": "isto não devia enviar",
                    "replyTo": {"author": "Ninguém", "text": "mensagem inexistente xyz"}
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(err.status, 404);
        assert!(app.backend().calls_snapshot().is_empty());

        // Quote from another conversation -> 400.
        let err2 = app
            .dispatch(
                "send",
                &json!({
                    "conversationId": "ext1", "text": "wrong conv",
                    "replyTo": {"id": "ext2:2000", "author": "Ana Martins", "text": "outra conversa"}
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(err2.status, 400);

        // Valid reply -> 200-ish message with resolved replyTo.
        let sent = app
            .dispatch(
                "send",
                &json!({
                    "conversationId": "com.strawberry.signal:ext1", "text": "a responder",
                    "replyTo": {"id": "ext1:1000", "author": "Ana Martins", "text": "Olá Signal"}
                }),
            )
            .await
            .unwrap();
        assert_eq!(sent["status"], "sent");
        assert_eq!(sent["replyTo"]["id"], "ext1:1000");
        assert_eq!(sent["replyTo"]["author"], "Ana Martins");
        let calls = app.backend().calls_snapshot();
        assert!(
            calls
                .iter()
                .any(|c| c.contains("quote=Some") || c.contains("1000:ext1:Olá Signal")),
            "{calls:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatch_send_attachment_validation() {
        let (app, dir) = make_app("attsend", true);
        // Attachments without bytes + no text -> 400.
        let err = app
            .dispatch(
                "send",
                &json!({
                    "conversationId": "ext1", "text": "",
                    "attachments": [{"name": "foto.png", "kind": "image", "mimeType": "image/png"}]
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(err.status, 400);
        assert!(err.message.contains("sem dados"));

        // Oversized image (>10 MiB decoded) -> 400.
        let big = BASE64.encode(vec![7u8; MAX_IMAGE_BYTES + 1]);
        let err2 = app
            .dispatch(
                "send",
                &json!({
                    "conversationId": "ext1", "text": "",
                    "attachments": [{"name": "enorme.png", "mimeType": "image/png", "dataBase64": big}]
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(err2.status, 400);
        assert!(err2.message.contains("demasiado grande"));

        // Valid image-only send -> ok, response carries no bytes.
        let tiny = BASE64.encode(b"tiny-png-bytes");
        let sent = app
            .dispatch(
                "send",
                &json!({
                    "conversationId": "ext1", "text": "",
                    "attachments": [{"name": "pasted.png", "kind": "image", "mimeType": "image/png", "dataBase64": tiny}]
                }),
            )
            .await
            .unwrap();
        let att = &sent["attachments"][0];
        assert_eq!(att["kind"], "image");
        assert!(att["url"].as_str().unwrap().starts_with("/media/upload-"));
        assert!(att.get("dataBase64").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatch_edit_delete_own_only() {
        let (app, dir) = make_app("editdel", true);
        seed_message(&app, "ext1", 1000, "in", "dos outros");
        seed_message(&app, "ext1", 2000, "out", "minha");

        // Edit someone else's -> 400; unknown -> 404.
        assert_eq!(
            app.dispatch("edit", &json!({"messageId": "ext1:1000", "text": "x"}))
                .await
                .unwrap_err()
                .status,
            400
        );
        assert_eq!(
            app.dispatch("edit", &json!({"messageId": "ext1:9999", "text": "x"}))
                .await
                .unwrap_err()
                .status,
            404
        );
        // Empty text -> 400 (checked before the record lookup in Node too
        // after requireLoggedIn; here record is also invalid for ext1:1000,
        // and text check wins).
        assert_eq!(
            app.dispatch("edit", &json!({"messageId": "ext1:2000", "text": "  "}))
                .await
                .unwrap_err()
                .status,
            400
        );
        // Own edit works and marks edited.
        app.dispatch(
            "edit",
            &json!({"messageId": "ext1:2000", "text": "**editado** aqui"}),
        )
        .await
        .unwrap();
        let list = app
            .dispatch("messages", &json!({"conversationId": "ext1"}))
            .await
            .unwrap();
        let edited = list
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["id"] == "ext1:2000")
            .unwrap();
        assert_eq!(edited["text"], "**editado** aqui");
        assert_eq!(edited["edited"], true);
        // SIGNAL2: edição própria guarda snapshot anterior + nova no wire.
        let hist = edited["editHistory"].as_array().expect("editHistory no wire");
        assert_eq!(hist.len(), 2, "histórico: versão anterior + atual");
        assert_eq!(hist[0]["text"], "minha");
        assert_eq!(hist[0]["at"], 2000, "at da versão antiga = ts original");
        assert_eq!(hist[1]["text"], "**editado** aqui");
        assert!(
            hist[1]["at"].as_i64().is_some_and(|at| at > 2000),
            "at da nova versão = hora da edição: {hist:?}"
        );
        let calls = app.backend().calls_snapshot();
        assert!(
            calls.iter().any(|c| c.contains("edit ext=ext1")),
            "{calls:?}"
        );
        assert!(
            calls.iter().any(|c| c.contains("text=editado aqui")),
            "plain text to backend: {calls:?}"
        );

        // Delete someone else's -> 400; own -> tombstone.
        assert_eq!(
            app.dispatch("delete", &json!({"messageId": "ext1:1000"}))
                .await
                .unwrap_err()
                .status,
            400
        );
        app.dispatch("delete", &json!({"messageId": "ext1:2000"}))
            .await
            .unwrap();
        let list2 = app
            .dispatch("messages", &json!({"conversationId": "ext1"}))
            .await
            .unwrap();
        let deleted = list2
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["id"] == "ext1:2000")
            .unwrap();
        assert_eq!(deleted["text"], "[mensagem apagada]");
        assert_eq!(deleted["deleted"], true);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatch_react_unknown_and_by_id() {
        let (app, dir) = make_app("react", true);
        seed_message(&app, "ext1", 1000, "in", "Olá Signal");
        assert_eq!(
            app.dispatch(
                "react",
                &json!({"messageId": "ext1:9999", "reaction": "👍"})
            )
            .await
            .unwrap_err()
            .status,
            404
        );
        app.dispatch(
            "react",
            &json!({"messageId": "ext1:1000", "reaction": "👍"}),
        )
        .await
        .unwrap();
        let list = app
            .dispatch("messages", &json!({"conversationId": "ext1"}))
            .await
            .unwrap();
        assert_eq!(list.as_array().unwrap()[0]["reactions"], json!(["👍"]));
        // Fallback by text+author also resolves.
        app.dispatch(
            "react",
            &json!({"text": "Olá Signal", "author": "Ana Martins", "reaction": "❤️"}),
        )
        .await
        .unwrap();
        let calls = app.backend().calls_snapshot();
        assert!(
            calls.iter().filter(|c| c.starts_with("react")).count() >= 2,
            "{calls:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatch_hide_cap_and_local_only() {
        let (app, dir) = make_app("hide", true);
        seed_message(&app, "ext1", 1000, "in", "para ocultar");
        // Hide does not need the backend at all.
        let r = app
            .dispatch(
                "hide",
                &json!({"conversationId": "ext1", "messageId": "ext1:1000"}),
            )
            .await
            .unwrap();
        assert_eq!(r, json!({"ok": true}));
        let list = app
            .dispatch("messages", &json!({"conversationId": "ext1"}))
            .await
            .unwrap();
        assert!(list.as_array().unwrap().is_empty());
        // Missing messageId -> 400.
        assert_eq!(
            app.dispatch("hide", &json!({"conversationId": "ext1"}))
                .await
                .unwrap_err()
                .status,
            400
        );
        // Cap at 500 hidden ids per conversation.
        let extra = (0..510)
            .map(|i| format!("ext2:extra-{i}"))
            .collect::<Vec<_>>();
        for id in &extra {
            app.dispatch("hide", &json!({"conversationId": "ext2", "messageId": id}))
                .await
                .unwrap();
        }
        let store = app.store.lock().await;
        assert_eq!(
            store.hidden_by_conv.get("ext2").unwrap().len(),
            MAX_HIDDEN_IDS_PER_CONV
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatch_get_media_inline_413_and_file() {
        let dir = temp_session("media");
        let store = Store::load(dir.clone());
        let backend = FakeBackend::new(true);
        backend.media.lock().unwrap().insert(
            "att-big".to_string(),
            MediaBytes {
                buffer: vec![1, 2, 3, 4, 5],
                content_type: "image/png".to_string(),
                filename: Some("foto.png".to_string()),
            },
        );
        backend.media.lock().unwrap().insert(
            "att-small".to_string(),
            MediaBytes {
                buffer: b"abc".to_vec(),
                content_type: "image/png".to_string(),
                filename: None,
            },
        );
        // Inline cap of 4 bytes: att-big (5) -> 413, att-small (3) -> ok.
        let app = Arc::new(App::new(store, backend, dir.clone(), None, 4));
        seed_message(&app, "ext1", 1000, "in", "com anexo");

        let ok = app
            .dispatch("getMedia", &json!({"id": "att-small"}))
            .await
            .unwrap();
        assert_eq!(ok["dataBase64"], BASE64.encode(b"abc"));
        let err = app
            .dispatch("getMedia", &json!({"id": "att-big"}))
            .await
            .unwrap_err();
        assert_eq!(err.status, 413);
        let missing = app
            .dispatch("getMedia", &json!({"id": "nope"}))
            .await
            .unwrap_err();
        assert_eq!(missing.status, 404);

        // getMediaFile writes under <session>/media and returns a relative path.
        let file = app
            .dispatch("getMediaFile", &json!({"id": "att-big"}))
            .await
            .unwrap();
        let rel = file["path"].as_str().unwrap();
        assert!(rel.starts_with("media/served-att-big-"), "{rel}");
        assert!(rel.ends_with(".png"), "{rel}");
        assert_eq!(file["sizeBytes"], 5);
        let on_disk = std::fs::read(dir.join(rel)).expect("served file exists");
        assert_eq!(on_disk, vec![1, 2, 3, 4, 5]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatch_unlinked_honest_defaults_but_serves_store() {
        let dir = temp_session("unlinked");
        let mut store = Store::load(dir.clone());
        store.apply_stored_message(
            "ext1",
            "Ana Martins",
            false,
            Some("ext1".into()),
            Some("ext1".into()),
            build_message(BuildMessageInput {
                id: "ext1:1000".into(),
                conversation_id: "com.strawberry.signal:ext1".into(),
                side: "in".into(),
                author_name: "Ana Martins".into(),
                text: "histórico importado".into(),
                ts: Some(1000),
                platform_name: "Signal".into(),
                status: Some("received".into()),
                edited: false,
                edit_history: None,
                deleted: false,
                reply_to: None,
                reactions: None,
                attachments: None,
            }),
        );
        let app = Arc::new(App::new(
            store,
            UnlinkedBackend::new(),
            dir.clone(),
            None,
            MEDIA_INLINE_MAX_DEFAULT_BYTES,
        ));
        // Imported history is served even while unlinked.
        let convs = app.dispatch("conversations", &json!({})).await.unwrap();
        assert!(convs
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["externalId"] == "ext1"));
        let msgs = app
            .dispatch("messages", &json!({"conversationId": "ext1"}))
            .await
            .unwrap();
        assert_eq!(msgs.as_array().unwrap()[0]["text"], "histórico importado");

        let status = app.dispatch("authStatus", &json!({})).await.unwrap();
        assert_eq!(status["state"], "logged_out");
        assert!(status["detail"]
            .as_str()
            .unwrap()
            .contains("no Signal client yet"));
        assert_eq!(
            app.dispatch("authQr", &json!({})).await.unwrap_err().status,
            501
        );
        assert_eq!(
            app.dispatch("authCookie", &json!({"value": "x"}))
                .await
                .unwrap_err()
                .status,
            400
        );
        assert_eq!(
            app.dispatch("send", &json!({"conversationId": "ext1", "text": "hi"}))
                .await
                .unwrap_err()
                .status,
            409
        );
        assert_eq!(
            app.dispatch("edit", &json!({"messageId": "ext1:1000", "text": "x"}))
                .await
                .unwrap_err()
                .status,
            409
        );
        assert_eq!(
            app.dispatch(
                "react",
                &json!({"messageId": "ext1:1000", "reaction": "👍"})
            )
            .await
            .unwrap_err()
            .status,
            409
        );
        // Typing/read are fire-and-forget ok while unlinked.
        assert_eq!(
            app.dispatch("typing", &json!({"conversationId": "ext1", "typing": true}))
                .await
                .unwrap(),
            json!({"ok": true})
        );
        assert_eq!(
            app.dispatch(
                "read",
                &json!({"conversationId": "ext1", "messageIds": ["ext1:1000"]})
            )
            .await
            .unwrap(),
            json!({"ok": true})
        );
        // Hide is local-only and works unlinked.
        app.dispatch(
            "hide",
            &json!({"conversationId": "ext1", "messageId": "ext1:1000"}),
        )
        .await
        .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auth_token_checks() {
        let dir = temp_session("token");
        let store = Store::load(dir.clone());
        let app = App::new(
            store,
            FakeBackend::new(true),
            dir.clone(),
            Some("s3cret".to_string()),
            MEDIA_INLINE_MAX_DEFAULT_BYTES,
        );
        let mut headers = HeaderMap::new();
        assert!(!app.authorized(&headers));
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer s3cret"),
        );
        assert!(app.authorized(&headers));
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer wrong"),
        );
        assert!(!app.authorized(&headers));
        headers.insert("x-bridge-token", HeaderValue::from_static("s3cret"));
        assert!(app.authorized(&headers));
        // ?token= only counts for /events.
        let bare = HeaderMap::new();
        assert!(app.authorized_events(&bare, Some("s3cret")));
        assert!(!app.authorized(&bare));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
