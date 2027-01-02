//! Real presage-backed `SignalBackend` (Wave 3, cargo feature `presage`).
//!
//! Pins (spike §1, do not improvise): presage + presage-store-sqlite at git
//! rev `ce0802f902dfab4ab44111edef0e6a1b25cd0331`, store with
//! `default-features = false` plus consumer-side `sqlx` sqlite unification
//! (plain sqlite, no SQLCipher/OpenSSL). Building this feature needs
//! `protoc` on PATH (prost-build in libsignal); the default build does not
//! compile this module at all.
//!
//! ## Why an actor thread (the central design constraint)
//!
//! Presage's async surface is `!Send`: its receive stream and most Manager
//! futures capture `rand::rng()` (`ThreadRng`, `Rc`-based) and libsignal
//! protocol-store `dyn` futures across `.await` points — verified by the
//! compiler (`Rc<UnsafeCell<ReseedingRng<...>>>` cannot be sent). That is
//! why presage-cli runs everything inside a tokio `LocalSet`. Our
//! `SignalBackend` trait (and axum handlers) require `+ Send` futures, so
//! presage calls cannot be made directly from trait methods. Instead:
//!
//! - a dedicated OS thread runs a `current_thread` runtime + `LocalSet`;
//! - all presage `Manager` calls (send/edit/delete/react/typing/receipts/
//!   get_attachment, QR linking, receive stream, contact/group store
//!   reads, profile/avatar fetches) execute there, on cloned Managers
//!   (presage's own clone-for-receive pattern, single-threaded cooperative
//!   interleaving only at `.await` points);
//! - the main-thread side (`Inner`) holds mirror state (auth, ids, QR),
//!   the attachment-pointer registry, and talks to the actor over tokio
//!   unbounded channels with oneshot replies. Trait futures therefore only
//!   ever await channel replies and stay `Send`.
//!
//! ## Documented choices
//!
//! - Presage sqlite file: `<session_dir>/presage-store.sqlite3` (parent dir
//!   created first). `bridge-store.json` in the same dir is only touched
//!   through the normal store layer and survives logout.
//! - Group external ids are lowercase hex of the 32-byte groups-v2 master
//!   key (presage-cli's representation). Signal-cli-era group ids imported
//!   in `bridge-store.json` are not hex master keys: sends there fail
//!   honestly; that is the accepted forced re-link consequence.
//! - DM canonical ids: phone number when the presage contact store knows
//!   one (synthesized `sourceNumber` + ingested contacts/aliases),
//!   otherwise bare ACI uuid (PNI senders keep the `PNI:` prefix in
//!   `source` when no number is known).
//! - Received attachment pointers are registered in
//!   `<session_dir>/presage-attachments.json` (id -> pointer fields, bytes
//!   base64) because `Manager::get_attachment` needs the full
//!   `AttachmentPointer`, which a media id cannot carry and presage does
//!   not persist for us. The file contains per-attachment keys (same trust
//!   boundary as the plain-sqlite presage store; no at-rest encryption)
//!   and survives logout together with the kept bridge history.
//! - Before sending, the main side briefly waits for the first
//!   `QueueEmpty` (presage's documented recommendation: pending session/
//!   prekey updates land first); on timeout (10 s) it proceeds and logs.
//!   Deviation flagged for device QA, not a silent claim.
//! - Typing (DM and group) and READ receipts use the generic
//!   `send_message`/`send_message_to_group` ContentBody path — there is
//!   no dedicated Manager helper (spike §3 PARTIAL), and presage hardcodes
//!   `online_only = false`. Wire acceptance is UNVERIFIED without a device.
//! - Group edits pre-populate the inner DataMessage's `group_v2` because
//!   presage's `send_message_to_group` only injects it for the
//!   `DataMessage` variant, not for `EditMessage`. UNVERIFIED on device.
//! - Avatars: best-effort background fetch in the actor after
//!   contact/group ingestion (`retrieve_profile_avatar_by_uuid` /
//!   `retrieve_group_avatar`), cached by the main side under the
//!   Node-compatible `avatar-<djb2 base36>` media id. Failures leave the
//!   initials/tone fallback. UNVERIFIED without a device.
//! - Mention body ranges have no equivalent in the existing normalize
//!   layer (unknown styles are dropped there) and are dropped in
//!   synthesis; the text itself is preserved.
//!
//! Honesty rule: anything presage cannot do (unknown recipient/group,
//! unresolved quote/reaction author, missing attachment pointer, link not
//! yet scanned) returns/logs an explicit error instead of faking success.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use futures::StreamExt;
use serde_json::{Map, Value};
use sha1::{Digest, Sha1};
use tokio::sync::{mpsc, oneshot, Mutex as TokioMutex};
use url::Url;

use presage::libsignal_service::configuration::SignalServers;
use presage::libsignal_service::content::{Content, ContentBody};
use presage::libsignal_service::prelude::{ProfileKey, Uuid};
use presage::libsignal_service::proto::attachment_pointer::AttachmentIdentifier;
use presage::libsignal_service::proto::body_range::{AssociatedValue, Style as BodyRangeStyle};
use presage::libsignal_service::proto::data_message::{Delete, Quote, Reaction};
use presage::libsignal_service::proto::receipt_message::Type as ReceiptType;
use presage::libsignal_service::proto::sync_message::{self, Content as SyncContent};
use presage::libsignal_service::proto::typing_message::Action as TypingAction;
use presage::libsignal_service::proto::{
    AttachmentPointer, BodyRange, DataMessage, EditMessage, GroupContextV2, ReceiptMessage,
    SyncMessage, TypingMessage,
};
use presage::libsignal_service::protocol::{Aci, ServiceId};
use presage::libsignal_service::sender::AttachmentSpec;
use presage::libsignal_service::utils::TryIntoE164;
use presage::manager::{Linking, Registered, RegistrationData};
use presage::model::contacts::Contact;
use presage::model::groups::Group;
use presage::model::identity::OnNewIdentity;
use presage::model::messages::Received;
use presage::store::ContentsStore as _;
use presage::store::Store as _;
use presage::Manager;
use presage_store_sqlite::{SqliteStore, SqliteStoreError};

use crate::backend::{
    require_logged_in, BridgeError, BridgeResult, DeleteRequest, EditRequest, MediaBytes,
    QuoteRequest, ReactRequest, ReadGroup, SendRequest, SignalBackend, TypingRequest,
};
use crate::normalize::{
    display_name_of, normalize_envelope, now_ms, receipt_of, sync_receipts_of, typing_of, Receipt,
    TypingTracker, PROVIDER_ID,
};
use crate::server::{cache_media, BridgeSink};
use crate::store::{PresentOpts, Store as BridgeStore};

type RegisteredManager = Manager<SqliteStore, Registered>;
type PresageError = presage::Error<SqliteStoreError>;

const LOGGED_OUT_DETAIL: &str = "conta Signal nao ligada nesta build Rust (presage) - faz login com QR (re-link necessario com o novo cliente Rust); o historico importado (bridge-store.json) continua a ser servido localmente";
const LOGGED_IN_DETAIL: &str = "conta Signal ligada (presage Rust)";
const WAITING_QR_DETAIL: &str = "le o QR no Signal (Definicoes > Dispositivos ligados) e aprova";
const VERIFYING_DETAIL: &str = "a gerar o QR do Signal";
const OPENING_DETAIL: &str = "a abrir a store presage local";
const LOGOUT_DETAIL: &str = "sessao terminada nesta bridge (a conta Signal mantem-se ligada no servidor; para desligar de vez, remove o dispositivo no telemovel)";

fn presage_failed(context: &str, err: &PresageError) -> BridgeError {
    BridgeError::new(format!("{context}: {err}"), 502)
}

// ---------------------------------------------------------------------------
// Pure helpers (unit-tested without network)
// ---------------------------------------------------------------------------

pub fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

pub fn hex_decode(s: &str) -> Option<Vec<u8>> {
    let s = s.trim();
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let hi = char::from(bytes[i]).to_digit(16)?;
        let lo = char::from(bytes[i + 1]).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
        i += 2;
    }
    Some(out)
}

fn group_master_key(external_id: &str) -> BridgeResult<[u8; 32]> {
    let bytes = hex_decode(external_id)
        .filter(|b| b.len() == 32)
        .ok_or_else(|| {
            BridgeError::new(
                "grupo desconhecido nesta build presage (o id nao e uma chave-mestra de grupo v2 em hex; historico de outro cliente nao e enderecavel)",
                400,
            )
        })?;
    let mut key = [0u8; 32];
    key.copy_from_slice(&bytes);
    Ok(key)
}

/// Node `avatarMediaId`: djb2-xor over UTF-16 code units, base36 rendering.
pub fn avatar_media_id(external_id: &str) -> String {
    let mut h: u32 = 5381;
    for unit in external_id.encode_utf16() {
        h = h.wrapping_mul(33) ^ u32::from(unit);
    }
    format!("avatar-{}", to_base36(h))
}

fn to_base36(mut n: u32) -> String {
    if n == 0 {
        return "0".to_string();
    }
    const DIGITS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut rev = Vec::new();
    while n > 0 {
        rev.push(DIGITS[(n % 36) as usize] as char);
        n /= 36;
    }
    rev.iter().rev().collect()
}

fn sniff_image_mime(buf: &[u8]) -> Option<&'static str> {
    if buf.len() >= 8 && buf[0] == 0x89 && buf[1] == 0x50 && buf[2] == 0x4e && buf[3] == 0x47 {
        Some("image/png")
    } else if buf.len() >= 3 && buf[0] == 0xff && buf[1] == 0xd8 && buf[2] == 0xff {
        Some("image/jpeg")
    } else if buf.len() >= 4 && &buf[..4] == b"GIF8" {
        Some("image/gif")
    } else if buf.len() >= 12 && &buf[..4] == b"RIFF" && &buf[8..12] == b"WEBP" {
        Some("image/webp")
    } else {
        None
    }
}

#[derive(Debug)]
struct ParsedAttachment {
    mime: String,
    filename: Option<String>,
    bytes: Vec<u8>,
}

/// Parses the dispatch-built data URI
/// `data:{mime};filename={name};base64,{payload}`.
fn parse_attachment_data_uri(uri: &str) -> BridgeResult<ParsedAttachment> {
    let bad = || BridgeError::new("anexo invalido (data URI)", 400);
    let comma = uri.find(',').ok_or_else(bad)?;
    let header = uri[..comma].strip_prefix("data:").ok_or_else(bad)?;
    let mut parts = header.split(';');
    let mime = parts
        .next()
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .unwrap_or("application/octet-stream")
        .to_string();
    let mut filename = None;
    for param in parts {
        if let Some(name) = param.strip_prefix("filename=") {
            filename = Some(name.to_string());
        }
    }
    let payload = uri[comma + 1..].trim();
    let bytes = BASE64
        .decode(payload)
        .map_err(|_| BridgeError::new("anexo invalido (base64)", 400))?;
    Ok(ParsedAttachment {
        mime,
        filename,
        bytes,
    })
}

fn is_voice_note_mime(mime: &str) -> bool {
    let base = mime.split(';').next().unwrap_or("").trim().to_lowercase();
    matches!(
        base.as_str(),
        "audio/opus"
            | "audio/ogg"
            | "audio/m4a"
            | "audio/mp4"
            | "audio/mpeg"
            | "audio/mp3"
            | "audio/wav"
            | "audio/x-wav"
    )
}

/// `"start:length:STYLE"` strings (UTF-16 units) -> presage BodyRanges.
fn styles_to_body_ranges(styles: &[String]) -> Vec<BodyRange> {
    let mut out = Vec::new();
    for raw in styles {
        let mut parts = raw.splitn(3, ':');
        let (start_s, len_s, style_s) = (parts.next(), parts.next(), parts.next());
        let (Some(start_s), Some(len_s), Some(style_s)) = (start_s, len_s, style_s) else {
            continue;
        };
        let (Ok(start), Ok(length)) = (start_s.trim().parse::<f64>(), len_s.trim().parse::<f64>())
        else {
            continue;
        };
        if !start.is_finite() || !length.is_finite() || start < 0.0 || length <= 0.0 {
            continue;
        }
        let style = match style_s.trim().to_uppercase().as_str() {
            "BOLD" => BodyRangeStyle::Bold,
            "ITALIC" => BodyRangeStyle::Italic,
            "SPOILER" => BodyRangeStyle::Spoiler,
            "STRIKETHROUGH" => BodyRangeStyle::Strikethrough,
            "MONOSPACE" => BodyRangeStyle::Monospace,
            _ => continue,
        };
        out.push(BodyRange {
            start: Some(start as u32),
            length: Some(length as u32),
            associated_value: Some(AssociatedValue::Style(style.into())),
        });
    }
    out
}

/// Inbound BodyRange -> signal-cli-shaped `{style,start,length}` object.
/// Mention ranges have no style equivalent in the existing normalize layer
/// (it drops unknown styles) and are skipped here.
fn body_range_to_json(range: &BodyRange) -> Option<Value> {
    let (start, length) = (range.start?, range.length?);
    let style = match range.associated_value {
        Some(AssociatedValue::Style(value)) => match value {
            x if x == BodyRangeStyle::Bold as i32 => "BOLD",
            x if x == BodyRangeStyle::Italic as i32 => "ITALIC",
            x if x == BodyRangeStyle::Spoiler as i32 => "SPOILER",
            x if x == BodyRangeStyle::Strikethrough as i32 => "STRIKETHROUGH",
            x if x == BodyRangeStyle::Monospace as i32 => "MONOSPACE",
            _ => return None,
        },
        _ => return None,
    };
    let mut obj = Map::new();
    obj.insert("style".to_string(), Value::String(style.to_string()));
    obj.insert("start".to_string(), Value::from(start));
    obj.insert("length".to_string(), Value::from(length));
    Some(Value::Object(obj))
}

fn body_ranges_json(ranges: &[BodyRange]) -> Vec<Value> {
    ranges.iter().filter_map(body_range_to_json).collect()
}

fn sanitize_media_id_part(s: &str) -> String {
    let out: String = s
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.is_empty() {
        "att".to_string()
    } else {
        out
    }
}

/// Stable media id for a received attachment pointer (same pointer always
/// synthesizes the same id, so re-delivery stays idempotent in the store).
fn pointer_media_id(pointer: &AttachmentPointer) -> String {
    if let Some(uuid) = &pointer.client_uuid {
        if !uuid.is_empty() {
            return format!("presage-{}", hex_encode(uuid));
        }
    }
    let mut base = match &pointer.attachment_identifier {
        Some(AttachmentIdentifier::CdnId(id)) => format!("presage-cdn-{id}"),
        Some(AttachmentIdentifier::CdnKey(key)) => {
            format!("presage-{}", sanitize_media_id_part(key))
        }
        None => "presage-att".to_string(),
    };
    if pointer.digest.is_some() || pointer.key.is_some() {
        let mut hasher = Sha1::new();
        if let Some(digest) = &pointer.digest {
            hasher.update(digest);
        }
        if let Some(key) = &pointer.key {
            hasher.update(key);
        }
        let hex: String = hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        base.push('-');
        base.push_str(&hex[..12.min(hex.len())]);
    }
    base
}

fn opt_b64(value: &Option<Vec<u8>>) -> Option<String> {
    value.as_ref().map(|b| BASE64.encode(b))
}

fn pointer_to_json(p: &AttachmentPointer) -> Value {
    let mut obj = Map::new();
    match &p.attachment_identifier {
        Some(AttachmentIdentifier::CdnId(id)) => {
            obj.insert("cdnId".to_string(), Value::from(*id));
        }
        Some(AttachmentIdentifier::CdnKey(key)) => {
            obj.insert("cdnKey".to_string(), Value::String(key.clone()));
        }
        None => {}
    }
    let put_str = |obj: &mut Map<String, Value>, k: &str, v: Option<String>| {
        if let Some(v) = v {
            obj.insert(k.to_string(), Value::String(v));
        }
    };
    let put_bytes = |obj: &mut Map<String, Value>, k: &str, v: &Option<Vec<u8>>| {
        if let Some(v) = opt_b64(v) {
            obj.insert(k.to_string(), Value::String(v));
        }
    };
    let put_u32 = |obj: &mut Map<String, Value>, k: &str, v: Option<u32>| {
        if let Some(v) = v {
            obj.insert(k.to_string(), Value::from(v));
        }
    };
    let put_u64 = |obj: &mut Map<String, Value>, k: &str, v: Option<u64>| {
        if let Some(v) = v {
            obj.insert(k.to_string(), Value::from(v));
        }
    };
    put_bytes(&mut obj, "clientUuid", &p.client_uuid);
    put_str(&mut obj, "contentType", p.content_type.clone());
    put_bytes(&mut obj, "key", &p.key);
    put_u32(&mut obj, "size", p.size);
    put_bytes(&mut obj, "thumbnail", &p.thumbnail);
    put_bytes(&mut obj, "digest", &p.digest);
    put_bytes(&mut obj, "incrementalMac", &p.incremental_mac);
    put_u32(&mut obj, "chunkSize", p.chunk_size);
    put_str(&mut obj, "fileName", p.file_name.clone());
    put_u32(&mut obj, "flags", p.flags);
    put_u32(&mut obj, "width", p.width);
    put_u32(&mut obj, "height", p.height);
    put_str(&mut obj, "caption", p.caption.clone());
    put_str(&mut obj, "blurHash", p.blur_hash.clone());
    put_u64(&mut obj, "uploadTimestamp", p.upload_timestamp);
    put_u32(&mut obj, "cdnNumber", p.cdn_number);
    Value::Object(obj)
}

fn pointer_from_json(v: &Value) -> Option<AttachmentPointer> {
    let obj = v.as_object()?;
    let get_b64 = |k: &str| -> Option<Vec<u8>> {
        obj.get(k)
            .and_then(Value::as_str)
            .and_then(|s| BASE64.decode(s).ok())
    };
    let get_str = |k: &str| obj.get(k).and_then(Value::as_str).map(str::to_string);
    let get_u32 = |k: &str| obj.get(k).and_then(Value::as_u64).map(|n| n as u32);
    let get_u64 = |k: &str| obj.get(k).and_then(Value::as_u64);
    let identifier = if let Some(id) = get_u64("cdnId") {
        Some(AttachmentIdentifier::CdnId(id))
    } else {
        get_str("cdnKey").map(AttachmentIdentifier::CdnKey)
    };
    Some(AttachmentPointer {
        client_uuid: get_b64("clientUuid"),
        content_type: get_str("contentType"),
        key: get_b64("key"),
        size: get_u32("size"),
        thumbnail: get_b64("thumbnail"),
        digest: get_b64("digest"),
        incremental_mac: get_b64("incrementalMac"),
        chunk_size: get_u32("chunkSize"),
        file_name: get_str("fileName"),
        flags: get_u32("flags"),
        width: get_u32("width"),
        height: get_u32("height"),
        caption: get_str("caption"),
        blur_hash: get_str("blurHash"),
        upload_timestamp: get_u64("uploadTimestamp"),
        cdn_number: get_u32("cdnNumber"),
        attachment_identifier: identifier,
    })
}

fn load_attachments_file(path: &std::path::Path) -> HashMap<String, AttachmentPointer> {
    let mut out = HashMap::new();
    let Ok(raw) = std::fs::read_to_string(path) else {
        return out;
    };
    let Ok(value) = serde_json::from_str::<Value>(&raw) else {
        eprintln!("[signal-presage] nao consegui ler presage-attachments.json; a ignorar");
        return out;
    };
    if let Some(obj) = value.as_object() {
        for (id, entry) in obj {
            match pointer_from_json(entry) {
                Some(pointer) => {
                    out.insert(id.clone(), pointer);
                }
                None => {
                    eprintln!("[signal-presage] entrada presage-attachments invalida: {id}");
                }
            }
        }
    }
    out
}

fn phone_e164(
    phone: &presage::libsignal_service::prelude::phonenumber::PhoneNumber,
) -> Option<String> {
    let e164 = phone.try_into_e164().ok()?;
    let s = e164.to_string();
    if s.len() > 1 && s.starts_with('+') {
        Some(s)
    } else {
        None
    }
}

fn delete_presage_files(presage_path: &std::path::Path) -> bool {
    let base = presage_path.to_string_lossy().to_string();
    let mut ok = true;
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let path = PathBuf::from(format!("{base}{suffix}"));
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                eprintln!(
                    "[signal-presage] nao consegui apagar {}: {err}",
                    path.display()
                );
                ok = false;
            }
        }
    }
    ok
}

// ---------------------------------------------------------------------------
// Envelope synthesis (presage Content -> signal-cli-shaped Value)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
struct ContactHint {
    phone: Option<String>,
    name: Option<String>,
}

fn insert_opt_string(obj: &mut Map<String, Value>, key: &str, value: Option<String>) {
    if let Some(v) = value {
        if !v.is_empty() {
            obj.insert(key.to_string(), Value::String(v));
        }
    }
}

fn add_service_id_fields(
    obj: &mut Map<String, Value>,
    sid: &ServiceId,
    hint: Option<&ContactHint>,
    number_key: &str,
    uuid_key: &str,
    plain_key: &str,
    name_key: Option<&str>,
) {
    let ss = sid.service_id_string();
    if let Some(hint) = hint {
        insert_opt_string(obj, number_key, hint.phone.clone());
        if let Some(name_key) = name_key {
            insert_opt_string(obj, name_key, hint.name.clone());
        }
    }
    match sid {
        ServiceId::Aci(_) => {
            obj.insert(
                uuid_key.to_string(),
                Value::String(sid.raw_uuid().to_string()),
            );
        }
        ServiceId::Pni(_) => {
            // Keep the PNI: prefix reachable: normalize picks
            // number ?? uuid ?? plain, so do not emit a bare uuid_key here.
        }
    }
    obj.insert(plain_key.to_string(), Value::String(ss));
}

fn author_service_id_string(binary: Option<&[u8]>, text: Option<&str>) -> Option<String> {
    if let Some(bytes) = binary {
        if let Some(sid) = ServiceId::parse_from_service_id_binary(bytes) {
            return Some(sid.service_id_string());
        }
    }
    if let Some(text) = text {
        if let Some(sid) = ServiceId::parse_from_service_id_string(text) {
            return Some(sid.service_id_string());
        }
        if !text.is_empty() {
            return Some(text.to_string());
        }
    }
    None
}

fn attachment_json(
    pointer: &AttachmentPointer,
    out: &mut Vec<(String, AttachmentPointer)>,
) -> Value {
    let id = pointer_media_id(pointer);
    out.push((id.clone(), pointer.clone()));
    let mut obj = Map::new();
    obj.insert("id".to_string(), Value::String(id));
    insert_opt_string(&mut obj, "fileName", pointer.file_name.clone());
    insert_opt_string(&mut obj, "contentType", pointer.content_type.clone());
    if let Some(size) = pointer.size {
        obj.insert("size".to_string(), Value::from(size));
    }
    if let Some(w) = pointer.width {
        obj.insert("width".to_string(), Value::from(w));
    }
    if let Some(h) = pointer.height {
        obj.insert("height".to_string(), Value::from(h));
    }
    insert_opt_string(&mut obj, "caption", pointer.caption.clone());
    if pointer.flags.unwrap_or(0) & 1 != 0 {
        obj.insert("voiceNote".to_string(), Value::Bool(true));
    }
    Value::Object(obj)
}

fn quote_json(quote: &Quote) -> Value {
    let mut obj = Map::new();
    if let Some(id) = quote.id {
        obj.insert("id".to_string(), Value::from(id));
    }
    let author = author_service_id_string(
        quote.author_aci_binary.as_deref(),
        quote.author_aci.as_deref(),
    )
    .or_else(|| quote.parse_author_aci().map(|aci| aci.service_id_string()));
    if let Some(author) = author {
        obj.insert("author".to_string(), Value::String(author.clone()));
        obj.insert("authorUuid".to_string(), Value::String(author));
    }
    insert_opt_string(&mut obj, "text", quote.text.clone());
    Value::Object(obj)
}

fn reaction_json(reaction: &Reaction) -> Value {
    let mut obj = Map::new();
    let emoji = if reaction.remove.unwrap_or(false) {
        String::new()
    } else {
        reaction.emoji.clone().unwrap_or_default()
    };
    obj.insert("emoji".to_string(), Value::String(emoji));
    let author = author_service_id_string(
        reaction.target_author_aci_binary.as_deref(),
        reaction.target_author_aci.as_deref(),
    )
    .or_else(|| {
        reaction
            .parse_target_author_aci()
            .map(|aci| aci.service_id_string())
    });
    if let Some(author) = author {
        obj.insert("targetAuthor".to_string(), Value::String(author.clone()));
        obj.insert("targetAuthorAci".to_string(), Value::String(author));
    }
    if let Some(ts) = reaction.target_sent_timestamp {
        obj.insert("targetTimestamp".to_string(), Value::from(ts));
    }
    Value::Object(obj)
}

fn data_message_json(
    dm: &DataMessage,
    fallback_ts_u64: u64,
    out: &mut Vec<(String, AttachmentPointer)>,
) -> Value {
    let mut obj = Map::new();
    let ts = dm.timestamp.unwrap_or(fallback_ts_u64);
    obj.insert("timestamp".to_string(), Value::from(ts));
    if let Some(body) = &dm.body {
        obj.insert("message".to_string(), Value::String(body.clone()));
    }
    if !dm.attachments.is_empty() {
        let atts: Vec<Value> = dm
            .attachments
            .iter()
            .map(|p| attachment_json(p, out))
            .collect();
        obj.insert("attachments".to_string(), Value::Array(atts));
    }
    if let Some(master_key) = dm.group_v2.as_ref().and_then(|g| g.master_key.as_ref()) {
        let mut group_info = Map::new();
        group_info.insert("groupId".to_string(), Value::String(hex_encode(master_key)));
        obj.insert("groupInfo".to_string(), Value::Object(group_info));
    }
    if let Some(quote) = &dm.quote {
        obj.insert("quote".to_string(), quote_json(quote));
    }
    if let Some(reaction) = &dm.reaction {
        obj.insert("reaction".to_string(), reaction_json(reaction));
    }
    if let Some(delete) = &dm.delete {
        let mut del = Map::new();
        if let Some(ts) = delete.target_sent_timestamp {
            del.insert("targetTimestamp".to_string(), Value::from(ts));
        }
        obj.insert("delete".to_string(), Value::Object(del));
    }
    let ranges = body_ranges_json(&dm.body_ranges);
    if !ranges.is_empty() {
        obj.insert("bodyRanges".to_string(), Value::Array(ranges));
    }
    Value::Object(obj)
}

fn edit_message_json(
    em: &EditMessage,
    fallback_ts: u64,
    out: &mut Vec<(String, AttachmentPointer)>,
) -> Value {
    let mut obj = Map::new();
    if let Some(ts) = em.target_sent_timestamp {
        obj.insert("targetSentTimestamp".to_string(), Value::from(ts));
    }
    if let Some(dm) = &em.data_message {
        obj.insert(
            "dataMessage".to_string(),
            data_message_json(dm, fallback_ts, out),
        );
    }
    Value::Object(obj)
}

/// Synthesizes a signal-cli-shaped envelope from a presage `Content`.
/// Returns the envelope plus the attachment pointers that must be
/// registered (media id -> pointer) by the caller.
fn content_to_envelope(
    content: &Content,
    sender_hint: Option<&ContactHint>,
    dest_hint: Option<&ContactHint>,
) -> (Option<Value>, Vec<(String, AttachmentPointer)>) {
    let mut pointers: Vec<(String, AttachmentPointer)> = Vec::new();
    let client_ts = content.metadata.client_timestamp.timestamp_millis();
    let client_ts_u64 = u64::try_from(client_ts).unwrap_or(0);
    let mut env = Map::new();

    match &content.body {
        ContentBody::DataMessage(dm) => {
            add_service_id_fields(
                &mut env,
                &content.metadata.sender,
                sender_hint,
                "sourceNumber",
                "sourceUuid",
                "source",
                Some("sourceName"),
            );
            env.insert("timestamp".to_string(), Value::from(client_ts));
            let dm_json = data_message_json(dm, client_ts_u64, &mut pointers);
            env.insert("dataMessage".to_string(), dm_json);
        }
        ContentBody::EditMessage(em) => {
            add_service_id_fields(
                &mut env,
                &content.metadata.sender,
                sender_hint,
                "sourceNumber",
                "sourceUuid",
                "source",
                Some("sourceName"),
            );
            env.insert("timestamp".to_string(), Value::from(client_ts));
            let edit_json = edit_message_json(em, client_ts_u64, &mut pointers);
            env.insert("editMessage".to_string(), edit_json);
        }
        ContentBody::ReceiptMessage(rm) => {
            add_service_id_fields(
                &mut env,
                &content.metadata.sender,
                sender_hint,
                "sourceNumber",
                "sourceUuid",
                "source",
                Some("sourceName"),
            );
            env.insert("timestamp".to_string(), Value::from(client_ts));
            let type_name = match rm.r#type {
                Some(x) if x == ReceiptType::Read as i32 => "READ",
                Some(x) if x == ReceiptType::Viewed as i32 => "VIEWED",
                Some(x) if x == ReceiptType::Delivery as i32 => "DELIVERY",
                _ => return (None, pointers),
            };
            let mut receipt = Map::new();
            receipt.insert("type".to_string(), Value::String(type_name.to_string()));
            receipt.insert(
                "timestamps".to_string(),
                Value::Array(rm.timestamp.iter().map(|t| Value::from(*t)).collect()),
            );
            env.insert("receiptMessage".to_string(), Value::Object(receipt));
        }
        ContentBody::TypingMessage(tm) => {
            add_service_id_fields(
                &mut env,
                &content.metadata.sender,
                sender_hint,
                "sourceNumber",
                "sourceUuid",
                "source",
                Some("sourceName"),
            );
            let ts = tm.timestamp.unwrap_or(client_ts_u64);
            env.insert("timestamp".to_string(), Value::from(ts));
            let mut typing = Map::new();
            let action = match tm.action {
                Some(x) if x == TypingAction::Stopped as i32 => "STOP_TYPING",
                _ => "START_TYPING",
            };
            typing.insert("action".to_string(), Value::String(action.to_string()));
            if let Some(group_id) = &tm.group_id {
                if !group_id.is_empty() {
                    // Groups-v2 typing carries the master key bytes; hex is
                    // our group external id. Other lengths (legacy group
                    // ids) hex-encode too and simply will not match a
                    // conversation — a known gap, not a guess.
                    typing.insert("groupId".to_string(), Value::String(hex_encode(group_id)));
                }
            }
            env.insert("typingMessage".to_string(), Value::Object(typing));
        }
        ContentBody::SynchronizeMessage(sync) => {
            env.insert("timestamp".to_string(), Value::from(client_ts));
            let mut sync_map = Map::new();
            let read_like = |entries: &Vec<Value>, key: &str, sync_map: &mut Map<String, Value>| {
                if !entries.is_empty() {
                    sync_map.insert(key.to_string(), Value::Array(entries.clone()));
                }
            };
            if !sync.read.is_empty() {
                let reads: Vec<Value> = sync
                    .read
                    .iter()
                    .filter_map(|r| {
                        let aci = r.parse_sender_aci()?;
                        let mut obj = Map::new();
                        obj.insert(
                            "senderUuid".to_string(),
                            Value::String(Uuid::from(aci).to_string()),
                        );
                        obj.insert("sender".to_string(), Value::String(aci.service_id_string()));
                        if let Some(ts) = r.timestamp {
                            obj.insert("timestamp".to_string(), Value::from(ts));
                        }
                        Some(Value::Object(obj))
                    })
                    .collect();
                read_like(&reads, "readMessages", &mut sync_map);
            }
            if !sync.viewed.is_empty() {
                let viewed: Vec<Value> = sync
                    .viewed
                    .iter()
                    .filter_map(|r| {
                        let aci = r.parse_sender_aci()?;
                        let mut obj = Map::new();
                        obj.insert(
                            "senderUuid".to_string(),
                            Value::String(Uuid::from(aci).to_string()),
                        );
                        obj.insert("sender".to_string(), Value::String(aci.service_id_string()));
                        if let Some(ts) = r.timestamp {
                            obj.insert("timestamp".to_string(), Value::from(ts));
                        }
                        Some(Value::Object(obj))
                    })
                    .collect();
                read_like(&viewed, "viewedMessages", &mut sync_map);
            }
            if let Some(SyncContent::Sent(sent)) = &sync.content {
                let mut sent_map = Map::new();
                if let Some(dest) = sent.parse_destination_service_id() {
                    add_service_id_fields(
                        &mut sent_map,
                        &dest,
                        dest_hint,
                        "destinationNumber",
                        "destinationUuid",
                        "destination",
                        None,
                    );
                } else if let Some(e164) = &sent.destination_e164 {
                    sent_map.insert("destinationNumber".to_string(), Value::String(e164.clone()));
                }
                let sent_ts = sent.timestamp.unwrap_or(client_ts_u64);
                sent_map.insert("timestamp".to_string(), Value::from(sent_ts));
                env.insert("timestamp".to_string(), Value::from(sent_ts));
                if let Some(em) = &sent.edit_message {
                    let edit_json = edit_message_json(em, sent_ts, &mut pointers);
                    sent_map.insert("editMessage".to_string(), edit_json);
                } else if let Some(dm) = &sent.message {
                    // signal-cli flattens the inner DataMessage into
                    // sentMessage; normalize_envelope expects that.
                    let dm_json = data_message_json(dm, sent_ts, &mut pointers);
                    if let Value::Object(dm_obj) = dm_json {
                        for (k, v) in dm_obj {
                            sent_map.insert(k, v);
                        }
                    }
                }
                sync_map.insert("sentMessage".to_string(), Value::Object(sent_map));
            }
            if sync_map.is_empty() {
                return (None, pointers);
            }
            env.insert("syncMessage".to_string(), Value::Object(sync_map));
        }
        ContentBody::NullMessage(_)
        | ContentBody::CallMessage(_)
        | ContentBody::DecryptionErrorMessage(_)
        | ContentBody::StoryMessage(_) => {
            return (None, pointers);
        }
    }
    (Some(Value::Object(env)), pointers)
}

fn bridge_contact_value(contact: &Contact) -> (Value, String) {
    let phone = contact.phone_number.as_ref().and_then(phone_e164);
    let uuid = contact.uuid.to_string();
    let canonical = phone.clone().unwrap_or_else(|| uuid.clone());
    let mut obj = Map::new();
    if let Some(phone) = &phone {
        obj.insert("number".to_string(), Value::String(phone.clone()));
    }
    obj.insert("uuid".to_string(), Value::String(uuid));
    obj.insert("aci".to_string(), Value::String(canonical.clone()));
    if !contact.name.trim().is_empty() {
        obj.insert("name".to_string(), Value::String(contact.name.clone()));
    }
    (Value::Object(obj), canonical)
}

fn bridge_group_value(master_key: &[u8; 32], group: &Group) -> Value {
    let mut obj = Map::new();
    obj.insert("id".to_string(), Value::String(hex_encode(master_key)));
    if !group.title.trim().is_empty() {
        obj.insert("name".to_string(), Value::String(group.title.clone()));
    }
    let members: Vec<Value> = group
        .members
        .iter()
        .map(|m| Value::String(m.aci.service_id_string()))
        .collect();
    obj.insert("members".to_string(), Value::Array(members));
    Value::Object(obj)
}

// ---------------------------------------------------------------------------
// Portable account info + actor/main messages
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
struct AccountPortable {
    phone: Option<String>,
    aci: String,
    pni: Option<String>,
}

fn account_from_registration(data: &RegistrationData) -> AccountPortable {
    AccountPortable {
        phone: phone_e164(&data.phone_number),
        aci: data.service_ids.aci.to_string(),
        pni: if data.service_ids.pni.is_nil() {
            None
        } else {
            Some(data.service_ids.pni.to_string())
        },
    }
}

#[derive(Debug, Clone)]
enum AvatarCandidate {
    Contact {
        external_id: String,
        uuid: Uuid,
        profile_key: Vec<u8>,
    },
    Group {
        external_id: String,
        master_key: [u8; 32],
        revision: u32,
    },
}

impl AvatarCandidate {
    fn external_id(&self) -> &str {
        match self {
            AvatarCandidate::Contact { external_id, .. } => external_id,
            AvatarCandidate::Group { external_id, .. } => external_id,
        }
    }
}

enum Command {
    AttachSink {
        sink: BridgeSink,
    },
    StartLink {
        generation: u64,
    },
    Logout {
        generation: u64,
        resp: oneshot::Sender<bool>,
    },
    Ingest {
        broadcast_new: bool,
        generation: u64,
    },
    FetchOwnProfile {
        generation: u64,
    },
    FetchAvatars {
        candidates: Vec<AvatarCandidate>,
        generation: u64,
    },
    Send {
        req: SendRequest,
        resp: oneshot::Sender<BridgeResult<i64>>,
    },
    Edit {
        req: EditRequest,
        resp: oneshot::Sender<BridgeResult<()>>,
    },
    Delete {
        req: DeleteRequest,
        resp: oneshot::Sender<BridgeResult<()>>,
    },
    React {
        req: ReactRequest,
        resp: oneshot::Sender<BridgeResult<()>>,
    },
    Typing {
        req: TypingRequest,
        resp: oneshot::Sender<BridgeResult<()>>,
    },
    ReadReceipts {
        groups: Vec<ReadGroup>,
        resp: oneshot::Sender<BridgeResult<()>>,
    },
    GetMedia {
        pointer: AttachmentPointer,
        resp: oneshot::Sender<BridgeResult<Option<MediaBytes>>>,
    },
    Shutdown,
}

enum Event {
    Initialized {
        account: Option<AccountPortable>,
        error: Option<String>,
    },
    LinkUrl {
        generation: u64,
        url: String,
    },
    LinkComplete {
        generation: u64,
        account: Option<AccountPortable>,
        error: Option<String>,
    },
    QueueEmpty,
    ReceiveEnded,
    Envelope {
        envelope: Value,
        pointers: Vec<(String, AttachmentPointer)>,
    },
    IngestData {
        generation: u64,
        broadcast_new: bool,
        contacts: Vec<Value>,
        groups: Vec<Value>,
        avatar_candidates: Vec<AvatarCandidate>,
    },
    AvatarFetched {
        generation: u64,
        external_id: String,
        bytes: Vec<u8>,
        mime: String,
    },
    OwnProfile {
        generation: u64,
        name: String,
    },
}

// ---------------------------------------------------------------------------
// Main-side state + backend logic
// ---------------------------------------------------------------------------

struct State {
    manager_present: bool,
    initialized: bool,
    pending_initial_sync: bool,
    auth_state: String,
    auth_detail: String,
    account_label: Option<String>,
    my_number: Option<String>,
    my_aci: Option<String>,
    my_pni: Option<String>,
    my_ids: Vec<String>,
    own_profile_name: Option<String>,
    qr_uri: Option<String>,
    link_in_progress: bool,
    link_generation: u64,
    link_error: Option<String>,
    receive_ready: bool,
    avatar_task_running: bool,
    typing_tracker: TypingTracker,
}

impl Default for State {
    fn default() -> Self {
        Self {
            manager_present: false,
            initialized: false,
            pending_initial_sync: false,
            auth_state: "verifying".to_string(),
            auth_detail: OPENING_DETAIL.to_string(),
            account_label: None,
            my_number: None,
            my_aci: None,
            my_pni: None,
            my_ids: Vec::new(),
            own_profile_name: None,
            qr_uri: None,
            link_in_progress: false,
            link_generation: 0,
            link_error: None,
            receive_ready: false,
            avatar_task_running: false,
            typing_tracker: TypingTracker::default(),
        }
    }
}

#[derive(Clone, Default)]
struct StateSnapshot {
    manager_present: bool,
    initialized: bool,
    auth_state: String,
    auth_detail: String,
    account_label: Option<String>,
    my_number: Option<String>,
    my_ids: Vec<String>,
    own_profile_name: Option<String>,
    receive_ready: bool,
}

fn apply_account_portable(state: &mut State, account: &AccountPortable) {
    state.my_aci = Some(account.aci.clone());
    state.my_pni = account.pni.clone();
    state.my_number = account.phone.clone().or_else(|| Some(account.aci.clone()));
    state.account_label = account.phone.clone().or_else(|| Some(account.aci.clone()));
    let mut ids = vec![account.aci.clone()];
    if let Some(pni) = &account.pni {
        ids.push(pni.clone());
    }
    if let Some(phone) = &account.phone {
        if !ids.iter().any(|x| x == phone) {
            ids.push(phone.clone());
        }
    }
    state.my_ids = ids;
}

fn clear_account_info(state: &mut State) {
    state.account_label = None;
    state.my_number = None;
    state.my_aci = None;
    state.my_pni = None;
    state.my_ids = Vec::new();
    state.own_profile_name = None;
}

struct Inner {
    session_dir: PathBuf,
    presage_path: PathBuf,
    attachments_path: PathBuf,
    state: StdMutex<State>,
    sink: StdMutex<Option<BridgeSink>>,
    cmd_tx: StdMutex<Option<mpsc::UnboundedSender<Command>>>,
    forwarder: StdMutex<Option<tokio::task::JoinHandle<()>>>,
    attachments: StdMutex<HashMap<String, AttachmentPointer>>,
}

impl Inner {
    fn with_state<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        f(&mut guard)
    }

    fn snapshot(&self) -> StateSnapshot {
        self.with_state(|s| StateSnapshot {
            manager_present: s.manager_present,
            initialized: s.initialized,
            auth_state: s.auth_state.clone(),
            auth_detail: s.auth_detail.clone(),
            account_label: s.account_label.clone(),
            my_number: s.my_number.clone(),
            my_ids: s.my_ids.clone(),
            own_profile_name: s.own_profile_name.clone(),
            receive_ready: s.receive_ready,
        })
    }

    fn sink_clone(&self) -> Option<BridgeSink> {
        self.sink.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn send_command(&self, cmd: Command) -> BridgeResult<()> {
        let sender = self
            .cmd_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| {
                BridgeError::new("actor presage nao esta a responder (canal fechado)", 502)
            })?;
        sender
            .send(cmd)
            .map_err(|_| BridgeError::new("actor presage terminou; comando perdido", 502))
    }

    fn broadcast_login(&self) {
        let snap = self.snapshot();
        if let Some(sink) = self.sink_clone() {
            let mut obj = Map::new();
            obj.insert(
                "type".to_string(),
                Value::String("login.updated".to_string()),
            );
            obj.insert("state".to_string(), Value::String(snap.auth_state));
            obj.insert("detail".to_string(), Value::String(snap.auth_detail));
            sink.broadcast_event(Value::Object(obj));
        }
    }

    fn present_opts(&self) -> PresentOpts {
        let snap = self.snapshot();
        PresentOpts {
            my_number: snap.my_number.clone(),
            my_ids: snap.my_ids.clone(),
            my_name: snap
                .own_profile_name
                .clone()
                .unwrap_or_else(|| "Eu".to_string()),
            own_profile_name: snap.own_profile_name.clone(),
        }
    }

    async fn attach(&self, sink: BridgeSink) {
        {
            let mut slot = self.sink.lock().unwrap_or_else(|e| e.into_inner());
            *slot = Some(sink.clone());
        }
        let _ = self.send_command(Command::AttachSink { sink });
        let (pending, generation, present) = self.with_state(|s| {
            let pending = s.pending_initial_sync && s.manager_present;
            if pending {
                s.pending_initial_sync = false;
            }
            (pending, s.link_generation, s.manager_present)
        });
        if pending && present {
            let _ = self.send_command(Command::Ingest {
                broadcast_new: false,
                generation,
            });
            let _ = self.send_command(Command::FetchOwnProfile { generation });
        }
    }

    // -- attachments registry -------------------------------------------------

    fn register_attachment_pointers(&self, pointers: &[(String, AttachmentPointer)]) {
        if pointers.is_empty() {
            return;
        }
        let changed = {
            let mut map = self.attachments.lock().unwrap_or_else(|e| e.into_inner());
            let mut changed = false;
            for (id, pointer) in pointers {
                match map.get(id) {
                    Some(existing) if existing == pointer => {}
                    _ => {
                        map.insert(id.clone(), pointer.clone());
                        changed = true;
                    }
                }
            }
            changed
        };
        if changed {
            self.save_attachments_file();
        }
    }

    fn save_attachments_file(&self) {
        let snapshot: HashMap<String, AttachmentPointer> = self
            .attachments
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut obj = Map::new();
        for (id, pointer) in &snapshot {
            obj.insert(id.clone(), pointer_to_json(pointer));
        }
        let text = match serde_json::to_string_pretty(&Value::Object(obj)) {
            Ok(t) => t,
            Err(err) => {
                eprintln!("[signal-presage] nao consegui serializar anexos: {err}");
                return;
            }
        };
        if let Err(err) = std::fs::write(&self.attachments_path, text) {
            eprintln!("[signal-presage] nao consegui guardar presage-attachments.json: {err}");
        }
    }

    // -- actor event handling (main side) ---------------------------------------

    async fn handle_actor_event(&self, event: Event) {
        match event {
            Event::Initialized { account, error } => {
                let mut trigger_sync = false;
                self.with_state(|s| {
                    s.initialized = true;
                    match &account {
                        Some(account) => {
                            apply_account_portable(s, account);
                            s.manager_present = true;
                            s.auth_state = "logged_in".to_string();
                            s.auth_detail = LOGGED_IN_DETAIL.to_string();
                            s.pending_initial_sync = true;
                        }
                        None => {
                            s.manager_present = false;
                            s.auth_state = "logged_out".to_string();
                            s.auth_detail = match &error {
                                Some(err) => {
                                    format!("{LOGGED_OUT_DETAIL} (detalhe presage: {err})")
                                }
                                None => LOGGED_OUT_DETAIL.to_string(),
                            };
                        }
                    }
                });
                if account.is_some() && self.sink_clone().is_some() {
                    let pending = self.with_state(|s| {
                        let p = s.pending_initial_sync;
                        s.pending_initial_sync = false;
                        p
                    });
                    if pending {
                        trigger_sync = true;
                    }
                }
                if trigger_sync {
                    let generation = self.with_state(|s| s.link_generation);
                    let _ = self.send_command(Command::Ingest {
                        broadcast_new: false,
                        generation,
                    });
                    let _ = self.send_command(Command::FetchOwnProfile { generation });
                }
            }
            Event::LinkUrl { generation, url } => {
                let accepted = self.with_state(|s| {
                    if s.link_generation == generation && s.link_in_progress {
                        s.qr_uri = Some(url);
                        s.auth_state = "waiting_qr".to_string();
                        s.auth_detail = WAITING_QR_DETAIL.to_string();
                        true
                    } else {
                        false
                    }
                });
                if accepted {
                    self.broadcast_login();
                }
            }
            Event::LinkComplete {
                generation,
                account,
                error,
            } => {
                let mut success = false;
                let accepted = self.with_state(|s| {
                    if s.link_generation != generation || !s.link_in_progress {
                        return false;
                    }
                    s.link_in_progress = false;
                    s.qr_uri = None;
                    s.link_error = None;
                    match (&account, &error) {
                        (Some(account), _) => {
                            apply_account_portable(s, account);
                            s.manager_present = true;
                            s.auth_state = "logged_in".to_string();
                            s.auth_detail = LOGGED_IN_DETAIL.to_string();
                            success = true;
                        }
                        (None, Some(err)) => {
                            if !s.manager_present {
                                s.auth_state = "logged_out".to_string();
                                s.auth_detail = format!(
                                    "ligacao por QR nao concluida: {err} - pede um QR novo"
                                );
                                s.link_error = Some(s.auth_detail.clone());
                            }
                        }
                        (None, None) => {
                            s.link_error =
                                Some("ligacao por QR nao concluida - pede um QR novo".to_string());
                        }
                    }
                    true
                });
                if accepted {
                    self.broadcast_login();
                    if success {
                        let generation = self.with_state(|s| s.link_generation);
                        let _ = self.send_command(Command::Ingest {
                            broadcast_new: false,
                            generation,
                        });
                        let _ = self.send_command(Command::FetchOwnProfile { generation });
                    }
                }
            }
            Event::QueueEmpty => {
                self.with_state(|s| s.receive_ready = true);
            }
            Event::ReceiveEnded => {
                self.with_state(|s| s.receive_ready = false);
            }
            Event::Envelope { envelope, pointers } => {
                self.handle_envelope_event(envelope, pointers).await;
            }
            Event::IngestData {
                generation,
                broadcast_new,
                contacts,
                groups,
                avatar_candidates,
            } => {
                let current = self.with_state(|s| s.link_generation);
                if generation == current {
                    self.apply_ingest_data(broadcast_new, contacts, groups, avatar_candidates)
                        .await;
                }
            }
            Event::AvatarFetched {
                generation,
                external_id,
                bytes,
                mime,
            } => {
                let current = self.with_state(|s| s.link_generation);
                if generation == current {
                    self.apply_avatar_fetched(external_id, bytes, mime).await;
                }
            }
            Event::OwnProfile { generation, name } => {
                self.with_state(|s| {
                    if s.link_generation == generation
                        && s.manager_present
                        && !name.trim().is_empty()
                    {
                        s.own_profile_name = Some(name);
                    }
                });
            }
        }
    }

    async fn apply_ingest_data(
        &self,
        broadcast_new: bool,
        contacts: Vec<Value>,
        groups: Vec<Value>,
        avatar_candidates: Vec<AvatarCandidate>,
    ) {
        let Some(sink) = self.sink_clone() else {
            eprintln!("[signal-presage] ingestao recebida sem sink ligado; ignorada");
            return;
        };
        let store_arc = sink.store();
        let mut new_conversations: Vec<String> = Vec::new();
        let mut avatar_selected: Vec<AvatarCandidate> = Vec::new();
        {
            let mut store = store_arc.lock().await;
            for value in &contacts {
                let canonical = crate::normalize::contact_id_of(value);
                let is_new = canonical
                    .as_ref()
                    .map(|c| !store.contacts.contains(c))
                    .unwrap_or(false);
                if let Some(id) = store.remember_contact(value) {
                    if is_new && broadcast_new {
                        new_conversations.push(id);
                    }
                }
            }
            for value in &groups {
                let gid = value.get("id").and_then(Value::as_str).map(str::to_string);
                let is_new = gid
                    .as_ref()
                    .map(|g| !store.groups.contains(g))
                    .unwrap_or(false);
                if let Some(id) = store.remember_group(value) {
                    if is_new && broadcast_new {
                        new_conversations.push(id);
                    }
                }
            }
            // Filter avatar candidates once: already cached or tried this
            // session -> skip; otherwise mark tried now (Node semantics).
            let already_running = self.with_state(|s| s.avatar_task_running);
            if !already_running {
                for candidate in avatar_candidates {
                    let ext = candidate.external_id();
                    if store.avatar_urls.contains(ext) {
                        continue;
                    }
                    if store.avatar_tried.iter().any(|x| x == ext) {
                        continue;
                    }
                    store.mark_avatar_tried(ext);
                    avatar_selected.push(candidate);
                }
            }
            store.schedule_save();
        }
        sink.schedule_save().await;
        for id in &new_conversations {
            sink.broadcast_typed(
                "conversation.updated",
                vec![(
                    "conversationId".to_string(),
                    Value::String(format!("{PROVIDER_ID}:{id}")),
                )],
            );
        }
        if !avatar_selected.is_empty() {
            let claimed = self.with_state(|s| {
                if s.avatar_task_running {
                    false
                } else {
                    s.avatar_task_running = true;
                    true
                }
            });
            if claimed {
                let generation = self.with_state(|s| s.link_generation);
                if self
                    .send_command(Command::FetchAvatars {
                        candidates: avatar_selected,
                        generation,
                    })
                    .is_err()
                {
                    self.with_state(|s| s.avatar_task_running = false);
                }
            }
        }
    }

    async fn apply_avatar_fetched(&self, external_id: String, bytes: Vec<u8>, mime: String) {
        let Some(sink) = self.sink_clone() else {
            return;
        };
        let media_id = avatar_media_id(&external_id);
        cache_media(&self.session_dir, &media_id, &bytes, &mime);
        let url = format!("/media/{media_id}");
        {
            let store_arc = sink.store();
            let mut store = store_arc.lock().await;
            store.avatar_urls.insert(external_id.clone(), url.clone());
            if let Some(chat) = store.chats.get_mut(&external_id) {
                chat.avatar_url = Some(url);
            }
            store.schedule_save();
        }
        sink.broadcast_typed(
            "conversation.updated",
            vec![(
                "conversationId".to_string(),
                Value::String(format!("{PROVIDER_ID}:{external_id}")),
            )],
        );
        sink.schedule_save().await;
    }

    async fn handle_envelope_event(
        &self,
        envelope: Value,
        pointers: Vec<(String, AttachmentPointer)>,
    ) {
        self.register_attachment_pointers(&pointers);
        let Some(sink) = self.sink_clone() else {
            eprintln!("[signal-presage] envelope recebido sem sink ligado; ignorado");
            return;
        };

        // Typing first (Node onNotify order).
        let typing_candidate = {
            let store_arc = sink.store();
            let (names, aliases) = {
                let store = store_arc.lock().await;
                (store.names_map(), store.aliases_map())
            };
            typing_of(&envelope, Some(&aliases), Some(&names)).map(|t| (t, names, aliases))
        };
        if let Some((typing, names, aliases)) = typing_candidate {
            let snap = self.snapshot();
            let author_name = typing.author_id.as_deref().map(|id| {
                display_name_of(
                    id,
                    &names,
                    &aliases,
                    snap.my_number.as_deref(),
                    &snap.my_ids,
                    snap.own_profile_name.as_deref().or(Some("Eu")),
                )
            });
            let mut fields = vec![
                (
                    "conversationId".to_string(),
                    Value::String(format!("{PROVIDER_ID}:{}", typing.external_id)),
                ),
                ("typing".to_string(), Value::Bool(typing.typing)),
            ];
            if let Some(author_id) = typing.author_id.clone() {
                fields.push(("authorId".to_string(), Value::String(author_id)));
            }
            if let Some(author_name) = author_name.or(typing.author_name.clone()) {
                if !author_name.is_empty() {
                    fields.push(("authorName".to_string(), Value::String(author_name)));
                }
            }
            // SIGNAL1: registar/limpar o START para a próxima mensagem real
            // do mesmo autor/conversa sintetizar typing:false (uma vez).
            let author_key = typing
                .author_id
                .clone()
                .unwrap_or_else(|| typing.external_id.clone());
            self.with_state(|s| {
                s.typing_tracker
                    .record(&typing.external_id, &author_key, typing.typing, now_ms())
            });
            sink.broadcast_typed("typing", fields);
            return;
        }

        if let Some(receipt) = receipt_of(&envelope) {
            self.apply_receipts(&sink, vec![receipt]).await;
            return;
        }
        let sync_receipts = sync_receipts_of(&envelope);
        if !sync_receipts.is_empty() {
            self.apply_receipts(&sink, sync_receipts).await;
        }

        // Normalize + apply (reaction / delete / edit / plain), mirroring
        // server.mjs onNotify and using existing store ingestion.
        let snap = self.snapshot();
        let popts = self.present_opts();
        let store_arc = sink.store();
        let mut broadcasts: Vec<(&'static str, Vec<(String, Value)>)> = Vec::new();
        let mut changed = false;
        {
            let mut store = store_arc.lock().await;
            let opts = store.normalize_opts(
                snap.my_number.clone(),
                Some(
                    snap.own_profile_name
                        .clone()
                        .unwrap_or_else(|| "Eu".to_string()),
                ),
                snap.my_ids.clone(),
            );
            let Some(norm) = normalize_envelope(&envelope, &opts) else {
                eprintln!("[signal-presage] envelope nao normalizavel (sem texto/reacao/edicao/apagamento/anexos)");
                return;
            };
            let present = |store: &BridgeStore, msg: &crate::normalize::Message| {
                serde_json::to_value(store.present_message(msg, &norm.external_id, &popts))
                    .unwrap_or(Value::Null)
            };
            if norm.reaction.is_some() {
                match store.apply_reaction(&norm) {
                    Some(updated) => {
                        changed = true;
                        broadcasts.push((
                            "message.updated",
                            vec![
                                (
                                    "conversationId".to_string(),
                                    Value::String(updated.conversation_id.clone()),
                                ),
                                ("message".to_string(), present(&store, &updated)),
                            ],
                        ));
                    }
                    None => {
                        eprintln!(
                            "[signal-presage] reacao sem mensagem alvo conhecida (conversa={})",
                            norm.external_id
                        );
                    }
                }
            } else if norm.remote_delete {
                match store.apply_remote_delete(&norm) {
                    Some(updated) => {
                        changed = true;
                        broadcasts.push((
                            "message.updated",
                            vec![
                                (
                                    "conversationId".to_string(),
                                    Value::String(updated.conversation_id.clone()),
                                ),
                                ("message".to_string(), present(&store, &updated)),
                            ],
                        ));
                    }
                    None => {
                        eprintln!("[signal-presage] apagamento remoto sem mensagem alvo conhecida (conversa={})", norm.external_id);
                    }
                }
            } else if norm.edit.is_some() {
                match store.apply_edit(&norm) {
                    Some(updated) => {
                        changed = true;
                        broadcasts.push((
                            "message.updated",
                            vec![
                                (
                                    "conversationId".to_string(),
                                    Value::String(updated.conversation_id.clone()),
                                ),
                                ("message".to_string(), present(&store, &updated)),
                            ],
                        ));
                    }
                    None => {
                        eprintln!(
                            "[signal-presage] edicao sem mensagem alvo conhecida (conversa={})",
                            norm.external_id
                        );
                    }
                }
            } else {
                let outcome = store.apply_normalized(&norm);
                if outcome.hidden {
                    eprintln!(
                        "[signal-presage] mensagem oculta ignorada: {}",
                        outcome.message.id
                    );
                } else {
                    changed = true;
                    let value = present(&store, &outcome.message);
                    // SIGNAL1: aplicar uma mensagem inbound do mesmo
                    // autor/conversa encerra um typing registado. Ordem:
                    // typing:false ANTES de message.created/message.updated,
                    // para a app não mostrar a mensagem com o indicador ainda
                    // activo. Sem START recente/não expirado,
                    // take_stop_if_active devolve false (sem STOP espúrio) e
                    // o registo consome-se uma só vez.
                    if !norm.is_outgoing {
                        let aliases = store.aliases_map();
                        let raw_author = norm
                            .author_id
                            .clone()
                            .or_else(|| norm.author_number.clone());
                        let author_key = raw_author
                            .as_ref()
                            .map(|a| aliases.get(a).cloned().unwrap_or_else(|| a.clone()))
                            .unwrap_or_else(|| norm.external_id.clone());
                        let should_stop = self.with_state(|s| {
                            s.typing_tracker.take_stop_if_active(
                                &norm.external_id,
                                &author_key,
                                now_ms(),
                            )
                        });
                        if should_stop {
                            let mut stop_fields = vec![
                                (
                                    "conversationId".to_string(),
                                    Value::String(outcome.message.conversation_id.clone()),
                                ),
                                ("typing".to_string(), Value::Bool(false)),
                                (
                                    "authorId".to_string(),
                                    Value::String(author_key.clone()),
                                ),
                            ];
                            if !outcome.message.author_name.is_empty() {
                                stop_fields.push((
                                    "authorName".to_string(),
                                    Value::String(outcome.message.author_name.clone()),
                                ));
                            }
                            broadcasts.push(("typing", stop_fields));
                        }
                    }
                    if outcome.existed {
                        broadcasts.push((
                            "message.updated",
                            vec![
                                (
                                    "conversationId".to_string(),
                                    Value::String(outcome.message.conversation_id.clone()),
                                ),
                                ("message".to_string(), value),
                            ],
                        ));
                    } else {
                        broadcasts.push((
                            "message.created",
                            vec![
                                (
                                    "conversationId".to_string(),
                                    Value::String(outcome.message.conversation_id.clone()),
                                ),
                                ("message".to_string(), value),
                            ],
                        ));
                        if !outcome.had_chat {
                            broadcasts.push((
                                "conversation.updated",
                                vec![(
                                    "conversationId".to_string(),
                                    Value::String(outcome.message.conversation_id.clone()),
                                )],
                            ));
                        }
                    }
                }
            }
        }
        for (event_type, fields) in broadcasts {
            sink.broadcast_typed(event_type, fields);
        }
        if changed {
            sink.schedule_save().await;
        }
    }

    async fn apply_receipts(&self, sink: &BridgeSink, receipts: Vec<Receipt>) {
        let popts = self.present_opts();
        let mut broadcasts: Vec<(String, Value)> = Vec::new();
        {
            let store_arc = sink.store();
            let mut store = store_arc.lock().await;
            for receipt in &receipts {
                for updated in store.apply_status_receipt(receipt) {
                    let external_id = updated
                        .conversation_id
                        .strip_prefix(&format!("{PROVIDER_ID}:"))
                        .unwrap_or(&updated.conversation_id)
                        .to_string();
                    let presented = store.present_message(&updated, &external_id, &popts);
                    broadcasts.push((
                        updated.conversation_id.clone(),
                        serde_json::to_value(&presented).unwrap_or(Value::Null),
                    ));
                }
            }
        }
        for (conv_id, msg) in broadcasts {
            sink.broadcast_typed(
                "message.updated",
                vec![
                    ("conversationId".to_string(), Value::String(conv_id)),
                    ("message".to_string(), msg),
                ],
            );
        }
        if !receipts.is_empty() {
            sink.schedule_save().await;
        }
        // store.apply_status_receipt is upgrade-only by STATUS_RANK.
    }

    // -- main-side send path (commands to the actor) ------------------------------

    async fn wait_receive_ready(&self, what: &str) {
        if !self.snapshot().manager_present {
            return;
        }
        for _ in 0..100 {
            if self.snapshot().receive_ready {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        eprintln!(
            "[signal-presage] {what}: a prosseguir antes do primeiro QueueEmpty (timeout 10s)"
        );
    }

    async fn call_actor<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<BridgeResult<T>>) -> Command,
    ) -> BridgeResult<T> {
        let (resp_tx, resp_rx) = oneshot::channel::<BridgeResult<T>>();
        self.send_command(make(resp_tx))?;
        resp_rx
            .await
            .map_err(|_| BridgeError::new("actor presage terminou sem responder", 502))?
    }

    async fn send_message_impl(&self, req: SendRequest) -> BridgeResult<i64> {
        require_logged_in(self.snapshot().manager_present)?;
        self.wait_receive_ready("send").await;
        self.call_actor(|resp| Command::Send { req, resp }).await
    }

    async fn edit_message_impl(&self, req: EditRequest) -> BridgeResult<()> {
        require_logged_in(self.snapshot().manager_present)?;
        self.wait_receive_ready("edit").await;
        self.call_actor(|resp| Command::Edit { req, resp }).await
    }

    async fn delete_message_impl(&self, req: DeleteRequest) -> BridgeResult<()> {
        require_logged_in(self.snapshot().manager_present)?;
        self.wait_receive_ready("delete").await;
        self.call_actor(|resp| Command::Delete { req, resp }).await
    }

    async fn react_impl(&self, req: ReactRequest) -> BridgeResult<()> {
        require_logged_in(self.snapshot().manager_present)?;
        self.wait_receive_ready("react").await;
        self.call_actor(|resp| Command::React { req, resp }).await
    }

    async fn typing_impl(&self, req: TypingRequest) -> BridgeResult<()> {
        if !self.snapshot().manager_present {
            return Ok(());
        }
        match self.call_actor(|resp| Command::Typing { req, resp }).await {
            Ok(()) => Ok(()),
            Err(err) => Err(err),
        }
    }

    async fn read_receipts_impl(&self, groups: Vec<ReadGroup>) -> BridgeResult<()> {
        if !self.snapshot().manager_present {
            return Ok(());
        }
        self.call_actor(|resp| Command::ReadReceipts { groups, resp })
            .await
    }

    async fn get_media_impl(
        &self,
        id: &str,
        _context: &crate::backend::MediaContext,
    ) -> BridgeResult<Option<MediaBytes>> {
        let pointer = {
            let map = self.attachments.lock().unwrap_or_else(|e| e.into_inner());
            map.get(id).cloned()
        };
        let Some(pointer) = pointer else {
            // Unknown pointer: avatar ids are served from the on-disk media
            // cache by dispatch, never here; pointers lost with
            // presage-attachments.json cannot be reconstructed.
            return Ok(None);
        };
        if !self.snapshot().manager_present {
            return Ok(None);
        }
        self.call_actor(|resp| Command::GetMedia { pointer, resp })
            .await
    }

    // -- QR link (main side claim + wait; actor does the work) ---------------------

    async fn qr_impl(&self) -> BridgeResult<Option<String>> {
        enum Decision {
            LoggedIn,
            Cached(String),
            Wait(u64),
            Claimed(u64),
        }
        let decision = self.with_state(|s| {
            if s.manager_present {
                return Decision::LoggedIn;
            }
            if s.link_in_progress {
                if let Some(uri) = &s.qr_uri {
                    return Decision::Cached(uri.clone());
                }
                return Decision::Wait(s.link_generation);
            }
            s.link_generation += 1;
            s.link_in_progress = true;
            s.qr_uri = None;
            s.link_error = None;
            s.auth_state = "verifying".to_string();
            s.auth_detail = VERIFYING_DETAIL.to_string();
            Decision::Claimed(s.link_generation)
        });
        let generation = match decision {
            Decision::LoggedIn => return Ok(None),
            Decision::Cached(uri) => return Ok(Some(uri)),
            Decision::Wait(gen) => gen,
            Decision::Claimed(gen) => {
                self.broadcast_login();
                if let Err(err) = self.send_command(Command::StartLink { generation: gen }) {
                    self.with_state(|s| {
                        if s.link_generation == gen {
                            s.link_in_progress = false;
                            s.link_error = Some(err.message.clone());
                            s.auth_state = "logged_out".to_string();
                            s.auth_detail = err.message.clone();
                        }
                    });
                    self.broadcast_login();
                    return Err(err);
                }
                gen
            }
        };

        let started = std::time::Instant::now();
        loop {
            let (uri, in_progress, logged_in, detail, link_error, gen_now) = self.with_state(|s| {
                (
                    s.qr_uri.clone(),
                    s.link_in_progress,
                    s.manager_present,
                    s.auth_detail.clone(),
                    s.link_error.clone(),
                    s.link_generation,
                )
            });
            if let Some(uri) = uri {
                return Ok(Some(uri));
            }
            if logged_in {
                return Ok(None);
            }
            if !in_progress || gen_now != generation {
                if let Some(err) = link_error {
                    return Err(BridgeError::new(err, 502));
                }
                return Err(BridgeError::new(detail, 502));
            }
            if started.elapsed() > Duration::from_secs(60) {
                return Err(BridgeError::new(
                    "timeout a gerar o QR presage (60s) - verifica a rede e pede um QR novo",
                    502,
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    // -- logout / shutdown ---------------------------------------------------------

    async fn logout_impl(&self) -> BridgeResult<()> {
        let generation = self.with_state(|s| {
            s.link_generation += 1;
            let gen = s.link_generation;
            s.manager_present = false;
            s.qr_uri = None;
            s.link_in_progress = false;
            s.link_error = None;
            s.receive_ready = false;
            s.pending_initial_sync = false;
            s.avatar_task_running = false;
            clear_account_info(s);
            s.auth_state = "logged_out".to_string();
            s.auth_detail = LOGOUT_DETAIL.to_string();
            gen
        });
        self.broadcast_login();

        // The actor owns the presage store: it aborts its tasks, closes the
        // pool and deletes the store files, then replies. bridge-store.json
        // is deliberately kept (history).
        let (resp_tx, resp_rx) = oneshot::channel::<bool>();
        let removed = match self.send_command(Command::Logout {
            generation,
            resp: resp_tx,
        }) {
            Ok(()) => match tokio::time::timeout(Duration::from_secs(30), resp_rx).await {
                Ok(Ok(removed)) => removed,
                Ok(Err(_)) => false,
                Err(_) => {
                    eprintln!("[signal-presage] logout: timeout a esperar pelo actor (30s)");
                    false
                }
            },
            Err(err) => {
                eprintln!("[signal-presage] logout: actor indisponivel ({err}); a apagar ficheiros localmente");
                delete_presage_files(&self.presage_path)
            }
        };
        if !removed {
            let detail = format!(
                "{LOGOUT_DETAIL} (aviso: nao consegui apagar a store presage; volta a aparecer ligada no proximo arranque)"
            );
            self.with_state(|s| s.auth_detail = detail);
            self.broadcast_login();
            return Err(BridgeError::new(
                "nao consegui apagar a store presage (ficheiro bloqueado); a sessao fica terminada nesta bridge mas a store continua em disco",
                502,
            ));
        }
        Ok(())
    }

    fn shutdown_exit(&self) {
        let _ = self.send_command(Command::Shutdown);
        if let Some(handle) = self
            .forwarder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            handle.abort();
        }
    }
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PresageInner")
            .field("presage_path", &self.presage_path)
            .field("logged_in", &self.snapshot().manager_present)
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// Actor thread (all !Send presage futures live here)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct ActorShared {
    manager: Option<RegisteredManager>,
    store_handle: Option<SqliteStore>,
    account: Option<AccountPortable>,
    sink: Option<BridgeSink>,
    generation: u64,
    link_in_progress: bool,
    link_abort: Option<tokio::task::AbortHandle>,
    receive_abort: Option<tokio::task::AbortHandle>,
    avatar_abort: Option<tokio::task::AbortHandle>,
    profile_abort: Option<tokio::task::AbortHandle>,
    avatar_running: bool,
}

type SharedArc = Arc<StdMutex<ActorShared>>;
type EventTx = mpsc::UnboundedSender<Event>;

fn shared_with<R>(shared: &SharedArc, f: impl FnOnce(&mut ActorShared) -> R) -> R {
    let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
    f(&mut guard)
}

fn actor_manager_clone(shared: &SharedArc) -> Option<RegisteredManager> {
    shared_with(shared, |s| s.manager.clone())
}

fn actor_account(shared: &SharedArc) -> Option<AccountPortable> {
    shared_with(shared, |s| s.account.clone())
}

fn actor_send_event(event_tx: &EventTx, event: Event) {
    let _ = event_tx.send(event);
}

async fn actor_ensure_store(
    shared: &SharedArc,
    presage_path: &std::path::Path,
) -> Result<SqliteStore, String> {
    if let Some(store) = shared_with(shared, |s| s.store_handle.clone()) {
        return Ok(store);
    }
    let url = presage_path.to_string_lossy().to_string();
    let store = SqliteStore::open(&url, OnNewIdentity::Trust)
        .await
        .map_err(|e| e.to_string())?;
    shared_with(shared, |s| s.store_handle = Some(store.clone()));
    Ok(store)
}

async fn actor_contact_hint(manager: &RegisteredManager, sid: &ServiceId) -> Option<ContactHint> {
    let contact = manager.store().contact_by_id(sid).await.ok().flatten()?;
    let phone = contact.phone_number.as_ref().and_then(phone_e164);
    let name = if contact.name.trim().is_empty() {
        None
    } else {
        Some(contact.name.clone())
    };
    if phone.is_none() && name.is_none() {
        None
    } else {
        Some(ContactHint { phone, name })
    }
}

async fn actor_ingest_data(
    manager: &RegisteredManager,
    generation: u64,
    broadcast_new: bool,
    event_tx: &EventTx,
) {
    let mut contacts: Vec<Value> = Vec::new();
    let mut groups: Vec<Value> = Vec::new();
    let mut avatar_candidates: Vec<AvatarCandidate> = Vec::new();
    match manager.store().contacts().await {
        Ok(iter) => {
            for item in iter {
                match item {
                    Ok(contact) => {
                        let (value, canonical) = bridge_contact_value(&contact);
                        avatar_candidates.push(AvatarCandidate::Contact {
                            external_id: canonical,
                            uuid: contact.uuid,
                            profile_key: contact.profile_key.clone(),
                        });
                        contacts.push(value);
                    }
                    Err(err) => {
                        eprintln!("[signal-presage] contacto guardado invalido: {err}");
                    }
                }
            }
        }
        Err(err) => {
            eprintln!("[signal-presage] nao consegui ler contactos presage: {err}");
        }
    }
    match manager.store().groups().await {
        Ok(iter) => {
            for item in iter {
                match item {
                    Ok((master_key, group)) => {
                        avatar_candidates.push(AvatarCandidate::Group {
                            external_id: hex_encode(&master_key),
                            master_key,
                            revision: group.revision,
                        });
                        groups.push(bridge_group_value(&master_key, &group));
                    }
                    Err(err) => {
                        eprintln!("[signal-presage] grupo guardado invalido: {err}");
                    }
                }
            }
        }
        Err(err) => {
            eprintln!("[signal-presage] nao consegui ler grupos presage: {err}");
        }
    }
    if !contacts.is_empty() || !groups.is_empty() {
        eprintln!(
            "[signal-presage] contacts/groups na store presage: {} contactos, {} grupos (a ingerir)",
            contacts.len(),
            groups.len()
        );
    }
    actor_send_event(
        event_tx,
        Event::IngestData {
            generation,
            broadcast_new,
            contacts,
            groups,
            avatar_candidates,
        },
    );
}

fn actor_spawn_receive(shared: SharedArc, event_tx: EventTx) {
    let (manager, generation) = {
        let guard = shared.lock().unwrap_or_else(|e| e.into_inner());
        if guard.manager.is_none() || guard.receive_abort.is_some() {
            return;
        }
        (guard.manager.clone().expect("manager"), guard.generation)
    };
    let handle = tokio::task::spawn_local(actor_receive_loop(
        shared.clone(),
        event_tx,
        manager,
        generation,
    ));
    let abort = handle.abort_handle();
    shared_with(&shared, |s| {
        if s.manager.is_some() && s.generation == generation {
            s.receive_abort = Some(abort);
        }
    });
}

async fn actor_receive_loop(
    shared: SharedArc,
    event_tx: EventTx,
    mut manager: RegisteredManager,
    generation: u64,
) {
    let mut backoff_secs: u64 = 2;
    loop {
        let alive = shared_with(&shared, |s| {
            s.manager.is_some() && s.generation == generation
        });
        if !alive {
            break;
        }
        match manager.receive_messages().await {
            Ok(mut stream) => {
                eprintln!("[signal-presage] receive loop activo");
                let mut first_queue_empty = true;
                while let Some(received) = stream.next().await {
                    match received {
                        Received::QueueEmpty => {
                            actor_send_event(&event_tx, Event::QueueEmpty);
                            backoff_secs = 2;
                            eprintln!("[signal-presage] fila inicial sincronizada (QueueEmpty)");
                            let _ = first_queue_empty;
                            first_queue_empty = false;
                            actor_ingest_data(&manager, generation, false, &event_tx).await;
                        }
                        Received::Content(content) => {
                            actor_handle_content(*content, &manager, generation, &event_tx).await;
                        }
                        Received::DecryptionError(sender) => {
                            eprintln!("[signal-presage] erro de desencriptacao de {sender:?}");
                        }
                    }
                }
                eprintln!("[signal-presage] receive stream terminou");
                actor_send_event(&event_tx, Event::ReceiveEnded);
            }
            Err(err) => {
                eprintln!("[signal-presage] nao consegui abrir o receive stream: {err}");
                actor_send_event(&event_tx, Event::ReceiveEnded);
            }
        }
        let alive = shared_with(&shared, |s| {
            s.manager.is_some() && s.generation == generation
        });
        if !alive {
            break;
        }
        eprintln!("[signal-presage] a reiniciar o receive loop em {backoff_secs}s");
        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
        backoff_secs = (backoff_secs * 2).min(30);
    }
    shared_with(&shared, |s| {
        if s.generation == generation {
            s.receive_abort = None;
        }
    });
}

async fn actor_handle_content(
    content: Content,
    manager: &RegisteredManager,
    generation: u64,
    event_tx: &EventTx,
) {
    if let ContentBody::SynchronizeMessage(sync) = &content.body {
        let is_sent = matches!(sync.content, Some(SyncContent::Sent(_)));
        let is_fetch_latest = matches!(
            &sync.content,
            Some(SyncContent::FetchLatest(fl))
                if fl.r#type() == sync_message::fetch_latest::Type::StorageManifest
        );
        let is_contacts = matches!(sync.content, Some(SyncContent::Contacts(_)));
        if is_fetch_latest || is_contacts {
            if is_contacts && !is_fetch_latest {
                eprintln!(
                    "[signal-presage] sync de contactos recebido; a reingerir a partir da store presage (best effort)"
                );
            }
            // presage already updated its store before yielding this content.
            actor_ingest_data(manager, generation, true, event_tx).await;
        }
        if !is_sent {
            // Read/viewed-only sync messages still yield an envelope below
            // if they carry entries; synthesis handles that. Other sync
            // kinds (configuration, blocked, keys, ...) are presage-internal.
            let has_reads = !sync.read.is_empty() || !sync.viewed.is_empty();
            if !has_reads {
                return;
            }
        }
    }

    match &content.body {
        ContentBody::DataMessage(_)
        | ContentBody::EditMessage(_)
        | ContentBody::TypingMessage(_)
        | ContentBody::ReceiptMessage(_) => {}
        ContentBody::SynchronizeMessage(SyncMessage {
            content: Some(SyncContent::Sent(_)),
            ..
        }) => {}
        ContentBody::SynchronizeMessage(_) => {}
        ContentBody::NullMessage(_) => {
            eprintln!(
                "[signal-presage] NullMessage ignorado (ex.: conteudo apagado na store presage)"
            );
            return;
        }
        ContentBody::CallMessage(_) => {
            eprintln!(
                "[signal-presage] CallMessage ignorado (chamadas fora do ambito desta bridge)"
            );
            return;
        }
        ContentBody::StoryMessage(_) => {
            eprintln!(
                "[signal-presage] StoryMessage ignorado (stories fora do ambito desta bridge)"
            );
            return;
        }
        ContentBody::DecryptionErrorMessage(_) => {
            eprintln!("[signal-presage] mensagem com erro de desencriptacao ignorada");
            return;
        }
    }

    let sender_hint = actor_contact_hint(manager, &content.metadata.sender).await;
    let dest_hint = match &content.body {
        ContentBody::SynchronizeMessage(sync) => match &sync.content {
            Some(SyncContent::Sent(sent)) => match sent.parse_destination_service_id() {
                Some(dest) => actor_contact_hint(manager, &dest).await,
                None => None,
            },
            _ => None,
        },
        _ => None,
    };
    let (envelope, pointers) =
        content_to_envelope(&content, sender_hint.as_ref(), dest_hint.as_ref());
    let Some(envelope) = envelope else {
        eprintln!("[signal-presage] nao foi possivel sintetizar envelope para o conteudo recebido");
        return;
    };
    actor_send_event(event_tx, Event::Envelope { envelope, pointers });
}

fn actor_spawn_link(shared: SharedArc, event_tx: EventTx, presage_path: PathBuf, generation: u64) {
    let already = shared_with(&shared, |s| {
        if s.link_in_progress {
            true
        } else {
            s.link_in_progress = true;
            s.generation = generation;
            false
        }
    });
    if already {
        return;
    }
    let shared_task = shared.clone();
    let handle = tokio::task::spawn_local(async move {
        let store = match actor_ensure_store(&shared_task, &presage_path).await {
            Ok(store) => store,
            Err(err) => {
                shared_with(&shared_task, |s| {
                    if s.generation == generation {
                        s.link_in_progress = false;
                        s.link_abort = None;
                    }
                });
                actor_send_event(
                    &event_tx,
                    Event::LinkComplete {
                        generation,
                        account: None,
                        error: Some(err),
                    },
                );
                return;
            }
        };
        let (tx, rx) = futures::channel::oneshot::channel::<Url>();
        let url_tx = event_tx.clone();
        let url_fut = async move {
            if let Ok(url) = rx.await {
                actor_send_event(
                    &url_tx,
                    Event::LinkUrl {
                        generation,
                        url: url.to_string(),
                    },
                );
            }
        };
        let link_fut = Manager::<SqliteStore, Linking>::link_secondary_device(
            store,
            SignalServers::Production,
            "Strawberry".to_string(),
            tx,
        );
        let (result, _) = futures::future::join(link_fut, url_fut).await;
        match result {
            Ok(manager) => {
                let account = account_from_registration(manager.registration_data());
                let accepted = shared_with(&shared_task, |s| {
                    if s.generation == generation && s.link_in_progress {
                        s.manager = Some(manager);
                        s.account = Some(account.clone());
                        s.link_in_progress = false;
                        s.link_abort = None;
                        true
                    } else {
                        false
                    }
                });
                if !accepted {
                    eprintln!(
                        "[signal-presage] ligacao concluida descartada (logout durante o QR)"
                    );
                    return;
                }
                actor_spawn_receive(shared_task.clone(), event_tx.clone());
                actor_send_event(
                    &event_tx,
                    Event::LinkComplete {
                        generation,
                        account: Some(account),
                        error: None,
                    },
                );
            }
            Err(err) => {
                let accepted = shared_with(&shared_task, |s| {
                    if s.generation == generation && s.link_in_progress {
                        s.link_in_progress = false;
                        s.link_abort = None;
                        true
                    } else {
                        false
                    }
                });
                if accepted {
                    actor_send_event(
                        &event_tx,
                        Event::LinkComplete {
                            generation,
                            account: None,
                            error: Some(err.to_string()),
                        },
                    );
                }
            }
        }
    });
    let abort = handle.abort_handle();
    shared_with(&shared, |s| {
        if s.generation == generation && s.link_in_progress {
            s.link_abort = Some(abort);
        }
    });
}

fn actor_spawn_own_profile(shared: SharedArc, event_tx: EventTx, generation: u64) {
    let claimed = shared_with(&shared, |s| {
        s.profile_abort.is_none() && s.manager.is_some()
    });
    if !claimed {
        return;
    }
    let shared_task = shared.clone();
    let handle = tokio::task::spawn_local(async move {
        let result = match actor_manager_clone(&shared_task) {
            Some(mut mgr) => {
                tokio::time::timeout(Duration::from_secs(20), mgr.retrieve_profile()).await
            }
            None => {
                shared_with(&shared_task, |s| s.profile_abort = None);
                return;
            }
        };
        match result {
            Ok(Ok(profile)) => {
                if let Some(name) = profile.name {
                    let text = name.to_string();
                    if !text.trim().is_empty() {
                        actor_send_event(
                            &event_tx,
                            Event::OwnProfile {
                                generation,
                                name: text,
                            },
                        );
                    }
                }
            }
            Ok(Err(err)) => {
                eprintln!("[signal-presage] nome do perfil proprio falhou: {err}");
            }
            Err(_) => {
                eprintln!("[signal-presage] nome do perfil proprio: timeout (20s)");
            }
        }
        shared_with(&shared_task, |s| {
            if s.generation == generation {
                s.profile_abort = None;
            }
        });
    });
    let abort = handle.abort_handle();
    shared_with(&shared, |s| {
        if s.generation == generation {
            s.profile_abort = Some(abort);
        }
    });
}

fn actor_spawn_avatars(
    shared: SharedArc,
    event_tx: EventTx,
    candidates: Vec<AvatarCandidate>,
    generation: u64,
) {
    let claimed = shared_with(&shared, |s| {
        if s.avatar_running {
            false
        } else {
            s.avatar_running = true;
            true
        }
    });
    if !claimed {
        return;
    }
    let shared_task = shared.clone();
    let handle = tokio::task::spawn_local(async move {
        for candidate in &candidates {
            let source = actor_manager_clone(&shared_task);
            let alive = shared_with(&shared_task, |s| {
                s.manager.is_some() && s.generation == generation
            });
            if !alive {
                break;
            }
            let Some(source) = source else { break };
            let mut mgr = source;
            let external_id = candidate.external_id().to_string();
            let fetched = tokio::time::timeout(Duration::from_secs(15), async {
                match candidate {
                    AvatarCandidate::Contact {
                        uuid,
                        profile_key,
                        ..
                    } => {
                        if profile_key.len() != 32 {
                            return None;
                        }
                        let mut key = [0u8; 32];
                        key.copy_from_slice(profile_key);
                        match mgr
                            .retrieve_profile_avatar_by_uuid(*uuid, ProfileKey::create(key))
                            .await
                        {
                            Ok(bytes) => bytes,
                            Err(err) => {
                                eprintln!(
                                    "[signal-presage] avatar de contacto falhou ({external_id}): {err}"
                                );
                                None
                            }
                        }
                    }
                    AvatarCandidate::Group {
                        master_key, revision, ..
                    } => {
                        let context = GroupContextV2 {
                            master_key: Some(master_key.to_vec()),
                            revision: Some(*revision),
                            group_change: None,
                        };
                        match mgr.retrieve_group_avatar(context).await {
                            Ok(bytes) => bytes,
                            Err(err) => {
                                eprintln!(
                                    "[signal-presage] avatar de grupo falhou ({external_id}): {err}"
                                );
                                None
                            }
                        }
                    }
                }
            })
            .await;
            let bytes = match fetched {
                Ok(Some(bytes)) if !bytes.is_empty() => bytes,
                _ => continue,
            };
            let Some(mime) = sniff_image_mime(&bytes) else {
                continue;
            };
            actor_send_event(
                &event_tx,
                Event::AvatarFetched {
                    generation,
                    external_id,
                    bytes,
                    mime: mime.to_string(),
                },
            );
        }
        shared_with(&shared_task, |s| {
            if s.generation == generation {
                s.avatar_running = false;
                s.avatar_abort = None;
            }
        });
    });
    let abort = handle.abort_handle();
    shared_with(&shared, |s| {
        if s.generation == generation && s.avatar_running {
            s.avatar_abort = Some(abort);
        }
    });
}

async fn actor_resolve_service_id(
    shared: &SharedArc,
    external_id: &str,
    manager: &RegisteredManager,
) -> BridgeResult<ServiceId> {
    let account = actor_account(shared);
    if let Some(pni) = account.as_ref().and_then(|a| a.pni.as_deref()) {
        if pni == external_id {
            if let Some(sid) =
                ServiceId::parse_from_service_id_string(&format!("PNI:{external_id}"))
            {
                return Ok(sid);
            }
        }
    }
    if let Some(sid) = ServiceId::parse_from_service_id_string(external_id) {
        return Ok(sid);
    }
    match manager.store().contacts().await {
        Ok(iter) => {
            for item in iter {
                let Ok(contact) = item else { continue };
                let phone = contact.phone_number.as_ref().and_then(phone_e164);
                if phone.as_deref() == Some(external_id) {
                    return Ok(ServiceId::Aci(Aci::from(contact.uuid)));
                }
                if contact.uuid.to_string() == external_id {
                    return Ok(ServiceId::Aci(Aci::from(contact.uuid)));
                }
            }
        }
        Err(err) => {
            eprintln!(
                "[signal-presage] nao consegui ler contactos para resolver destinatario: {err}"
            );
        }
    }
    // Bridge-store aliases (imported signal-cli contacts) via the sink the
    // main side attached after App construction.
    let sink = shared_with(shared, |s| s.sink.clone());
    if let Some(sink) = sink {
        let store_arc = sink.store();
        let store = store_arc.lock().await;
        for (alias_key, canonical) in store.contact_aliases.iter() {
            if canonical == external_id {
                if let Some(sid) = ServiceId::parse_from_service_id_string(alias_key) {
                    return Ok(sid);
                }
            }
        }
    }
    Err(BridgeError::new(
        format!(
            "destinatario desconhecido na store presage: {external_id} (sem ServiceId; descoberta por numero/CDSI nao esta incluida nesta build)"
        ),
        400,
    ))
}

fn actor_now_u64() -> u64 {
    let ms = now_ms();
    if ms < 0 {
        0
    } else {
        ms as u64
    }
}

async fn actor_build_quote(
    shared: &SharedArc,
    quote: &QuoteRequest,
    manager: &RegisteredManager,
) -> BridgeResult<Quote> {
    let author_sid = actor_resolve_service_id(shared, &quote.author, manager)
        .await
        .map_err(|_| {
            BridgeError::new(
                format!(
                    "autor da citacao desconhecido na store presage: {} (nao consigo fazer reply)",
                    quote.author
                ),
                400,
            )
        })?;
    Ok(Quote {
        id: Some(quote.timestamp.max(0) as u64),
        author_aci: Some(author_sid.service_id_string()),
        text: Some(quote.message_plain.clone()),
        attachments: Vec::new(),
        body_ranges: Vec::new(),
        r#type: None,
        author_aci_binary: Some(author_sid.raw_uuid().as_bytes().to_vec()),
    })
}

async fn actor_send_message(shared: &SharedArc, req: SendRequest) -> BridgeResult<i64> {
    let mut manager = actor_manager_clone(shared)
        .ok_or_else(|| BridgeError::new("Signal ainda nao ligado (presage)", 409))?;
    let ts = actor_now_u64();
    let mut dm = DataMessage {
        body: if req.text_plain.is_empty() {
            None
        } else {
            Some(req.text_plain.clone())
        },
        timestamp: Some(ts),
        body_ranges: styles_to_body_ranges(&req.text_styles),
        ..Default::default()
    };
    if let Some(quote) = &req.quote {
        dm.quote = Some(actor_build_quote(shared, quote, &manager).await?);
    }
    for uri in &req.attachment_data_uris {
        let parsed = parse_attachment_data_uri(uri)?;
        let spec = AttachmentSpec {
            content_type: parsed.mime.clone(),
            length: parsed.bytes.len(),
            file_name: parsed.filename.clone(),
            preview: None,
            voice_note: is_voice_note_mime(&parsed.mime).then_some(true),
            borderless: None,
            width: None,
            height: None,
            caption: None,
            blur_hash: None,
        };
        let uploaded = manager
            .upload_attachment(spec, parsed.bytes)
            .await
            .map_err(|e| presage_failed("upload de anexo presage falhou", &e))?;
        let pointer = uploaded
            .map_err(|e| BridgeError::new(format!("upload de anexo presage falhou: {e}"), 502))?;
        dm.attachments.push(pointer);
    }
    if req.is_group {
        let master_key = group_master_key(&req.external_id)?;
        manager
            .send_message_to_group(&master_key, dm, ts)
            .await
            .map_err(|e| presage_failed("envio para grupo presage falhou", &e))?;
    } else {
        let recipient = actor_resolve_service_id(shared, &req.external_id, &manager).await?;
        manager
            .send_message(recipient, dm, ts)
            .await
            .map_err(|e| presage_failed("envio presage falhou", &e))?;
    }
    Ok(ts as i64)
}

async fn actor_edit_message(shared: &SharedArc, req: EditRequest) -> BridgeResult<()> {
    let mut manager = actor_manager_clone(shared)
        .ok_or_else(|| BridgeError::new("Signal ainda nao ligado (presage)", 409))?;
    let ts = actor_now_u64();
    let mut inner_dm = DataMessage {
        body: if req.text_plain.is_empty() {
            None
        } else {
            Some(req.text_plain.clone())
        },
        timestamp: Some(ts),
        body_ranges: styles_to_body_ranges(&req.text_styles),
        ..Default::default()
    };
    if req.is_group {
        let master_key = group_master_key(&req.external_id)?;
        // presage's send_message_to_group only injects group_v2 into a
        // DataMessage variant, not into EditMessage.data_message;
        // pre-populate it (revision from the local group copy).
        let revision = match manager.store().group(master_key).await {
            Ok(Some(group)) => group.revision,
            _ => 0,
        };
        inner_dm.group_v2 = Some(GroupContextV2 {
            master_key: Some(master_key.to_vec()),
            revision: Some(revision),
            group_change: None,
        });
        let content = EditMessage {
            target_sent_timestamp: Some(req.edit_timestamp.max(0) as u64),
            data_message: Some(inner_dm),
        };
        manager
            .send_message_to_group(&master_key, content, ts)
            .await
            .map_err(|e| presage_failed("edicao em grupo presage falhou", &e))?;
    } else {
        let recipient = actor_resolve_service_id(shared, &req.external_id, &manager).await?;
        let content = EditMessage {
            target_sent_timestamp: Some(req.edit_timestamp.max(0) as u64),
            data_message: Some(inner_dm),
        };
        manager
            .send_message(recipient, content, ts)
            .await
            .map_err(|e| presage_failed("edicao presage falhou", &e))?;
    }
    Ok(())
}

async fn actor_delete_message(shared: &SharedArc, req: DeleteRequest) -> BridgeResult<()> {
    let mut manager = actor_manager_clone(shared)
        .ok_or_else(|| BridgeError::new("Signal ainda nao ligado (presage)", 409))?;
    let ts = actor_now_u64();
    let dm = DataMessage {
        timestamp: Some(ts),
        delete: Some(Delete {
            target_sent_timestamp: Some(req.target_timestamp.max(0) as u64),
        }),
        ..Default::default()
    };
    if req.is_group {
        let master_key = group_master_key(&req.external_id)?;
        manager
            .send_message_to_group(&master_key, dm, ts)
            .await
            .map_err(|e| presage_failed("apagamento em grupo presage falhou", &e))?;
    } else {
        let recipient = actor_resolve_service_id(shared, &req.external_id, &manager).await?;
        manager
            .send_message(recipient, dm, ts)
            .await
            .map_err(|e| presage_failed("apagamento presage falhou", &e))?;
    }
    Ok(())
}

async fn actor_react(shared: &SharedArc, req: ReactRequest) -> BridgeResult<()> {
    let mut manager = actor_manager_clone(shared)
        .ok_or_else(|| BridgeError::new("Signal ainda nao ligado (presage)", 409))?;
    let ts = actor_now_u64();
    let author_sid = actor_resolve_service_id(shared, &req.target_author, &manager)
        .await
        .map_err(|_| {
            BridgeError::new(
                format!(
                    "autor da mensagem alvo desconhecido na store presage: {}",
                    req.target_author
                ),
                400,
            )
        })?;
    let removal = req.emoji.is_empty();
    let dm = DataMessage {
        timestamp: Some(ts),
        reaction: Some(Reaction {
            emoji: if removal {
                None
            } else {
                Some(req.emoji.clone())
            },
            remove: removal.then_some(true),
            target_author_aci: Some(author_sid.service_id_string()),
            target_sent_timestamp: Some(req.target_timestamp.max(0) as u64),
            target_author_aci_binary: Some(author_sid.raw_uuid().as_bytes().to_vec()),
        }),
        ..Default::default()
    };
    if req.is_group {
        let master_key = group_master_key(&req.external_id)?;
        manager
            .send_message_to_group(&master_key, dm, ts)
            .await
            .map_err(|e| presage_failed("reacao em grupo presage falhou", &e))?;
    } else {
        let recipient = actor_resolve_service_id(shared, &req.external_id, &manager).await?;
        manager
            .send_message(recipient, dm, ts)
            .await
            .map_err(|e| presage_failed("reacao presage falhou", &e))?;
    }
    Ok(())
}

async fn actor_typing(shared: &SharedArc, req: TypingRequest) -> BridgeResult<()> {
    // Real send attempted via the generic ContentBody path (no presage
    // helper exists). UNVERIFIED on device: presage hardcodes
    // online_only=false, so typing may be queued as a normal message.
    let mut manager = actor_manager_clone(shared)
        .ok_or_else(|| BridgeError::new("Signal ainda nao ligado (presage)", 409))?;
    let ts = actor_now_u64();
    let group_master = if req.is_group {
        Some(group_master_key(&req.external_id)?)
    } else {
        None
    };
    let msg = TypingMessage {
        timestamp: Some(ts),
        action: Some(
            if req.stop {
                TypingAction::Stopped
            } else {
                TypingAction::Started
            }
            .into(),
        ),
        group_id: group_master.as_ref().map(|k| k.to_vec()),
    };
    if let Some(master_key) = &group_master {
        manager
            .send_message_to_group(master_key, msg, ts)
            .await
            .map_err(|e| presage_failed("typing em grupo presage falhou", &e))?;
    } else {
        let recipient = actor_resolve_service_id(shared, &req.external_id, &manager).await?;
        manager
            .send_message(recipient, msg, ts)
            .await
            .map_err(|e| presage_failed("typing presage falhou", &e))?;
    }
    Ok(())
}

async fn actor_read_receipts(shared: &SharedArc, groups: Vec<ReadGroup>) -> BridgeResult<()> {
    // Attempted via the generic ContentBody path (no public presage
    // helper; spike PARTIAL). UNVERIFIED on device. Per-author failures
    // are logged and skipped (fire-and-forget protocol semantics).
    let mut manager = match actor_manager_clone(shared) {
        Some(m) => m,
        None => return Ok(()),
    };
    for group in groups {
        let timestamps: Vec<u64> = group
            .timestamps
            .iter()
            .filter(|t| **t > 0)
            .map(|t| *t as u64)
            .collect();
        if timestamps.is_empty() {
            continue;
        }
        let author_sid = match actor_resolve_service_id(shared, &group.author, &manager).await {
            Ok(sid) => sid,
            Err(err) => {
                eprintln!(
                    "[signal-presage] GAP read receipt: autor nao resolvido ({}): {}",
                    group.author, err.message
                );
                continue;
            }
        };
        let receipt = ReceiptMessage {
            r#type: Some(ReceiptType::Read.into()),
            timestamp: timestamps,
        };
        let ts = actor_now_u64();
        if let Err(err) = manager.send_message(author_sid, receipt, ts).await {
            eprintln!(
                "[signal-presage] GAP read receipt para {}: {err}",
                group.author
            );
        }
    }
    Ok(())
}

async fn actor_get_media(
    shared: &SharedArc,
    pointer: AttachmentPointer,
) -> BridgeResult<Option<MediaBytes>> {
    let Some(manager) = actor_manager_clone(shared) else {
        return Ok(None);
    };
    let bytes = manager
        .get_attachment(&pointer)
        .await
        .map_err(|e| presage_failed("download de anexo presage falhou", &e))?;
    Ok(Some(MediaBytes {
        buffer: bytes,
        content_type: pointer
            .content_type
            .clone()
            .unwrap_or_else(|| "application/octet-stream".to_string()),
        filename: pointer.file_name.clone(),
    }))
}

async fn actor_logout(shared: &SharedArc, presage_path: &std::path::Path, generation: u64) -> bool {
    let (link_abort, receive_abort, avatar_abort, profile_abort, store_handle) =
        shared_with(shared, |s| {
            s.generation = generation;
            s.manager = None;
            s.account = None;
            s.link_in_progress = false;
            s.avatar_running = false;
            (
                s.link_abort.take(),
                s.receive_abort.take(),
                s.avatar_abort.take(),
                s.profile_abort.take(),
                s.store_handle.take(),
            )
        });
    if let Some(handle) = link_abort {
        handle.abort();
    }
    if let Some(handle) = receive_abort {
        handle.abort();
    }
    if let Some(handle) = avatar_abort {
        handle.abort();
    }
    if let Some(handle) = profile_abort {
        handle.abort();
    }
    if let Some(store) = store_handle {
        let _ = store.close().await;
    }
    // Retry briefly: aborted tasks may still hold pool connections for a
    // moment on Windows.
    for attempt in 0..20 {
        if delete_presage_files(presage_path) {
            return true;
        }
        if attempt < 19 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    false
}

async fn actor_main(
    shared: SharedArc,
    presage_path: PathBuf,
    mut cmd_rx: mpsc::UnboundedReceiver<Command>,
    event_tx: EventTx,
    init_tx: oneshot::Sender<()>,
) {
    // ---- init: open store, load registered manager if present ----
    let mut init_account: Option<AccountPortable> = None;
    let mut init_error: Option<String> = None;
    if let Err(err) = std::fs::create_dir_all(
        presage_path
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from(".")),
    ) {
        init_error = Some(format!("nao consegui criar a sessao: {err}"));
    } else {
        match actor_ensure_store(&shared, &presage_path).await {
            Ok(store) => {
                let loaded: Result<RegisteredManager, PresageError> =
                    Manager::load_registered(store).await;
                match loaded {
                    Ok(manager) => {
                        let account = account_from_registration(manager.registration_data());
                        shared_with(&shared, |s| {
                            s.manager = Some(manager);
                            s.account = Some(account.clone());
                        });
                        init_account = Some(account);
                        eprintln!("[signal-presage] conta presage carregada da store local");
                    }
                    Err(PresageError::NotYetRegisteredError) => {
                        eprintln!("[signal-presage] sem registo presage; login por QR necessario");
                    }
                    Err(err) => {
                        init_error = Some(err.to_string());
                        eprintln!("[signal-presage] load_registered falhou: {err}");
                    }
                }
            }
            Err(err) => {
                init_error = Some(err);
            }
        }
    }
    if init_account.is_some() {
        actor_spawn_receive(shared.clone(), event_tx.clone());
    }
    actor_send_event(
        &event_tx,
        Event::Initialized {
            account: init_account,
            error: init_error,
        },
    );
    let _ = init_tx.send(());

    // ---- command loop (serialized Manager ops; receive/link/avatar/
    // profile run as concurrent local tasks) ----
    while let Some(cmd) = cmd_rx.recv().await {
        match cmd {
            Command::AttachSink { sink } => {
                shared_with(&shared, |s| s.sink = Some(sink));
            }
            Command::StartLink { generation } => {
                actor_spawn_link(
                    shared.clone(),
                    event_tx.clone(),
                    presage_path.clone(),
                    generation,
                );
            }
            Command::Logout { generation, resp } => {
                let removed = actor_logout(&shared, &presage_path, generation).await;
                let _ = resp.send(removed);
            }
            Command::Ingest {
                broadcast_new,
                generation,
            } => {
                if let Some(manager) = actor_manager_clone(&shared) {
                    actor_ingest_data(&manager, generation, broadcast_new, &event_tx).await;
                }
            }
            Command::FetchOwnProfile { generation } => {
                actor_spawn_own_profile(shared.clone(), event_tx.clone(), generation);
            }
            Command::FetchAvatars {
                candidates,
                generation,
            } => {
                actor_spawn_avatars(shared.clone(), event_tx.clone(), candidates, generation);
            }
            Command::Send { req, resp } => {
                let _ = resp.send(actor_send_message(&shared, req).await);
            }
            Command::Edit { req, resp } => {
                let _ = resp.send(actor_edit_message(&shared, req).await);
            }
            Command::Delete { req, resp } => {
                let _ = resp.send(actor_delete_message(&shared, req).await);
            }
            Command::React { req, resp } => {
                let _ = resp.send(actor_react(&shared, req).await);
            }
            Command::Typing { req, resp } => {
                let _ = resp.send(actor_typing(&shared, req).await);
            }
            Command::ReadReceipts { groups, resp } => {
                let _ = resp.send(actor_read_receipts(&shared, groups).await);
            }
            Command::GetMedia { pointer, resp } => {
                let _ = resp.send(actor_get_media(&shared, pointer).await);
            }
            Command::Shutdown => {
                let (link_abort, receive_abort, avatar_abort, profile_abort) =
                    shared_with(&shared, |s| {
                        (
                            s.link_abort.take(),
                            s.receive_abort.take(),
                            s.avatar_abort.take(),
                            s.profile_abort.take(),
                        )
                    });
                if let Some(handle) = link_abort {
                    handle.abort();
                }
                if let Some(handle) = receive_abort {
                    handle.abort();
                }
                if let Some(handle) = avatar_abort {
                    handle.abort();
                }
                if let Some(handle) = profile_abort {
                    handle.abort();
                }
                break;
            }
        }
    }
}

fn spawn_actor_thread(
    presage_path: PathBuf,
    cmd_rx: mpsc::UnboundedReceiver<Command>,
    event_tx: EventTx,
    init_tx: oneshot::Sender<()>,
) {
    // Presage's debug futures are large (its lib warns clippy::large_futures);
    // the default 2 MiB thread stack overflows polling them. Reserve a
    // generous stack for the actor thread (committed only as used).
    let spawn_result = std::thread::Builder::new()
        .name("presage-actor".to_string())
        .stack_size(64 * 1024 * 1024)
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(err) => {
                    eprintln!("[signal-presage] actor: nao consegui criar runtime: {err}");
                    actor_send_event(
                        &event_tx,
                        Event::Initialized {
                            account: None,
                            error: Some(format!("runtime do actor: {err}")),
                        },
                    );
                    let _ = init_tx.send(());
                    return;
                }
            };
            let shared: SharedArc = Arc::new(StdMutex::new(ActorShared::default()));
            runtime.block_on(async move {
                let local = tokio::task::LocalSet::new();
                local
                    .run_until(actor_main(shared, presage_path, cmd_rx, event_tx, init_tx))
                    .await;
            });
        });
    if let Err(err) = spawn_result {
        eprintln!("[signal-presage] actor: nao consegui arrancar a thread: {err}");
    }
}

// ---------------------------------------------------------------------------
// SignalBackend wrapper
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct PresageBackend {
    inner: Arc<Inner>,
}

impl PresageBackend {
    /// Spawns the presage actor thread and waits (bounded) for it to open
    /// the store under `session_dir` and load any registration. Open/load
    /// failures degrade to `logged_out` with the honest detail in
    /// `authStatus`, so imported bridge history keeps being served; the
    /// actor keeps trying from QR commands.
    pub async fn open(session_dir: PathBuf) -> Self {
        let presage_path = session_dir.join("presage-store.sqlite3");
        let attachments_path = session_dir.join("presage-attachments.json");
        let attachments = load_attachments_file(&attachments_path);
        let inner = Arc::new(Inner {
            session_dir,
            presage_path: presage_path.clone(),
            attachments_path,
            state: StdMutex::new(State::default()),
            sink: StdMutex::new(None),
            cmd_tx: StdMutex::new(None),
            forwarder: StdMutex::new(None),
            attachments: StdMutex::new(attachments),
        });

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<Command>();
        let (event_tx, mut event_rx) = mpsc::unbounded_channel::<Event>();
        let (init_tx, init_rx) = oneshot::channel::<()>();

        {
            let mut slot = inner.cmd_tx.lock().unwrap_or_else(|e| e.into_inner());
            *slot = Some(cmd_tx);
        }

        // Forwarder: actor events -> main-side state/store application.
        let forwarder_inner = Arc::clone(&inner);
        let forwarder_handle = tokio::spawn(async move {
            while let Some(event) = event_rx.recv().await {
                forwarder_inner.handle_actor_event(event).await;
            }
        });
        {
            let mut slot = inner.forwarder.lock().unwrap_or_else(|e| e.into_inner());
            *slot = Some(forwarder_handle);
        }

        spawn_actor_thread(presage_path, cmd_rx, event_tx, init_tx);

        match tokio::time::timeout(Duration::from_secs(15), init_rx).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                eprintln!("[signal-presage] actor terminou durante o arranque");
                inner.with_state(|s| {
                    s.initialized = true;
                    s.auth_state = "logged_out".to_string();
                    s.auth_detail =
                        format!("{LOGGED_OUT_DETAIL} (actor presage terminou no arranque)");
                });
            }
            Err(_) => {
                eprintln!("[signal-presage] timeout (15s) a abrir a store presage no actor");
                inner.with_state(|s| {
                    s.auth_detail =
                        format!("{LOGGED_OUT_DETAIL} (timeout a abrir a store presage)");
                });
            }
        }
        // The init oneshot fires just before the Initialized event is
        // processed by the forwarder; wait (bounded) for the snapshot to
        // reflect it so authStatus right after open() is deterministic.
        for _ in 0..100 {
            if inner.snapshot().initialized {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        Self { inner }
    }

    /// Gives the backend the app's store/broadcast/save handles (also
    /// forwarded to the actor for alias resolution) and starts the initial
    /// contacts/groups ingestion when a registration was loaded. Called by
    /// `main.rs` right after the `App` is built.
    pub async fn attach(&self, sink: BridgeSink) {
        self.inner.attach(sink).await;
    }

    /// Stops actor + forwarder at process exit (deletes nothing).
    pub fn shutdown(&self) {
        self.inner.shutdown_exit();
    }
}

impl SignalBackend for PresageBackend {
    fn is_logged_in(&self) -> bool {
        self.inner.snapshot().manager_present
    }

    fn my_number(&self) -> Option<String> {
        self.inner.snapshot().my_number
    }

    fn my_ids(&self) -> Vec<String> {
        self.inner.snapshot().my_ids
    }

    fn my_name(&self) -> String {
        self.inner
            .snapshot()
            .own_profile_name
            .unwrap_or_else(|| "Eu".to_string())
    }

    fn own_profile_name(&self) -> Option<String> {
        self.inner.snapshot().own_profile_name
    }

    async fn status(&self) -> BridgeResult<crate::backend::AuthStatus> {
        let snap = self.inner.snapshot();
        let state = if snap.manager_present {
            "logged_in".to_string()
        } else {
            snap.auth_state.clone()
        };
        let detail = if snap.manager_present {
            LOGGED_IN_DETAIL.to_string()
        } else {
            snap.auth_detail.clone()
        };
        Ok(crate::backend::AuthStatus {
            state,
            detail,
            account_label: snap.account_label,
        })
    }

    async fn qr(&self) -> BridgeResult<Option<String>> {
        self.inner.qr_impl().await
    }

    async fn logout(&self) -> BridgeResult<()> {
        self.inner.logout_impl().await
    }

    async fn send_message(&self, req: SendRequest) -> BridgeResult<i64> {
        self.inner.send_message_impl(req).await
    }

    async fn edit_message(&self, req: EditRequest) -> BridgeResult<()> {
        self.inner.edit_message_impl(req).await
    }

    async fn delete_message(&self, req: DeleteRequest) -> BridgeResult<()> {
        self.inner.delete_message_impl(req).await
    }

    async fn react(&self, req: ReactRequest) -> BridgeResult<()> {
        self.inner.react_impl(req).await
    }

    async fn typing(&self, req: TypingRequest) -> BridgeResult<()> {
        self.inner.typing_impl(req).await
    }

    async fn read_receipts(&self, groups: Vec<ReadGroup>) -> BridgeResult<()> {
        self.inner.read_receipts_impl(groups).await
    }

    async fn get_media(
        &self,
        id: &str,
        context: &crate::backend::MediaContext,
    ) -> BridgeResult<Option<MediaBytes>> {
        self.inner.get_media_impl(id, context).await
    }
}

// Keep TokioMutex referenced for potential future main-side serialization
// points; the actor serializes Manager ops itself now.
#[allow(dead_code)]
type _UnusedSendLock = TokioMutex<()>;

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use presage::libsignal_service::proto::data_message::Quote;
    use presage::libsignal_service::proto::sync_message::Sent;

    fn test_sid(uuid: &str) -> ServiceId {
        ServiceId::parse_from_service_id_string(uuid).expect("service id")
    }

    fn base_content(body: ContentBody, sender: ServiceId) -> Content {
        let ts = chrono::Utc
            .timestamp_millis_opt(1_790_000_001_000)
            .single()
            .expect("ts");
        Content {
            metadata: presage::libsignal_service::content::Metadata {
                sender,
                destination: sender,
                sender_device: 1.try_into().expect("device"),
                pni_verified: None,
                client_timestamp: ts,
                server_timestamp: ts,
                needs_receipt: false,
                unidentified_sender: false,
                was_plaintext: false,
                server_guid: None,
            },
            body,
        }
    }

    fn temp_session(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "strawberry-presage-test-{name}-{}-{}",
            std::process::id(),
            now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn hex_round_trip_and_group_key_reject() {
        let key: Vec<u8> = (0u8..32).collect();
        let encoded = hex_encode(&key);
        assert_eq!(encoded.len(), 64);
        let mut expected = [0u8; 32];
        expected.copy_from_slice(&key);
        assert_eq!(group_master_key(&encoded).expect("key"), expected);
        assert!(group_master_key("not-hex").is_err());
        assert!(group_master_key(&encoded[..62]).is_err());
        assert_eq!(hex_decode("zz"), None);
    }

    #[test]
    fn avatar_media_id_is_djb2_base36() {
        // Vectors computed independently from the JS algorithm (node):
        // h=5381; h=(h*33)^codeUnit >>>0; base36.
        assert_eq!(avatar_media_id("+351910000001"), "avatar-m9bnj4");
        assert_eq!(avatar_media_id(""), "avatar-45h");
        assert_eq!(avatar_media_id("grp1"), "avatar-yix73l");
    }

    #[test]
    fn style_strings_to_body_ranges_utf16() {
        let ranges = styles_to_body_ranges(&[
            "0:8:BOLD".to_string(),
            "11:7:italic".to_string(),
            "bad".to_string(),
            "5:0:BOLD".to_string(),
            "2:3:SPOILER".to_string(),
            "1:2:UNKNOWN".to_string(),
        ]);
        assert_eq!(ranges.len(), 3);
        assert_eq!(ranges[0].start, Some(0));
        assert_eq!(ranges[0].length, Some(8));
        assert_eq!(
            ranges[0].associated_value,
            Some(AssociatedValue::Style(BodyRangeStyle::Bold.into()))
        );
        assert_eq!(ranges[1].length, Some(7));
    }

    #[test]
    fn data_uri_parsing_and_voice_mime() {
        let uri = "data:audio/ogg;filename=nota de voz.ogg;base64,AAEC";
        let parsed = parse_attachment_data_uri(uri).expect("parse");
        assert_eq!(parsed.mime, "audio/ogg");
        assert_eq!(parsed.filename.as_deref(), Some("nota de voz.ogg"));
        assert_eq!(parsed.bytes, vec![0u8, 1, 2]);
        assert!(is_voice_note_mime("audio/ogg"));
        assert!(is_voice_note_mime("audio/mpeg"));
        assert!(is_voice_note_mime("audio/mp4"));
        assert!(!is_voice_note_mime("image/png"));
        assert_eq!(
            parse_attachment_data_uri("no-comma").unwrap_err().status,
            400
        );
    }

    #[test]
    fn data_message_envelope_synthesis() {
        let sender = test_sid("11111111-2222-3333-4444-555555555555");
        let dm = DataMessage {
            body: Some("ola".to_string()),
            timestamp: Some(1_790_000_001_000),
            quote: Some(Quote {
                id: Some(1_790_000_000_000),
                author_aci_binary: Some(
                    test_sid("11111111-2222-3333-4444-555555555555")
                        .raw_uuid()
                        .as_bytes()
                        .to_vec(),
                ),
                text: Some("pergunta".to_string()),
                ..Default::default()
            }),
            body_ranges: vec![BodyRange {
                start: Some(0),
                length: Some(3),
                associated_value: Some(AssociatedValue::Style(BodyRangeStyle::Bold.into())),
            }],
            ..Default::default()
        };
        let content = base_content(ContentBody::DataMessage(dm), sender);
        let hint = ContactHint {
            phone: Some("+351910000001".to_string()),
            name: Some("Ana".to_string()),
        };
        let (envelope, pointers) = content_to_envelope(&content, Some(&hint), None);
        let envelope = envelope.expect("envelope");
        assert_eq!(envelope["sourceNumber"], "+351910000001");
        assert_eq!(
            envelope["sourceUuid"],
            "11111111-2222-3333-4444-555555555555"
        );
        assert_eq!(envelope["sourceName"], "Ana");
        assert_eq!(envelope["dataMessage"]["message"], "ola");
        assert_eq!(envelope["dataMessage"]["quote"]["id"], 1_790_000_000_000u64);
        assert_eq!(envelope["dataMessage"]["bodyRanges"][0]["style"], "BOLD");
        assert!(pointers.is_empty());

        // And it feeds the existing normalize layer unchanged.
        let opts = crate::normalize::NormalizeOpts {
            names: HashMap::from([("+351910000001".to_string(), "Ana".to_string())]),
            groups: HashMap::new(),
            my_number: Some("+351900000000".to_string()),
            my_name: Some("Eu".to_string()),
            aliases: HashMap::from([(
                "11111111-2222-3333-4444-555555555555".to_string(),
                "+351910000001".to_string(),
            )]),
            my_ids: vec!["me-uuid".to_string()],
        };
        let norm = normalize_envelope(&envelope, &opts).expect("normalized");
        assert_eq!(norm.external_id, "+351910000001");
        // BOLD 0:3 synthesis round-trips through normalize as markers.
        assert_eq!(norm.message.text, "**ola**");
        assert_eq!(norm.message.reply_to.expect("reply").text, "pergunta");
    }

    #[test]
    fn sync_sent_envelope_is_flattened() {
        let me = test_sid("99999999-8888-7777-6666-555555555555");
        let dest = test_sid("11111111-2222-3333-4444-555555555555");
        let sent = Sent {
            destination_service_id: Some(dest.service_id_string()),
            timestamp: Some(1_790_000_003_000),
            message: Some(DataMessage {
                body: Some("do telemovel".to_string()),
                timestamp: Some(1_790_000_003_000),
                ..Default::default()
            }),
            ..Default::default()
        };
        let sync = presage::libsignal_service::proto::SyncMessage {
            content: Some(SyncContent::Sent(sent)),
            ..Default::default()
        };
        let content = base_content(ContentBody::SynchronizeMessage(sync), me);
        let dest_hint = ContactHint {
            phone: Some("+351910000001".to_string()),
            name: None,
        };
        let (envelope, _) = content_to_envelope(&content, None, Some(&dest_hint));
        let envelope = envelope.expect("envelope");
        let sent_message = &envelope["syncMessage"]["sentMessage"];
        assert_eq!(sent_message["destinationNumber"], "+351910000001");
        assert_eq!(sent_message["message"], "do telemovel");

        let opts = crate::normalize::NormalizeOpts {
            names: HashMap::new(),
            groups: HashMap::new(),
            my_number: Some("+351900000000".to_string()),
            my_name: Some("Eu".to_string()),
            aliases: HashMap::new(),
            my_ids: vec!["99999999-8888-7777-6666-555555555555".to_string()],
        };
        let norm = normalize_envelope(&envelope, &opts).expect("normalized");
        assert!(norm.is_outgoing);
        assert_eq!(norm.message.side, "out");
        assert_eq!(norm.message.text, "do telemovel");
    }

    #[test]
    fn typing_and_receipt_synthesis() {
        let sender = test_sid("11111111-2222-3333-4444-555555555555");
        let typing = base_content(
            ContentBody::TypingMessage(TypingMessage {
                timestamp: Some(42),
                action: Some(TypingAction::Started.into()),
                group_id: None,
            }),
            sender,
        );
        let (env, _) = content_to_envelope(&typing, None, None);
        let env = env.expect("typing envelope");
        let info = typing_of(&env, None, None).expect("typing");
        assert!(info.typing);
        assert_eq!(info.external_id, "11111111-2222-3333-4444-555555555555");

        // SIGNAL1: o START sintetizado acima fica registado no tracker e a
        // primeira mensagem real do mesmo autor/conversa consome-o uma vez.
        let mut tracker = TypingTracker::default();
        let author_key = info
            .author_id
            .clone()
            .unwrap_or_else(|| info.external_id.clone());
        tracker.record(&info.external_id, &author_key, info.typing, 1_000);
        assert!(tracker.take_stop_if_active(&info.external_id, &author_key, 2_000));
        assert!(!tracker.take_stop_if_active(&info.external_id, &author_key, 2_001));

        let receipt = base_content(
            ContentBody::ReceiptMessage(ReceiptMessage {
                r#type: Some(ReceiptType::Read.into()),
                timestamp: vec![1_790_000_003_000],
            }),
            sender,
        );
        let (env, _) = content_to_envelope(&receipt, None, None);
        let env = env.expect("receipt envelope");
        let got = receipt_of(&env).expect("receipt");
        assert_eq!(got.status, "read");
        assert_eq!(got.timestamps, vec![1_790_000_003_000]);
    }

    #[test]
    fn pointer_json_round_trip_and_media_id() {
        let pointer = AttachmentPointer {
            attachment_identifier: Some(AttachmentIdentifier::CdnId(12345)),
            content_type: Some("image/png".to_string()),
            key: Some(vec![1, 2, 3]),
            size: Some(68),
            digest: Some(vec![9, 9, 9]),
            file_name: Some("foto.png".to_string()),
            width: Some(8),
            height: Some(6),
            ..Default::default()
        };
        let json = pointer_to_json(&pointer);
        let back = pointer_from_json(&json).expect("round trip");
        assert_eq!(back, pointer);
        let id = pointer_media_id(&pointer);
        assert!(id.starts_with("presage-cdn-12345-"), "{id}");
        assert_eq!(id, pointer_media_id(&pointer));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn empty_temp_session_is_logged_out() {
        let dir = temp_session("empty");
        let backend = PresageBackend::open(dir.clone()).await;
        assert!(!backend.is_logged_in());
        let status = backend.status().await.expect("status");
        assert_eq!(status.state, "logged_out");
        assert!(status.detail.contains("re-link"), "{}", status.detail);
        // The actor created the presage store file under the session dir.
        assert!(
            dir.join("presage-store.sqlite3").exists(),
            "presage store file should exist after open"
        );
        // Sends fail honestly with the 409 contract (not a fake send).
        let err = backend
            .send_message(crate::backend::SendRequest {
                external_id: "someone".to_string(),
                is_group: false,
                text_plain: "hi".to_string(),
                text_styles: Vec::new(),
                attachment_data_uris: Vec::new(),
                quote: None,
            })
            .await
            .unwrap_err();
        assert_eq!(err.status, 409);
        backend.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn logout_deletes_presage_store_file() {
        // NOT device-tested: exercises the actor logout path (close pool +
        // delete presage sqlite files) without any Signal account.
        let dir = temp_session("logout");
        let backend = PresageBackend::open(dir.clone()).await;
        assert!(dir.join("presage-store.sqlite3").exists());
        // A fake bridge history file must survive logout untouched.
        let bridge_path = dir.join("bridge-store.json");
        std::fs::write(&bridge_path, "{\"version\":1}").expect("seed bridge store");

        backend.logout().await.expect("logout");
        assert!(!backend.is_logged_in());
        assert!(
            !dir.join("presage-store.sqlite3").exists(),
            "presage store deleted on logout"
        );
        assert!(bridge_path.exists(), "bridge-store.json kept on logout");
        let status = backend.status().await.expect("status");
        assert_eq!(status.state, "logged_out");
        assert!(
            status.detail.contains("sessao terminada"),
            "{}",
            status.detail
        );
        backend.shutdown();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
