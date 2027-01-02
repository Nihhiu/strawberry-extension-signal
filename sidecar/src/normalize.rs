//! Port of `common/normalize.mjs` + the Signal-specific `normalize.mjs`.
//!
//! Pure functions over `serde_json::Value`: conversation/message builders,
//! attachment normalization (bytes / `dataBase64` never pass through), and
//! signal-cli envelope normalization (dataMessage / sentMessage /
//! editMessage, quotes, reactions, remote delete, typing, receipts).
//! The UUID<->number alias canonicalization rules are preserved exactly.

use std::collections::HashMap;

use chrono::{DateTime, Local, TimeZone};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::format::signal_styles_to_markers;

pub const PROVIDER_ID: &str = "com.strawberry.signal";
pub const PLATFORM_NAME: &str = "Signal";
pub const CAPABILITIES: &[&str] = &[
    "sendText",
    "media",
    "voiceNotes",
    "reactions",
    "reply",
    "edit",
    "delete",
    "typing",
    "groups",
    "readReceipts",
];

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

// ---------------------------------------------------------------------------
// Small JS-value helpers (?? / Number() / String() semantics where it matters)
// ---------------------------------------------------------------------------

pub fn js_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(i.to_string())
            } else if let Some(u) = n.as_u64() {
                Some(u.to_string())
            } else if let Some(f) = n.as_f64() {
                // JS String(number): integral floats print without ".0".
                if f.fract() == 0.0 && f.abs() < 1e15 {
                    Some((f as i64).to_string())
                } else {
                    Some(f.to_string())
                }
            } else {
                Some(n.to_string())
            }
        }
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

pub fn value_to_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(i)
            } else if let Some(u) = n.as_u64() {
                i64::try_from(u).ok()
            } else {
                n.as_f64().filter(|f| f.is_finite()).map(|f| f as i64)
            }
        }
        Value::String(s) => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .map(|f| f as i64),
        _ => None,
    }
}

pub fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        Value::String(s) => !s.is_empty(),
        _ => true,
    }
}

/// `obj[key]` when present and non-null (JS `??` chain step).
pub fn field<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    v.as_object()
        .and_then(|o| o.get(key))
        .filter(|x| !x.is_null())
}

pub fn field_string(v: &Value, key: &str) -> Option<String> {
    field(v, key).and_then(js_string)
}

pub fn field_i64(v: &Value, key: &str) -> Option<i64> {
    field(v, key).and_then(value_to_i64)
}

/// JS `encodeURIComponent`: unescaped set is A-Z a-z 0-9 - _ . ! ~ * ' ( )
pub fn url_encode_component(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for byte in s.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Labels: tone / initials / times (common/normalize.mjs)
// ---------------------------------------------------------------------------

const TONES: [&str; 5] = ["peach", "berry", "plum", "mint", "sky"];

pub fn tone_for(seed: &str) -> String {
    let mut h: u32 = 0;
    for ch in seed.chars() {
        // JS iterates code points; charCodeAt(0) is the first UTF-16 unit.
        let mut buf = [0u16; 2];
        let units = ch.encode_utf16(&mut buf);
        let unit = units.first().copied().unwrap_or(0) as u32;
        h = h.wrapping_mul(31).wrapping_add(unit);
    }
    TONES[(h % TONES.len() as u32) as usize].to_string()
}

pub fn initials_of(name: &str) -> String {
    initials_of_with_fallback(name, "?")
}

pub fn initials_of_with_fallback(name: &str, fallback: &str) -> String {
    let words: Vec<&str> = name.split_whitespace().collect();
    if words.is_empty() {
        return fallback.to_string();
    }
    if words.len() == 1 {
        return words[0].chars().take(2).collect::<String>().to_uppercase();
    }
    let first = words[0].chars().next().unwrap_or('?');
    let last = words[words.len() - 1].chars().next().unwrap_or('?');
    format!("{first}{last}").to_uppercase()
}

fn local_dt(ts_ms: i64) -> DateTime<Local> {
    DateTime::from_timestamp_millis(ts_ms)
        .map(|d| d.with_timezone(&Local))
        .unwrap_or_else(|| Local.timestamp_millis_opt(0).single().expect("epoch"))
}

pub fn time_label(ts_ms: i64) -> String {
    local_dt(ts_ms).format("%H:%M").to_string()
}

pub fn group_label_for(ts_ms: i64) -> String {
    let d = local_dt(ts_ms).date_naive();
    let today = Local::now().date_naive();
    if d >= today {
        "Today".to_string()
    } else if d >= today - chrono::Duration::days(1) {
        "Yesterday".to_string()
    } else {
        "Earlier".to_string()
    }
}

pub fn last_at_label_for(ts_ms: i64) -> String {
    let group = group_label_for(ts_ms);
    if group == "Today" {
        return time_label(ts_ms);
    }
    if group == "Yesterday" {
        return "Yesterday".to_string();
    }
    let d = local_dt(ts_ms);
    let diff_days = (now_ms() - ts_ms) as f64 / 86_400_000.0;
    if diff_days < 7.0 {
        d.format("%a").to_string()
    } else {
        d.format("%d %b").to_string()
    }
}

// ---------------------------------------------------------------------------
// Conversation / Message shapes
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct ConversationMember {
    pub id: String,
    pub name: String,
    #[serde(rename = "isSelf", skip_serializing_if = "Option::is_none")]
    pub is_self: Option<bool>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Conversation {
    pub id: String,
    #[serde(rename = "providerId")]
    pub provider_id: String,
    #[serde(rename = "externalId")]
    pub external_id: String,
    #[serde(rename = "platformId")]
    pub platform_id: String,
    #[serde(rename = "platformName")]
    pub platform_name: String,
    pub title: String,
    pub initials: String,
    pub tone: String,
    pub subtitle: String,
    pub online: bool,
    pub kind: String,
    pub unread: i64,
    pub priority: bool,
    pub archived: bool,
    #[serde(rename = "groupLabel")]
    pub group_label: String,
    #[serde(rename = "lastPreview")]
    pub last_preview: String,
    #[serde(rename = "lastAtLabel")]
    pub last_at_label: String,
    #[serde(rename = "sortKey")]
    pub sort_key: i64,
    #[serde(rename = "encryptionNote", skip_serializing_if = "Option::is_none")]
    pub encryption_note: Option<String>,
    #[serde(rename = "avatarUrl", skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub members: Option<Vec<ConversationMember>>,
}

pub struct ConversationInput {
    pub provider_id: String,
    pub external_id: String,
    pub platform_id: String,
    pub platform_name: String,
    pub title: String,
    pub subtitle: Option<String>,
    pub kind: String,
    pub online: bool,
    pub unread: i64,
    pub priority: bool,
    pub archived: bool,
    pub ts: i64,
    pub preview: Option<String>,
    pub encryption_note: Option<String>,
    pub avatar_url: Option<String>,
}

pub fn build_conversation(input: ConversationInput) -> Conversation {
    let platform_name = input.platform_name.clone();
    Conversation {
        id: format!("{}:{}", input.provider_id, input.external_id),
        initials: initials_of(&input.title),
        tone: tone_for(&input.external_id),
        subtitle: input.subtitle.unwrap_or_else(|| platform_name.clone()),
        group_label: group_label_for(input.ts),
        last_preview: input.preview.unwrap_or_default(),
        last_at_label: last_at_label_for(input.ts),
        sort_key: input.ts,
        provider_id: input.provider_id,
        external_id: input.external_id,
        platform_id: input.platform_id,
        platform_name,
        title: input.title,
        online: input.online,
        kind: input.kind,
        unread: input.unread,
        priority: input.priority,
        archived: input.archived,
        encryption_note: input.encryption_note,
        avatar_url: input.avatar_url,
        members: None,
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReplyTo {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default)]
    pub author: String,
    #[serde(rename = "authorIsYou", skip_serializing_if = "Option::is_none")]
    pub author_is_you: Option<bool>,
    #[serde(default)]
    pub text: String,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AttachmentRef {
    pub name: String,
    pub meta: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(rename = "mimeType", skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(rename = "sizeBytes", skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<i64>,
    #[serde(rename = "durationMs", skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub width: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub height: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

pub fn format_attachment_meta(content_type: Option<&str>, size_bytes: Option<i64>) -> String {
    let ct = content_type.unwrap_or("ficheiro");
    let kind = ct.rsplit('/').next().unwrap_or("FILE").to_uppercase();
    match size_bytes {
        Some(n) if n != 0 => {
            let kb = (n as f64 / 1024.0).round().max(1.0) as i64;
            format!("{kind} · {kb} KB")
        }
        _ => kind,
    }
}

/// Normalizes a raw attachment from any bridge. `dataBase64` bytes NEVER
/// pass through here (only the explicit dispatch getMedia returns bytes).
pub fn normalize_attachment(a: &Value) -> Option<AttachmentRef> {
    if !a.is_object() {
        return None;
    }
    let name = field_string(a, "name")
        .or_else(|| field_string(a, "fileName"))
        .or_else(|| field_string(a, "filename"))
        .unwrap_or_else(|| "anexo".to_string());
    let mime_type = field_string(a, "mimeType").or_else(|| field_string(a, "contentType"));
    let size_bytes = field_i64(a, "sizeBytes").or_else(|| field_i64(a, "size"));
    let id = field_string(a, "id").or_else(|| field_string(a, "mediaId"));
    let url = field_string(a, "url")
        .filter(|u| !u.is_empty())
        .or_else(|| {
            id.as_ref()
                .map(|id| format!("/media/{}", url_encode_component(id)))
        });
    let meta = field_string(a, "meta")
        .unwrap_or_else(|| format_attachment_meta(mime_type.as_deref(), size_bytes));
    let kind = field_string(a, "kind").or_else(|| {
        mime_type.as_deref().and_then(|m| {
            if m.starts_with("image/") {
                Some("image".to_string())
            } else if m.starts_with("audio/") {
                Some("audio".to_string())
            } else {
                None
            }
        })
    });
    Some(AttachmentRef {
        name,
        meta,
        kind,
        mime_type,
        size_bytes,
        duration_ms: field_i64(a, "durationMs"),
        width: field_i64(a, "width"),
        height: field_i64(a, "height"),
        id,
        url,
        extra: Map::new(),
    })
}

pub fn normalize_attachments(list: Option<&Vec<Value>>) -> Option<Vec<AttachmentRef>> {
    let list = list?;
    let out: Vec<AttachmentRef> = list.iter().filter_map(normalize_attachment).collect();
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

/// Uma versão de mensagem editada (a última é a versão atual, `Message.text`).
/// Espelha `MessageEditVersion` da app (`types.ts`): `{ text, at }`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageEditVersion {
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub at: i64,
}

/// Histórico após uma edição, como na app ao editar localmente: versões
/// anteriores (sem duplicar a atual se já for a última do histórico) + a nova
/// versão. `old_at` é o ts da versão que está prestes a ser substituída
/// (ou `new_at` quando desconhecido); `new_at` é o ts da edição.
pub fn appended_edit_history(
    current: Option<&[MessageEditVersion]>,
    old_text: &str,
    old_at: i64,
    new_text: &str,
    new_at: i64,
) -> Vec<MessageEditVersion> {
    let mut history: Vec<MessageEditVersion> =
        current.map(|h| h.to_vec()).unwrap_or_default();
    // Re-aplicação da mesma edição (replay pós re-sync, em que o texto pode
    // ter recuado para o original) não duplica versões.
    if history.last().is_some_and(|v| v.text == new_text && v.at == new_at) {
        return history;
    }
    if history.last().map(|v| v.text.as_str()) != Some(old_text)
        && !history.iter().any(|v| v.text == old_text && v.at == old_at)
    {
        history.push(MessageEditVersion {
            text: old_text.to_string(),
            at: old_at,
        });
    }
    history.push(MessageEditVersion {
        text: new_text.to_string(),
        at: new_at,
    });
    history
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Message {
    pub id: String,
    #[serde(rename = "conversationId")]
    pub conversation_id: String,
    pub side: String,
    #[serde(rename = "authorName", default)]
    pub author_name: String,
    #[serde(default)]
    pub text: String,
    #[serde(rename = "atLabel", default)]
    pub at_label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub edited: Option<bool>,
    #[serde(
        rename = "editHistory",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub edit_history: Option<Vec<MessageEditVersion>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deleted: Option<bool>,
    #[serde(rename = "replyTo", skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<ReplyTo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reactions: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attachments: Option<Vec<AttachmentRef>>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

pub struct BuildMessageInput {
    pub id: String,
    pub conversation_id: String,
    pub side: String,
    pub author_name: String,
    pub text: String,
    pub ts: Option<i64>,
    pub platform_name: String,
    pub status: Option<String>,
    pub edited: bool,
    pub edit_history: Option<Vec<MessageEditVersion>>,
    pub deleted: bool,
    pub reply_to: Option<Value>,
    pub reactions: Option<Vec<String>>,
    pub attachments: Option<Vec<Value>>,
}

pub fn build_message(input: BuildMessageInput) -> Message {
    let status_word = match input.status.as_deref() {
        Some("sent") => "Sent",
        Some("read") => "Seen",
        _ => "Delivered",
    };
    let ts = input.ts;
    let at_label = if input.side == "out" {
        format!("{} · {status_word}", time_label(ts.unwrap_or(0)))
    } else {
        format!("{} · {}", time_label(ts.unwrap_or(0)), input.platform_name)
    };
    let reply_to = input.reply_to.and_then(|v| {
        if v.is_null() {
            None
        } else {
            serde_json::from_value::<ReplyTo>(v).ok()
        }
    });
    let attachments = normalize_attachments(input.attachments.as_ref());
    Message {
        id: input.id,
        conversation_id: input.conversation_id,
        side: input.side.clone(),
        author_name: input.author_name,
        text: input.text,
        at_label,
        ts,
        status: Some(input.status.unwrap_or_else(|| {
            if input.side == "out" {
                "delivered"
            } else {
                "received"
            }
            .to_string()
        })),
        edited: input.edited.then_some(true),
        edit_history: input.edit_history.filter(|h| !h.is_empty()),
        deleted: input.deleted.then_some(true),
        reply_to,
        reactions: input.reactions.filter(|r| !r.is_empty()),
        attachments,
        extra: Map::new(),
    }
}

// ---------------------------------------------------------------------------
// Signal envelope normalization (normalize.mjs)
// ---------------------------------------------------------------------------

pub fn contact_name(contact: &Value, fallback: Option<&str>) -> String {
    field_string(contact, "name")
        .or_else(|| field_string(contact, "profileName"))
        .or_else(|| field_string(contact, "displayName"))
        .or_else(|| fallback.map(str::to_string))
        .or_else(|| field_string(contact, "number"))
        .or_else(|| field_string(contact, "uuid"))
        .unwrap_or_else(|| "Signal".to_string())
}

pub fn contact_id_of(contact: &Value) -> Option<String> {
    field_string(contact, "number")
        .or_else(|| field_string(contact, "uuid"))
        .or_else(|| field_string(contact, "aci"))
}

pub fn group_name_of(groups: &HashMap<String, Value>, group_id: &str) -> Option<String> {
    let g = groups.get(group_id)?;
    if let Some(s) = g.as_str() {
        return Some(s.to_string());
    }
    field_string(g, "name").or_else(|| field_string(g, "title"))
}

pub fn envelope_of(params: &Value) -> Value {
    if params.is_object() {
        if let Some(env) = field(params, "envelope") {
            if env.is_object() {
                return env.clone();
            }
        }
        if let Some(result) = field(params, "result") {
            if let Some(env) = field(result, "envelope") {
                if env.is_object() {
                    return env.clone();
                }
            }
        }
    }
    params.clone()
}

#[allow(dead_code)] // used by the Wave 3 presage ingestion path
pub fn sync_contacts_of(params: &Value) -> Vec<Value> {
    let env = envelope_of(params);
    field(&env, "syncMessage")
        .and_then(|s| field(s, "contacts"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

#[allow(dead_code)] // used by the Wave 3 presage ingestion path
pub fn sync_groups_of(params: &Value) -> Vec<Value> {
    let env = envelope_of(params);
    field(&env, "syncMessage")
        .and_then(|s| field(s, "groups"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

#[allow(clippy::too_many_arguments)]
pub fn display_name_of(
    id: &str,
    names: &HashMap<String, String>,
    aliases: &HashMap<String, String>,
    my_number: Option<&str>,
    my_ids: &[String],
    my_name: Option<&str>,
) -> String {
    if id.is_empty() {
        return String::new();
    }
    let is_mine = |candidate: &str| -> bool {
        my_number.is_some_and(|n| n == candidate) || my_ids.iter().any(|n| n == candidate)
    };
    if is_mine(id) {
        return my_name.unwrap_or("Eu").to_string();
    }
    let canonical = aliases.get(id).map(String::as_str).unwrap_or(id);
    if is_mine(canonical) {
        return my_name.unwrap_or("Eu").to_string();
    }
    names
        .get(id)
        .or_else(|| names.get(canonical))
        .cloned()
        .unwrap_or_else(|| id.to_string())
}

pub fn is_self_id(
    id: &str,
    aliases: &HashMap<String, String>,
    my_number: Option<&str>,
    my_ids: &[String],
) -> bool {
    if id.is_empty() {
        return false;
    }
    let is_mine = |candidate: &str| -> bool {
        my_number.is_some_and(|n| n == candidate) || my_ids.iter().any(|n| n == candidate)
    };
    let canonical = aliases.get(id).map(String::as_str).unwrap_or(id);
    is_mine(id) || is_mine(canonical)
}

#[derive(Debug, Clone, Default)]
pub struct NormalizeOpts {
    pub names: HashMap<String, String>,
    pub groups: HashMap<String, Value>,
    pub my_number: Option<String>,
    pub my_name: Option<String>,
    pub aliases: HashMap<String, String>,
    pub my_ids: Vec<String>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)] // target_author is part of the ported shape, read by Wave 3
pub struct Reaction {
    pub emoji: String,
    pub target_author: Option<Value>,
    pub target_timestamp: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct EditInfo {
    pub target_timestamp: i64,
    /// Ts do envelope da edição (dataMessage da edição), para `editHistory.at`.
    pub timestamp: i64,
    pub text: String,
    pub attachments: Vec<AttachmentRef>,
}

#[derive(Debug, Clone)]
pub struct NormalizedEnvelope {
    pub external_id: String,
    pub title: String,
    pub is_group: bool,
    pub is_outgoing: bool,
    pub author_id: Option<String>,
    pub author_number: Option<String>,
    pub message: Message,
    pub reaction: Option<Reaction>,
    pub remote_delete: bool,
    pub edit: Option<EditInfo>,
    pub target_timestamp: Option<i64>,
}

pub fn normalize_envelope(params: &Value, opts: &NormalizeOpts) -> Option<NormalizedEnvelope> {
    let env = envelope_of(params);
    let sent = field(&env, "syncMessage")
        .and_then(|s| field(s, "sentMessage"))
        .cloned();
    // Real signal-cli 0.14 edit: content in editMessage.dataMessage, either
    // at envelope level (someone else's edit) or inside sentMessage (my edit
    // from another device). dataMessage.editMessage is a defensive fallback.
    let edit_raw = field(&env, "editMessage")
        .cloned()
        .or_else(|| sent.as_ref().and_then(|s| field(s, "editMessage")).cloned())
        .or_else(|| {
            field(&env, "dataMessage")
                .and_then(|d| field(d, "editMessage"))
                .cloned()
        });
    let edit_data = edit_raw
        .as_ref()
        .and_then(|e| field(e, "dataMessage"))
        .filter(|d| d.is_object())
        .cloned();
    let data = sent
        .clone()
        .or_else(|| field(&env, "dataMessage").cloned())
        .or_else(|| edit_data.clone());
    if data.is_none() && edit_raw.is_none() {
        return None;
    }
    let content_val: Value = edit_data
        .clone()
        .or_else(|| data.clone())
        .unwrap_or(Value::Null);
    let empty = Value::Object(Map::new());
    let content = if content_val.is_null() {
        &empty
    } else {
        &content_val
    };

    let group_id = field(content, "groupInfo")
        .and_then(|g| field_string(g, "groupId"))
        .or_else(|| {
            data.as_ref()
                .and_then(|d| field(d, "groupInfo").and_then(|g| field_string(g, "groupId")))
        })
        .or_else(|| {
            sent.as_ref()
                .and_then(|s| field(s, "groupInfo").and_then(|g| field_string(g, "groupId")))
        });
    let raw_external_id = group_id.clone().or_else(|| {
        if let Some(s) = &sent {
            field_string(s, "destinationNumber")
                .or_else(|| field_string(s, "destinationUuid"))
                .or_else(|| field_string(s, "destination"))
        } else {
            field_string(&env, "sourceNumber")
                .or_else(|| field_string(&env, "sourceUuid"))
                .or_else(|| field_string(&env, "source"))
        }
    });
    let raw_external_id = raw_external_id?;
    // UUID-only DM: canonicalize to the conversation id (number when known).
    let external_id = if group_id.is_some() {
        raw_external_id.clone()
    } else {
        opts.aliases
            .get(&raw_external_id)
            .cloned()
            .unwrap_or(raw_external_id)
    };

    let ts = field_i64(content, "timestamp")
        .or_else(|| data.as_ref().and_then(|d| field_i64(d, "timestamp")))
        .or_else(|| sent.as_ref().and_then(|s| field_i64(s, "timestamp")))
        .or_else(|| field_i64(&env, "timestamp"))
        .unwrap_or_else(now_ms);
    let author_id: Option<String> = if sent.is_some() {
        opts.my_number.clone()
    } else {
        field_string(&env, "sourceNumber")
            .or_else(|| field_string(&env, "sourceUuid"))
            .or_else(|| field_string(&env, "source"))
    };
    let author_name = if sent.is_some() {
        opts.my_name.clone().unwrap_or_else(|| "Eu".to_string())
    } else {
        author_id
            .as_deref()
            .and_then(|id| opts.names.get(id))
            .cloned()
            .or_else(|| field_string(&env, "source").and_then(|src| opts.names.get(&src).cloned()))
            .or_else(|| field_string(&env, "sourceName"))
            .or_else(|| author_id.clone())
            .unwrap_or_else(|| "Signal".to_string())
    };

    let raw_attachments: Vec<Value> = field(content, "attachments")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let attachments: Vec<AttachmentRef> = raw_attachments
        .iter()
        .filter_map(|a| {
            if !a.is_object() {
                return None;
            }
            let mime_type = field_string(a, "contentType").or_else(|| field_string(a, "mimeType"));
            let size_bytes = field_i64(a, "size").or_else(|| field_i64(a, "sizeBytes"));
            let media_id = field_string(a, "id").or_else(|| field_string(a, "mediaId"));
            let name = field_string(a, "fileName")
                .or_else(|| field_string(a, "filename"))
                .or_else(|| field_string(a, "name"))
                .unwrap_or_else(|| "anexo Signal".to_string());
            let kind = match mime_type.as_deref() {
                Some(m) if m.starts_with("image/") => "image",
                Some(m) if m.starts_with("audio/") => "audio",
                Some(m) if m.starts_with("video/") => "video",
                _ => "file",
            }
            .to_string();
            let url = field_string(a, "url")
                .filter(|u| !u.is_empty())
                .or_else(|| {
                    media_id
                        .as_ref()
                        .map(|id| format!("/media/{}", url_encode_component(id)))
                });
            Some(AttachmentRef {
                name,
                meta: format_attachment_meta(mime_type.as_deref(), size_bytes),
                kind: Some(kind),
                mime_type,
                size_bytes,
                duration_ms: field_i64(a, "durationMs"),
                width: field_i64(a, "width"),
                height: field_i64(a, "height"),
                id: media_id,
                url,
                extra: Map::new(),
            })
        })
        .collect();

    let quote = field(content, "quote").cloned();
    // Signal photos arrive with body "" and the caption on the attachment.
    let body = field_string(content, "message").filter(|s| !s.trim().is_empty());
    let caption = raw_attachments
        .iter()
        .find_map(|a| field_string(a, "caption").filter(|s| !s.trim().is_empty()));
    let raw_text: Option<String> = body
        .or(caption)
        .or_else(|| field_string(content, "message"))
        .or_else(|| edit_raw.as_ref().and_then(|e| field_string(e, "message")));
    let text: Option<String> = raw_text.as_ref().map(|t| {
        let styles = field(content, "textStyles")
            .or_else(|| field(content, "bodyRanges"))
            .or_else(|| edit_raw.as_ref().and_then(|e| field(e, "textStyles")))
            .or_else(|| edit_raw.as_ref().and_then(|e| field(e, "bodyRanges")));
        match styles {
            Some(s) => signal_styles_to_markers(t, s),
            None => t.clone(),
        }
    });

    let reaction = field(content, "reaction").map(|r| Reaction {
        emoji: field_string(r, "emoji").unwrap_or_default(),
        target_author: field(r, "targetAuthor").cloned(),
        target_timestamp: field_i64(r, "targetTimestamp"),
    });
    let delete_obj = field(content, "delete").cloned();
    let target_timestamp = delete_obj
        .as_ref()
        .and_then(|d| field_i64(d, "targetTimestamp").or_else(|| field_i64(d, "timestamp")));
    let remote_delete = delete_obj.is_some();

    let edit_target_timestamp = edit_raw.as_ref().and_then(|e| {
        let v = field_i64(e, "targetSentTimestamp").or_else(|| field_i64(e, "timestamp"));
        // JS: Number(...) || null — 0/NaN become null.
        v.filter(|n| *n != 0)
    });
    let edit = edit_target_timestamp.and_then(|target| {
        if text.is_some() || !attachments.is_empty() {
            Some(EditInfo {
                target_timestamp: target,
                timestamp: ts,
                text: text.clone().unwrap_or_default(),
                attachments: attachments.clone(),
            })
        } else {
            None
        }
    });

    if text.is_none()
        && quote.is_none()
        && reaction.is_none()
        && !remote_delete
        && edit.is_none()
        && attachments.is_empty()
    {
        return None;
    }

    let quote_ts = quote.as_ref().and_then(|q| {
        field_i64(q, "id")
            .or_else(|| field_i64(q, "timestamp"))
            .filter(|n| *n != 0)
    });
    let quote_author_id = quote
        .as_ref()
        .and_then(|q| {
            field_string(q, "authorNumber")
                .or_else(|| field_string(q, "authorUuid"))
                .or_else(|| field_string(q, "author"))
        })
        .unwrap_or_default();

    let reply_to_value: Option<Value> = quote.as_ref().map(|q| {
        let mut obj = Map::new();
        if let Some(qts) = quote_ts {
            obj.insert(
                "id".to_string(),
                Value::String(format!("{external_id}:{qts}")),
            );
        }
        obj.insert(
            "author".to_string(),
            Value::String(display_name_of(
                &quote_author_id,
                &opts.names,
                &opts.aliases,
                opts.my_number.as_deref(),
                &opts.my_ids,
                opts.my_name.as_deref(),
            )),
        );
        if is_self_id(
            &quote_author_id,
            &opts.aliases,
            opts.my_number.as_deref(),
            &opts.my_ids,
        ) {
            obj.insert("authorIsYou".to_string(), Value::Bool(true));
        }
        obj.insert(
            "text".to_string(),
            Value::String(field_string(q, "text").unwrap_or_default()),
        );
        Value::Object(obj)
    });

    let attachments_value: Option<Vec<Value>> = if attachments.is_empty() {
        None
    } else {
        Some(
            attachments
                .iter()
                .map(|a| serde_json::to_value(a).unwrap_or(Value::Null))
                .collect(),
        )
    };

    let message = build_message(BuildMessageInput {
        id: format!("{external_id}:{ts}"),
        conversation_id: format!("{PROVIDER_ID}:{external_id}"),
        side: if sent.is_some() { "out" } else { "in" }.to_string(),
        author_name,
        text: text.unwrap_or_default(),
        ts: Some(ts),
        platform_name: PLATFORM_NAME.to_string(),
        status: if sent.is_some() {
            Some("sent".to_string())
        } else {
            None
        },
        edited: false,
        edit_history: None,
        deleted: false,
        reply_to: reply_to_value,
        reactions: None,
        attachments: attachments_value,
    });

    let is_group = group_id.is_some();
    let title = if is_group {
        group_id
            .as_deref()
            .and_then(|gid| group_name_of(&opts.groups, gid))
            .unwrap_or_else(|| "Grupo Signal".to_string())
    } else {
        opts.names
            .get(&external_id)
            .cloned()
            .unwrap_or_else(|| message.author_name.clone())
    };

    Some(NormalizedEnvelope {
        external_id,
        title,
        is_group,
        is_outgoing: sent.is_some(),
        author_number: author_id.clone(),
        author_id,
        message,
        reaction,
        remote_delete,
        edit,
        target_timestamp,
    })
}

#[derive(Debug, Clone)]
pub struct TypingInfo {
    pub external_id: String,
    pub typing: bool,
    pub author_id: Option<String>,
    pub author_name: Option<String>,
}

pub fn typing_of(
    params: &Value,
    aliases: Option<&HashMap<String, String>>,
    names: Option<&HashMap<String, String>>,
) -> Option<TypingInfo> {
    let env = envelope_of(params);
    let typing = field(&env, "typingMessage").cloned().or_else(|| {
        field(&env, "content")
            .and_then(|c| field(c, "typingMessage"))
            .cloned()
    })?;
    let group_id = field_string(&typing, "groupId")
        .or_else(|| field(&env, "groupInfo").and_then(|g| field_string(g, "groupId")));
    let is_group = group_id.is_some();
    let raw_sender = field_string(&env, "sourceNumber")
        .or_else(|| field_string(&env, "sourceUuid"))
        .or_else(|| field_string(&env, "source"));
    let raw_external_id = group_id.clone().or_else(|| raw_sender.clone())?;
    let external_id = if is_group {
        raw_external_id.clone()
    } else {
        aliases
            .and_then(|a| a.get(&raw_external_id).cloned())
            .unwrap_or_else(|| raw_external_id.clone())
    };
    let raw_author = raw_sender.unwrap_or_else(|| raw_external_id.clone());
    let author_id = aliases
        .and_then(|a| a.get(&raw_author).cloned())
        .unwrap_or_else(|| raw_author.clone());
    let author_name = names
        .and_then(|n| n.get(&author_id).cloned())
        .or_else(|| names.and_then(|n| n.get(&raw_author).cloned()))
        .or_else(|| field_string(&env, "sourceName"));
    let action = field_string(&typing, "action")
        .unwrap_or_default()
        .to_uppercase();
    Some(TypingInfo {
        external_id,
        typing: action == "START_TYPING" || action == "START",
        author_id: Some(author_id),
        author_name,
    })
}

/// Alinhado com a expiração do indicador na app (15 s, rearmada a cada START).
pub const TYPING_EXPIRY_MS: i64 = 15_000;

/// Estado recente de typing de entrada, só em memória:
/// `(externalId, authorId) -> expira-em (epoch ms)`, apenas para entradas `true`.
/// Serve para sintetizar um único `typing:false` quando chega uma mensagem real
/// do mesmo autor/conversa, sem emitir STOPs espúrios sem START recente.
#[derive(Debug, Clone, Default)]
pub struct TypingTracker {
    active_until: HashMap<(String, String), i64>,
}

impl TypingTracker {
    pub fn record(&mut self, external_id: &str, author_id: &str, typing: bool, now: i64) {
        self.active_until.retain(|_, expires_at| *expires_at > now);
        let key = (external_id.to_string(), author_id.to_string());
        if typing {
            self.active_until.insert(key, now + TYPING_EXPIRY_MS);
        } else {
            self.active_until.remove(&key);
        }
    }

    /// Remove a entrada e devolve `true` só se havia um START registado e
    /// ainda não expirado; nessa altura deve emitir-se `typing:false` uma vez.
    pub fn take_stop_if_active(&mut self, external_id: &str, author_id: &str, now: i64) -> bool {
        let key = (external_id.to_string(), author_id.to_string());
        match self.active_until.remove(&key) {
            Some(expires_at) => now < expires_at,
            None => false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Receipt {
    pub status: String,
    pub timestamps: Vec<i64>,
    pub source_id: Option<String>,
}

pub fn receipt_of(params: &Value) -> Option<Receipt> {
    let env = envelope_of(params);
    let receipt = field(&env, "receiptMessage")?;
    let type_upper = field_string(receipt, "type").map(|t| t.to_uppercase());
    let is_true = |key: &str| field(receipt, key).is_some_and(truthy);
    let status = if is_true("isRead")
        || is_true("isViewed")
        || type_upper.as_deref() == Some("READ")
        || type_upper.as_deref() == Some("VIEWED")
    {
        "read"
    } else if is_true("isDelivery") || type_upper.as_deref() == Some("DELIVERY") {
        "delivered"
    } else {
        return None;
    };
    let raw: Vec<Value> = match field(receipt, "timestamps") {
        Some(Value::Array(arr)) => arr.clone(),
        _ => field(receipt, "timestamp")
            .map(|t| vec![t.clone()])
            .unwrap_or_default(),
    };
    let timestamps: Vec<i64> = raw
        .iter()
        .filter_map(value_to_i64)
        .filter(|t| *t > 0)
        .collect();
    if timestamps.is_empty() {
        return None;
    }
    Some(Receipt {
        status: status.to_string(),
        timestamps,
        source_id: field_string(&env, "sourceNumber")
            .or_else(|| field_string(&env, "sourceUuid"))
            .or_else(|| field_string(&env, "source")),
    })
}

pub fn sync_receipts_of(params: &Value) -> Vec<Receipt> {
    let env = envelope_of(params);
    let Some(sync) = field(&env, "syncMessage") else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for list_key in ["readMessages", "viewedMessages", "viewed"] {
        let Some(list) = field(sync, list_key).and_then(Value::as_array) else {
            continue;
        };
        for e in list {
            if !e.is_object() {
                continue;
            }
            let ts = field_i64(e, "timestamp")
                .or_else(|| field_i64(e, "ts"))
                .or_else(|| field_i64(e, "sentTimestamp"));
            let Some(ts) = ts.filter(|t| *t > 0) else {
                continue;
            };
            out.push(Receipt {
                status: "read".to_string(),
                timestamps: vec![ts],
                source_id: field_string(e, "senderNumber")
                    .or_else(|| field_string(e, "senderUuid"))
                    .or_else(|| field_string(e, "sender")),
            });
        }
    }
    out
}

/// Extracts a provisioning URI (`sgnl://...` / `tsdevice:...`) from text.
pub fn provisioning_uri_of(text: &str) -> Option<String> {
    let lower = text.to_ascii_lowercase();
    let mut best: Option<(usize, usize)> = None; // (byte idx, prefix len)
    for prefix in ["sgnl://", "tsdevice:"] {
        if let Some(idx) = lower.find(prefix) {
            let candidate = (idx, prefix.len());
            if best.is_none_or(|b| candidate.0 < b.0) {
                best = Some(candidate);
            }
        }
    }
    let (idx, plen) = best?;
    let rest = &text[idx + plen..];
    let end = rest
        .find(|c: char| c.is_whitespace() || c == '"' || c == '\'')
        .unwrap_or(rest.len());
    let matched = &text[idx..idx + plen + end];
    if matched.len() <= plen {
        return None;
    }
    let trimmed = matched.trim_end_matches([',', ']', '}']);
    if trimmed.len() <= plen {
        None
    } else {
        Some(trimmed.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn opts() -> NormalizeOpts {
        let mut names = HashMap::new();
        names.insert("+351910000001".to_string(), "Ana Martins".to_string());
        names.insert("uuid-ana".to_string(), "Ana Martins".to_string());
        let mut aliases = HashMap::new();
        aliases.insert("+351910000001".to_string(), "+351910000001".to_string());
        aliases.insert("uuid-ana".to_string(), "+351910000001".to_string());
        let mut groups = HashMap::new();
        groups.insert(
            "grp1".to_string(),
            json!({"name": "Equipa Signal", "members": []}),
        );
        NormalizeOpts {
            names,
            groups,
            my_number: Some("+351910000099".to_string()),
            my_name: Some("Test User".to_string()),
            aliases,
            my_ids: vec!["fake-aci".to_string(), "+351910000099".to_string()],
        }
    }

    #[test]
    fn dm_incoming() {
        let env = json!({
            "source": "+351910000001", "sourceNumber": "+351910000001", "sourceName": "Ana Martins",
            "timestamp": 1790000001000i64,
            "dataMessage": {"timestamp": 1790000001000i64, "message": "Olá Signal"}
        });
        let n = normalize_envelope(&json!({"envelope": env}), &opts()).expect("dm");
        assert_eq!(n.external_id, "+351910000001");
        assert!(!n.is_group && !n.is_outgoing);
        assert_eq!(n.title, "Ana Martins");
        assert_eq!(n.message.id, "+351910000001:1790000001000");
        assert_eq!(
            n.message.conversation_id,
            "com.strawberry.signal:+351910000001"
        );
        assert_eq!(n.message.side, "in");
        assert_eq!(n.message.status.as_deref(), Some("received"));
        assert!(n.message.at_label.ends_with("· Signal"));
    }

    #[test]
    fn group_message() {
        let env = json!({
            "sourceNumber": "+351910000001", "timestamp": 1790000002000i64,
            "dataMessage": {"timestamp": 1790000002000i64, "message": "No grupo", "groupInfo": {"groupId": "grp1"}}
        });
        let n = normalize_envelope(&env, &opts()).expect("group");
        assert!(n.is_group);
        assert_eq!(n.external_id, "grp1");
        assert_eq!(n.title, "Equipa Signal");
        assert_eq!(n.message.id, "grp1:1790000002000");
    }

    #[test]
    fn sent_message_is_outgoing_self() {
        let env = json!({
            "timestamp": 1790000003000i64,
            "syncMessage": {"sentMessage": {
                "destinationNumber": "+351910000001", "timestamp": 1790000003000i64,
                "message": "mensagem do telemóvel"
            }}
        });
        let n = normalize_envelope(&env, &opts()).expect("sent");
        assert!(n.is_outgoing);
        assert_eq!(n.message.side, "out");
        assert_eq!(n.message.author_name, "Test User");
        assert_eq!(n.message.status.as_deref(), Some("sent"));
        assert!(n.message.at_label.ends_with("· Sent"));
    }

    #[test]
    fn edit_message_envelope_and_sync_forms() {
        let env = json!({
            "sourceNumber": "+351910000001", "timestamp": 1790000007000i64,
            "editMessage": {
                "targetSentTimestamp": 1790000006000i64,
                "dataMessage": {"timestamp": 1790000007000i64, "message": "para editar (editado)"}
            }
        });
        let n = normalize_envelope(&env, &opts()).expect("edit");
        let edit = n.edit.expect("edit info");
        assert_eq!(edit.target_timestamp, 1790000006000i64);
        assert_eq!(edit.text, "para editar (editado)");

        let sync_env = json!({
            "timestamp": 1790000021000i64,
            "syncMessage": {"sentMessage": {
                "destinationNumber": "+351910000001", "timestamp": 1790000021000i64,
                "editMessage": {
                    "targetSentTimestamp": 1790000020000i64,
                    "dataMessage": {"timestamp": 1790000021000i64, "message": "minha (editada)"}
                }
            }}
        });
        let n2 = normalize_envelope(&sync_env, &opts()).expect("sync edit");
        let edit2 = n2.edit.expect("edit");
        assert_eq!(edit2.target_timestamp, 1790000020000i64);
        assert_eq!(edit2.text, "minha (editada)");
    }

    #[test]
    fn reaction_only_and_remote_delete() {
        let env = json!({
            "sourceNumber": "+351910000001", "timestamp": 1790000001500i64,
            "dataMessage": {
                "timestamp": 1790000001500i64,
                "reaction": {"emoji": "❤️", "targetAuthor": "+351910000001", "targetTimestamp": 1790000001000i64}
            }
        });
        let n = normalize_envelope(&env, &opts()).expect("reaction");
        let r = n.reaction.expect("reaction");
        assert_eq!(r.emoji, "❤️");
        assert_eq!(r.target_timestamp, Some(1790000001000i64));
        assert_eq!(n.message.text, "");

        let del = json!({
            "sourceNumber": "+351910000001", "timestamp": 1790000002600i64,
            "dataMessage": {"timestamp": 1790000002600i64, "groupInfo": {"groupId": "grp1"}, "delete": {"targetTimestamp": 1790000002000i64}}
        });
        let n2 = normalize_envelope(&del, &opts()).expect("delete");
        assert!(n2.remote_delete);
        assert_eq!(n2.target_timestamp, Some(1790000002000i64));
    }

    #[test]
    fn quote_number_self_uuid_and_no_text() {
        let mut o = opts();
        o.my_name = None;
        // number author resolves via contacts
        let env = json!({
            "sourceNumber": "+351910000001", "timestamp": 1790000003500i64,
            "dataMessage": {"timestamp": 1790000003500i64, "message": "a responder-te",
                "quote": {"author": "+351910000001", "text": "Olá Signal", "timestamp": 1790000001000i64}}
        });
        let n = normalize_envelope(&env, &o).expect("quote");
        let q = n.message.reply_to.expect("replyTo");
        assert_eq!(q.author, "Ana Martins");
        assert_eq!(q.id.as_deref(), Some("+351910000001:1790000001000"));
        assert_eq!(q.author_is_you, None);
        assert_eq!(q.text, "Olá Signal");

        // self quote -> "Eu" when no my_name (opts2 with my_name None)
        let env_self = json!({
            "sourceNumber": "+351910000001", "timestamp": 1790000003600i64,
            "dataMessage": {"timestamp": 1790000003600i64, "message": "concordo contigo",
                "quote": {"author": "+351910000099", "text": "mensagem do telemóvel", "timestamp": 1790000003000i64}}
        });
        let n2 = normalize_envelope(&env_self, &o).expect("self quote");
        let q2 = n2.message.reply_to.expect("replyTo");
        assert_eq!(q2.author, "Eu");
        assert_eq!(q2.author_is_you, Some(true));

        // uuid-only author resolves through alias to the number's contact name;
        // no quote text stays "" here (the store fills it from the target).
        let env_uuid = json!({
            "sourceNumber": "+351910000001", "timestamp": 1790000004600i64,
            "dataMessage": {"timestamp": 1790000004600i64, "message": "a citar por uuid",
                "quote": {"id": 1790000001000i64, "authorUuid": "uuid-ana", "text": "Olá Signal"}}
        });
        let n3 = normalize_envelope(&env_uuid, &opts()).expect("uuid quote");
        let q3 = n3.message.reply_to.expect("replyTo");
        assert_eq!(q3.author, "Ana Martins");
        assert_eq!(q3.id.as_deref(), Some("+351910000001:1790000001000"));

        let env_notext = json!({
            "sourceNumber": "+351910000001", "timestamp": 1790000004500i64,
            "dataMessage": {"timestamp": 1790000004500i64, "message": "a citar sem texto",
                "quote": {"id": 1790000001000i64, "authorNumber": "+351910000001"}}
        });
        let n4 = normalize_envelope(&env_notext, &opts()).expect("no-text quote");
        assert_eq!(n4.message.reply_to.expect("replyTo").text, "");
    }

    #[test]
    fn attachment_caption_meta_and_url_never_bytes() {
        let env = json!({
            "sourceNumber": "+351910000001", "timestamp": 1790000004000i64,
            "dataMessage": {"timestamp": 1790000004000i64, "message": "",
                "attachments": [
                    {"id": "att-img-1", "fileName": "foto.png", "contentType": "image/png", "size": 68, "width": 8, "height": 6, "caption": "a nossa foto", "dataBase64": "AAAA"},
                    {"id": "att-img-2", "filename": "segunda.jpg", "contentType": "image/jpeg", "size": 100}
                ]}
        });
        let n = normalize_envelope(&env, &opts()).expect("attachment");
        assert_eq!(
            n.message.text, "a nossa foto",
            "caption wins over empty body"
        );
        let atts = n.message.attachments.expect("attachments");
        assert_eq!(atts.len(), 2);
        let a0 = &atts[0];
        assert_eq!(a0.name, "foto.png");
        assert_eq!(a0.kind.as_deref(), Some("image"));
        assert_eq!(a0.mime_type.as_deref(), Some("image/png"));
        assert_eq!(a0.url.as_deref(), Some("/media/att-img-1"));
        assert_eq!(a0.width, Some(8));
        assert_eq!(a0.meta, "PNG · 1 KB");
        let serialized = serde_json::to_string(&a0).unwrap();
        assert!(
            !serialized.contains("dataBase64"),
            "bytes never leak: {serialized}"
        );
        assert!(!serialized.contains("AAAA"));
    }

    #[test]
    fn normalize_attachment_shape_and_meta() {
        let a = normalize_attachment(&json!({
            "id": 42, "contentType": "audio/ogg", "size": 2048, "dataBase64": "zzz"
        }))
        .expect("att");
        assert_eq!(a.id.as_deref(), Some("42"));
        assert_eq!(a.kind.as_deref(), Some("audio"));
        assert_eq!(a.url.as_deref(), Some("/media/42"));
        assert_eq!(a.meta, "OGG · 2 KB");
        assert_eq!(format_attachment_meta(None, None), "FICHEIRO");
        assert_eq!(
            format_attachment_meta(Some("application/pdf"), Some(1024)),
            "PDF · 1 KB"
        );
    }

    #[test]
    fn typing_dm_group_stop_and_uuid_canonicalization() {
        let mut aliases = HashMap::new();
        aliases.insert("uuid-ana".to_string(), "+351910000001".to_string());
        let mut names = HashMap::new();
        names.insert("+351910000001".to_string(), "Ana Martins".to_string());

        let dm = json!({"sourceNumber": "+351910000001", "timestamp": 1,
            "typingMessage": {"action": "START_TYPING"}});
        let t = typing_of(&dm, Some(&aliases), Some(&names)).expect("typing dm");
        assert_eq!(t.external_id, "+351910000001");
        assert!(t.typing);
        assert_eq!(t.author_name.as_deref(), Some("Ana Martins"));

        let uuid_only = json!({"sourceUuid": "uuid-ana", "timestamp": 2,
            "typingMessage": {"action": "START_TYPING"}});
        let t2 = typing_of(&uuid_only, Some(&aliases), Some(&names)).expect("typing uuid");
        assert_eq!(
            t2.external_id, "+351910000001",
            "uuid canonicalized to number"
        );
        assert_eq!(t2.author_id.as_deref(), Some("+351910000001"));

        let group = json!({"sourceNumber": "+351910000001", "timestamp": 3,
            "typingMessage": {"action": "START_TYPING", "groupId": "grp1"}});
        let t3 = typing_of(&group, Some(&aliases), Some(&names)).expect("typing group");
        assert_eq!(t3.external_id, "grp1");
        assert_eq!(t3.author_id.as_deref(), Some("+351910000001"));

        let stop = json!({"sourceNumber": "+351910000001", "timestamp": 4,
            "typingMessage": {"action": "STOP_TYPING"}});
        assert!(
            !typing_of(&stop, Some(&aliases), Some(&names))
                .expect("stop")
                .typing
        );

        assert!(typing_of(&json!({"foo": 1}), None, None).is_none());

        // Tracker SIGNAL1: START recente -> uma mensagem real sintetiza STOP
        // uma única vez; sem START (ou já expirado/STOP explícito) nada.
        let mut tracker = TypingTracker::default();
        assert!(
            !tracker.take_stop_if_active("+351910000001", "+351910000001", 1_000),
            "sem START registado não há STOP sintético"
        );
        tracker.record("+351910000001", "+351910000001", true, 1_000);
        assert!(
            tracker.take_stop_if_active("+351910000001", "+351910000001", 2_000),
            "START recente: a mensagem real sintetiza typing:false"
        );
        assert!(
            !tracker.take_stop_if_active("+351910000001", "+351910000001", 2_001),
            "o STOP sintético emite-se uma só vez"
        );
        tracker.record("grp1", "+351910000001", true, 1_000);
        assert!(
            !tracker.take_stop_if_active("grp1", "+351910000002", 2_000),
            "outro autor na mesma conversa não limpa o typing alheio"
        );
        assert!(
            !tracker.take_stop_if_active("grp1", "+351910000001", 1_000 + TYPING_EXPIRY_MS),
            "START expirado não gera STOP espúrio"
        );
        tracker.record("+351910000001", "+351910000001", true, 1_000);
        tracker.record("+351910000001", "+351910000001", false, 2_000);
        assert!(
            !tracker.take_stop_if_active("+351910000001", "+351910000001", 2_001),
            "STOP explícito limpa o registo"
        );
    }

    #[test]
    fn receipts_and_sync_receipts() {
        let read = json!({"sourceNumber": "+351910000001",
            "receiptMessage": {"when": 1, "isRead": true, "timestamps": [1790000003000i64]}});
        let r = receipt_of(&read).expect("receipt");
        assert_eq!(r.status, "read");
        assert_eq!(r.timestamps, vec![1790000003000i64]);

        let delivery = json!({"sourceNumber": "+351910000001",
            "receiptMessage": {"isDelivery": true, "timestamps": [1, 0, -5, 2]}});
        let r2 = receipt_of(&delivery).expect("delivery");
        assert_eq!(r2.status, "delivered");
        assert_eq!(r2.timestamps, vec![1, 2]);

        let sync = json!({"syncMessage": {"readMessages": [
            {"senderNumber": "+351910000001", "timestamp": 1790000008000i64}]}});
        let rs = sync_receipts_of(&sync);
        assert_eq!(rs.len(), 1);
        assert_eq!(rs[0].status, "read");
        assert_eq!(rs[0].timestamps, vec![1790000008000i64]);
    }

    #[test]
    fn tone_initials_and_labels() {
        // toneFor: hash*31 over UTF-16 units, % 5.
        assert_eq!(tone_for("+351910000001"), {
            let mut h: u32 = 0;
            for u in "+351910000001".encode_utf16() {
                h = h.wrapping_mul(31).wrapping_add(u as u32);
            }
            ["peach", "berry", "plum", "mint", "sky"][(h % 5) as usize].to_string()
        });
        assert_eq!(initials_of("Ana Martins"), "AM");
        assert_eq!(initials_of("Ana"), "AN");
        assert_eq!(initials_of(""), "?");
        assert_eq!(initials_of("  Bruno   Profile "), "BP");
        // group/lastAt labels for a fixed recent past ts (relative logic).
        let now = now_ms();
        assert_eq!(group_label_for(now), "Today");
        assert_eq!(last_at_label_for(now), time_label(now));
        assert!(matches!(group_label_for(0).as_str(), "Earlier"));
    }

    #[test]
    fn edit_history_appended_and_serde_shape() {
        // SIGNAL2: snapshot da versão antiga + nova, e edições seguintes sem
        // duplicar a versão que já era a atual.
        let first = appended_edit_history(None, "para editar", 3000, "editado", 7000);
        assert_eq!(
            first,
            vec![
                MessageEditVersion {
                    text: "para editar".to_string(),
                    at: 3000,
                },
                MessageEditVersion {
                    text: "editado".to_string(),
                    at: 7000,
                },
            ]
        );
        // Replay da mesma edição (texto recuou ao original no re-sync):
        // histórico idêntico, sem duplicar a versão antiga nem a nova.
        let replay = appended_edit_history(Some(&first), "para editar", 3000, "editado", 7000);
        assert_eq!(replay, first);
        let second = appended_edit_history(Some(&first), "editado", 7000, "editado 2", 8000);
        assert_eq!(second.len(), 3, "sem duplicar a versão atual anterior");
        assert_eq!(second[1].text, "editado");
        assert_eq!(second[2].at, 8000);

        // Wire: `editHistory` como na app; sem histórico, campo omitido.
        let mut m = build_message(BuildMessageInput {
            id: "x:1".into(),
            conversation_id: "com.strawberry.signal:x".into(),
            side: "in".into(),
            author_name: "Ana".into(),
            text: "editado".into(),
            ts: Some(3000),
            platform_name: "Signal".into(),
            status: None,
            edited: true,
            edit_history: Some(first.clone()),
            deleted: false,
            reply_to: None,
            reactions: None,
            attachments: None,
        });
        let v = serde_json::to_value(&m).expect("message json");
        assert_eq!(v["editHistory"][0]["text"], "para editar");
        assert_eq!(v["editHistory"][0]["at"], 3000);
        assert_eq!(v["editHistory"][1]["text"], "editado");
        assert_eq!(v["editHistory"][1]["at"], 7000);
        m.edit_history = None;
        let v = serde_json::to_value(&m).expect("message json");
        assert!(v.get("editHistory").is_none(), "sem histórico, sem campo");

        // Stores antigos com editHistory desserializam para o campo tipado.
        let back: Message = serde_json::from_value(json!({
            "id": "x:1", "conversationId": "com.strawberry.signal:x", "side": "in",
            "authorName": "Ana", "text": "editado", "atLabel": "",
            "editHistory": [{"text": "para editar", "at": 3000}]
        }))
        .expect("message from json");
        assert_eq!(back.edit_history, Some(vec![MessageEditVersion {
            text: "para editar".to_string(),
            at: 3000,
        }]));
    }

    #[test]
    fn build_message_and_conversation_shapes() {
        let m = build_message(BuildMessageInput {
            id: "x:1".into(),
            conversation_id: "com.strawberry.signal:x".into(),
            side: "in".into(),
            author_name: "Ana".into(),
            text: "hi".into(),
            ts: Some(1790000001000i64),
            platform_name: "Signal".into(),
            status: None,
            edited: false,
            edit_history: None,
            deleted: false,
            reply_to: None,
            reactions: None,
            attachments: None,
        });
        assert_eq!(m.status.as_deref(), Some("received"));
        assert!(m.at_label.ends_with("· Signal"));
        let out = build_message(BuildMessageInput {
            side: "out".into(),
            status: Some("read".into()),
            ..BuildMessageInput {
                id: "x:2".into(),
                conversation_id: "com.strawberry.signal:x".into(),
                side: "out".into(),
                author_name: "Eu".into(),
                text: "hi".into(),
                ts: Some(1790000001000i64),
                platform_name: "Signal".into(),
                status: None,
                edited: false,
                edit_history: None,
                deleted: false,
                reply_to: None,
                reactions: None,
                attachments: None,
            }
        });
        assert!(out.at_label.ends_with("· Seen"));

        let c = build_conversation(ConversationInput {
            provider_id: PROVIDER_ID.into(),
            external_id: "+351910000001".into(),
            platform_id: "signal".into(),
            platform_name: "Signal".into(),
            title: "Ana Martins".into(),
            subtitle: None,
            kind: "dm".into(),
            online: false,
            unread: 2,
            priority: false,
            archived: false,
            ts: 1790000001000i64,
            preview: Some("Olá".into()),
            encryption_note: Some("E2EE Signal".into()),
            avatar_url: None,
        });
        assert_eq!(c.id, "com.strawberry.signal:+351910000001");
        assert_eq!(c.initials, "AM");
        assert_eq!(c.subtitle, "Signal");
        assert_eq!(c.last_preview, "Olá");
        assert_eq!(c.sort_key, 1790000001000i64);
        assert!(c.avatar_url.is_none());
        let v = serde_json::to_value(&c).unwrap();
        assert!(
            v.get("avatarUrl").is_none(),
            "avatarUrl omitted when absent"
        );
        assert_eq!(v["encryptionNote"], "E2EE Signal");
    }

    #[test]
    fn provisioning_uri_extraction() {
        assert_eq!(
            provisioning_uri_of("open sgnl://linkdevice?uuid=abc&pub_key=x tail").as_deref(),
            Some("sgnl://linkdevice?uuid=abc&pub_key=x")
        );
        assert_eq!(
            provisioning_uri_of("{\"uri\":\"tsdevice:abc123\"}").as_deref(),
            Some("tsdevice:abc123")
        );
        assert_eq!(provisioning_uri_of("no uri here"), None);
    }

    #[test]
    fn envelope_of_wrappers() {
        let wrapped = json!({"subscription": 1, "result": {"envelope": {"a": 1}}});
        assert_eq!(envelope_of(&wrapped), json!({"a": 1}));
        assert_eq!(envelope_of(&json!({"envelope": {"b": 2}})), json!({"b": 2}));
        // typing/receipt-only envelopes normalize to None
        let typing = json!({"sourceNumber": "+1", "typingMessage": {"action": "START_TYPING"}});
        assert!(normalize_envelope(&typing, &NormalizeOpts::default()).is_none());
    }
}
