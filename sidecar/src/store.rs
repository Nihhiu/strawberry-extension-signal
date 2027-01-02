//! `bridge-store.json` v1 persistence + in-memory bridge state.
//!
//! Format-compatible with the Node bridge (same keys):
//! `{version:1, contacts, contactAliases, groups:{id:{name,members}},
//! chats:{title,isGroup,unread,ts,preview,avatarUrl?}, messagesByConv,
//! records:{id:{externalId,signalTs,authorId,authorNumber,authorName}},
//! hiddenByConv:{id:[messageIds]}, avatarUrls}`.
//!
//! Insertion order is preserved (Vec-backed maps) because JS `Map`
//! iteration order matters for record fallback search and cap eviction.
//! Caps: 100 messages/conv, 500 hidden ids/conv, 2000 avatar tries.
//! Saves are debounced 250 ms by the app layer (`server.rs`); this module
//! owns the dirty flag and the synchronous `save_now`.

use std::collections::HashMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::backend::{BridgeError, BridgeResult, MediaContext};
use crate::normalize::Receipt;
use crate::normalize::{
    appended_edit_history, build_conversation, contact_id_of, contact_name, display_name_of,
    field_string, is_self_id, js_string, now_ms, Conversation, ConversationInput,
    ConversationMember, Message, NormalizeOpts, NormalizedEnvelope, PLATFORM_NAME, PROVIDER_ID,
};

pub const MAX_MESSAGES_PER_CONV: usize = 100;
pub const MAX_HIDDEN_IDS_PER_CONV: usize = 500;
pub const MAX_AVATAR_TRIED: usize = 2000;
pub const STORE_VERSION: i64 = 1;

pub fn status_rank(status: Option<&str>) -> i32 {
    match status {
        Some("sending") => 0,
        Some("sent") | Some("received") => 1,
        Some("delivered") => 2,
        Some("read") => 3,
        _ => 0, // "failed" and unknown rank 0, like STATUS_RANK[...] ?? 0
    }
}

fn status_word(status: &str) -> &'static str {
    match status {
        "sent" => "Sent",
        "delivered" => "Delivered",
        "read" => "Seen",
        _ => "",
    }
}

fn cap_last<T>(v: &mut Vec<T>, max: usize) {
    if v.len() > max {
        let excess = v.len() - max;
        v.drain(0..excess);
    }
}

/// Insertion-ordered string map (JS `Map` semantics).
#[derive(Debug, Clone, Default)]
pub struct OrderedMap<V> {
    entries: Vec<(String, V)>,
}

impl<V> OrderedMap<V> {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }
    pub fn get(&self, key: &str) -> Option<&V> {
        self.entries.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }
    pub fn get_mut(&mut self, key: &str) -> Option<&mut V> {
        self.entries
            .iter_mut()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v)
    }
    pub fn contains(&self, key: &str) -> bool {
        self.entries.iter().any(|(k, _)| k == key)
    }
    /// JS `Map.set`: replacing an existing key keeps its position.
    pub fn insert(&mut self, key: impl Into<String>, value: V) {
        let key = key.into();
        if let Some(slot) = self.entries.iter_mut().find(|(k, _)| *k == key) {
            slot.1 = value;
        } else {
            self.entries.push((key, value));
        }
    }
    pub fn remove(&mut self, key: &str) {
        self.entries.retain(|(k, _)| k != key);
    }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&String, &V)> {
        self.entries.iter().map(|(k, v)| (k, v))
    }
    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GroupMeta {
    #[serde(default = "default_group_name")]
    pub name: String,
    #[serde(default)]
    pub members: Vec<String>,
}

fn default_group_name() -> String {
    "Grupo Signal".to_string()
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ChatMeta {
    #[serde(default)]
    pub title: String,
    #[serde(rename = "isGroup", default)]
    pub is_group: bool,
    #[serde(default)]
    pub unread: i64,
    #[serde(default)]
    pub ts: i64,
    #[serde(default)]
    pub preview: String,
    #[serde(rename = "avatarUrl", skip_serializing_if = "Option::is_none", default)]
    pub avatar_url: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Record {
    #[serde(rename = "externalId", default)]
    pub external_id: String,
    #[serde(rename = "signalTs", default)]
    pub signal_ts: i64,
    #[serde(rename = "authorId", skip_serializing_if = "Option::is_none", default)]
    pub author_id: Option<String>,
    #[serde(
        rename = "authorNumber",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub author_number: Option<String>,
    #[serde(
        rename = "authorName",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub author_name: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RecordHit {
    pub id: String,
    pub external_id: String,
    pub signal_ts: i64,
    pub author_id: Option<String>,
    pub author_number: Option<String>,
    pub author_name: Option<String>,
    pub message_text: String,
    pub side: String,
}

#[derive(Debug, Default, Clone)]
pub struct FindRecordQuery {
    pub text: Option<String>,
    pub author: Option<String>,
    pub id: Option<String>,
    pub external_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PresentOpts {
    pub my_number: Option<String>,
    pub my_ids: Vec<String>,
    pub my_name: String,
    pub own_profile_name: Option<String>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)] // existed/had_chat drive Wave 3 broadcasts (message.created vs .updated)
pub struct ApplyOutcome {
    pub message: Message,
    pub existed: bool,
    pub had_chat: bool,
    pub hidden: bool,
}

pub struct Store {
    pub session_dir: PathBuf,
    pub contacts: OrderedMap<String>,
    pub contact_aliases: OrderedMap<String>,
    pub groups: OrderedMap<GroupMeta>,
    pub chats: OrderedMap<ChatMeta>,
    pub messages_by_conv: OrderedMap<Vec<Message>>,
    pub records: OrderedMap<Record>,
    pub hidden_by_conv: OrderedMap<Vec<String>>,
    pub avatar_urls: OrderedMap<String>,
    pub avatar_tried: Vec<String>,
    pub dirty: bool,
}

fn object_entries(v: &Value) -> Vec<(String, Value)> {
    match v.as_object() {
        Some(map) => map
            .iter()
            .map(|(k, val)| (k.clone(), val.clone()))
            .collect(),
        None => Vec::new(),
    }
}

impl Store {
    pub fn store_path(&self) -> PathBuf {
        self.session_dir.join("bridge-store.json")
    }

    /// Loads `bridge-store.json` from the session dir (empty store when the
    /// file is missing or unreadable, like the Node `loadStore`).
    pub fn load(session_dir: impl Into<PathBuf>) -> Self {
        let session_dir = session_dir.into();
        let mut store = Self {
            session_dir,
            contacts: OrderedMap::new(),
            contact_aliases: OrderedMap::new(),
            groups: OrderedMap::new(),
            chats: OrderedMap::new(),
            messages_by_conv: OrderedMap::new(),
            records: OrderedMap::new(),
            hidden_by_conv: OrderedMap::new(),
            avatar_urls: OrderedMap::new(),
            avatar_tried: Vec::new(),
            dirty: false,
        };
        store.load_from_disk();
        store
    }

    fn load_from_disk(&mut self) {
        let path = self.store_path();
        let raw = match std::fs::read_to_string(&path) {
            Ok(r) => r,
            Err(_) => return,
        };
        let parsed: Value = match serde_json::from_str(&raw) {
            Ok(v) => v,
            Err(err) => {
                eprintln!("[signal] não consegui ler a store local: {err}");
                return;
            }
        };
        let Some(obj) = parsed.as_object() else {
            return;
        };
        let get = |key: &str| obj.get(key).cloned().unwrap_or(Value::Null);

        for (k, v) in object_entries(&get("contacts")) {
            if let Some(s) = js_string(&v) {
                self.contacts.insert(k, s);
            }
        }
        for (k, v) in object_entries(&get("contactAliases")) {
            if let Some(s) = js_string(&v) {
                self.contact_aliases.insert(k, s);
            }
        }
        for (k, v) in object_entries(&get("groups")) {
            let meta = if let Some(s) = v.as_str() {
                GroupMeta {
                    name: s.to_string(),
                    members: Vec::new(),
                }
            } else {
                let mut meta: GroupMeta = serde_json::from_value(v.clone()).unwrap_or_default();
                if meta.name.is_empty() {
                    meta.name = default_group_name();
                }
                meta.members = v
                    .as_object()
                    .and_then(|o| o.get("members"))
                    .and_then(Value::as_array)
                    .map(|arr| arr.iter().filter_map(js_string).collect())
                    .unwrap_or_default();
                meta
            };
            self.groups.insert(k, meta);
        }
        for (k, v) in object_entries(&get("chats")) {
            if let Ok(chat) = serde_json::from_value::<ChatMeta>(v) {
                self.chats.insert(k, chat);
            }
        }
        for (k, v) in object_entries(&get("messagesByConv")) {
            if let Some(arr) = v.as_array() {
                let msgs: Vec<Message> = arr
                    .iter()
                    .filter_map(|m| serde_json::from_value::<Message>(m.clone()).ok())
                    .collect();
                self.messages_by_conv.insert(k, msgs);
            }
        }
        for (k, v) in object_entries(&get("records")) {
            if let Ok(rec) = serde_json::from_value::<Record>(v) {
                self.records.insert(k, rec);
            }
        }
        for (k, v) in object_entries(&get("hiddenByConv")) {
            if let Some(arr) = v.as_array() {
                let ids: Vec<String> = arr.iter().filter_map(js_string).collect();
                self.hidden_by_conv.insert(k, ids);
            }
        }
        for (k, v) in object_entries(&get("avatarUrls")) {
            if let Some(s) = js_string(&v) {
                self.avatar_urls.insert(k, s);
            }
        }
        // Cap hidden ids (keeps the newest) and drop hidden messages.
        let hidden_keys: Vec<String> = self.hidden_by_conv.iter().map(|(k, _)| k.clone()).collect();
        for ext in hidden_keys {
            if let Some(set) = self.hidden_by_conv.get_mut(&ext) {
                cap_last(set, MAX_HIDDEN_IDS_PER_CONV);
            }
            let hidden_now: Vec<String> =
                self.hidden_by_conv.get(&ext).cloned().unwrap_or_default();
            if let Some(list) = self.messages_by_conv.get_mut(&ext) {
                list.retain(|m| !hidden_now.contains(&m.id));
            }
        }
        self.prune_orphan_records();
    }

    /// Writes the whole store synchronously (v1 exact keys). Returns success.
    pub fn save_now(&mut self) -> bool {
        let mut root = Map::new();
        root.insert("version".to_string(), Value::from(STORE_VERSION));

        let mut contacts = Map::new();
        for (k, v) in self.contacts.iter() {
            contacts.insert(k.clone(), Value::String(v.clone()));
        }
        root.insert("contacts".to_string(), Value::Object(contacts));

        let mut aliases = Map::new();
        for (k, v) in self.contact_aliases.iter() {
            aliases.insert(k.clone(), Value::String(v.clone()));
        }
        // Rebuild in the JS key order: version, contacts, contactAliases, ...
        let mut ordered = Map::new();
        ordered.insert("version".to_string(), root.get("version").cloned().unwrap());
        ordered.insert(
            "contacts".to_string(),
            root.get("contacts").cloned().unwrap(),
        );
        ordered.insert("contactAliases".to_string(), Value::Object(aliases));

        let mut groups = Map::new();
        for (k, v) in self.groups.iter() {
            groups.insert(k.clone(), serde_json::to_value(v).unwrap_or(Value::Null));
        }
        ordered.insert("groups".to_string(), Value::Object(groups));

        let mut chats = Map::new();
        for (k, v) in self.chats.iter() {
            chats.insert(k.clone(), serde_json::to_value(v).unwrap_or(Value::Null));
        }
        ordered.insert("chats".to_string(), Value::Object(chats));

        let mut messages = Map::new();
        for (k, v) in self.messages_by_conv.iter() {
            messages.insert(k.clone(), serde_json::to_value(v).unwrap_or(Value::Null));
        }
        ordered.insert("messagesByConv".to_string(), Value::Object(messages));

        let mut records = Map::new();
        for (k, v) in self.records.iter() {
            records.insert(k.clone(), serde_json::to_value(v).unwrap_or(Value::Null));
        }
        ordered.insert("records".to_string(), Value::Object(records));

        let mut hidden = Map::new();
        for (k, v) in self.hidden_by_conv.iter() {
            hidden.insert(
                k.clone(),
                Value::Array(v.iter().map(|s| Value::String(s.clone())).collect()),
            );
        }
        ordered.insert("hiddenByConv".to_string(), Value::Object(hidden));

        let mut avatars = Map::new();
        for (k, v) in self.avatar_urls.iter() {
            avatars.insert(k.clone(), Value::String(v.clone()));
        }
        ordered.insert("avatarUrls".to_string(), Value::Object(avatars));

        let text = match serde_json::to_string_pretty(&Value::Object(ordered)) {
            Ok(t) => t,
            Err(err) => {
                eprintln!("[signal] não consegui guardar a store local: {err}");
                return false;
            }
        };
        match std::fs::create_dir_all(&self.session_dir)
            .and_then(|()| std::fs::write(self.store_path(), text))
        {
            Ok(()) => {
                self.dirty = false;
                true
            }
            Err(err) => {
                eprintln!("[signal] não consegui guardar a store local: {err}");
                false
            }
        }
    }

    /// Marks the store dirty. The app layer debounces the actual write by
    /// 250 ms (see `server.rs` App::schedule_save).
    pub fn schedule_save(&mut self) {
        self.dirty = true;
    }

    #[allow(dead_code)]
    pub fn clear_all(&mut self) {
        self.contacts.clear();
        self.contact_aliases.clear();
        self.groups.clear();
        self.chats.clear();
        self.messages_by_conv.clear();
        self.records.clear();
        self.hidden_by_conv.clear();
        self.avatar_urls.clear();
        self.avatar_tried.clear();
        self.schedule_save();
    }

    pub fn prune_orphan_records(&mut self) {
        let mut present: Vec<String> = Vec::new();
        for (_, list) in self.messages_by_conv.iter() {
            for m in list {
                present.push(m.id.clone());
            }
        }
        let record_ids: Vec<String> = self.records.iter().map(|(k, _)| k.clone()).collect();
        for id in record_ids {
            if !present.contains(&id) {
                self.records.remove(&id);
            }
        }
    }

    // -- chats / contacts / groups -------------------------------------------

    #[allow(clippy::too_many_arguments)] // mirrors the JS options-object call
    pub fn remember_chat(
        &mut self,
        external_id: &str,
        title: Option<&str>,
        is_group: Option<bool>,
        ts: Option<i64>,
        preview: Option<&str>,
        incoming: bool,
        avatar_url: Option<&str>,
    ) {
        let prev = self.chats.get(external_id).cloned();
        let unread = prev.as_ref().map(|p| p.unread).unwrap_or(0) + if incoming { 1 } else { 0 };
        let chat = ChatMeta {
            title: title
                .map(str::to_string)
                .or_else(|| prev.as_ref().map(|p| p.title.clone()))
                .unwrap_or_else(|| external_id.to_string()),
            is_group: is_group
                .or_else(|| prev.as_ref().map(|p| p.is_group))
                .unwrap_or(false),
            unread,
            ts: ts
                .unwrap_or(0)
                .max(prev.as_ref().map(|p| p.ts).unwrap_or(0)),
            preview: preview
                .map(str::to_string)
                .or_else(|| prev.as_ref().map(|p| p.preview.clone()))
                .unwrap_or_default(),
            avatar_url: avatar_url
                .map(str::to_string)
                .or_else(|| prev.as_ref().and_then(|p| p.avatar_url.clone()))
                .or_else(|| self.avatar_urls.get(external_id).cloned()),
        };
        self.chats.insert(external_id.to_string(), chat);
    }

    /// Registers name + aliases (number/uuid/aci) under the canonical id.
    pub fn remember_contact(&mut self, contact: &Value) -> Option<String> {
        let canonical = contact_id_of(contact)?;
        let name = contact_name(contact, None);
        self.contacts.insert(canonical.clone(), name.clone());
        let ids: Vec<String> = ["number", "uuid", "aci"]
            .iter()
            .filter_map(|k| field_string(contact, k))
            .collect();
        for id in &ids {
            self.contact_aliases.insert(id.clone(), canonical.clone());
        }
        if let Some(chat) = self.chats.get_mut(&canonical) {
            chat.title = name;
        }
        Some(canonical)
    }

    pub fn remember_group(&mut self, g: &Value) -> Option<String> {
        let id = field_string(g, "id").or_else(|| field_string(g, "groupId"))?;
        let prev = self.groups.get(&id).cloned();
        let raw_members = g
            .as_object()
            .and_then(|o| o.get("members").or_else(|| o.get("participants")))
            .and_then(Value::as_array)
            .cloned();
        let members: Vec<String> = match raw_members {
            Some(arr) => arr
                .iter()
                .filter_map(|m| {
                    if let Some(s) = m.as_str() {
                        Some(s.to_string())
                    } else {
                        field_string(m, "number")
                            .or_else(|| field_string(m, "uuid"))
                            .or_else(|| field_string(m, "aci"))
                            .or_else(|| field_string(m, "id"))
                    }
                })
                .collect(),
            None => prev.as_ref().map(|p| p.members.clone()).unwrap_or_default(),
        };
        let name = field_string(g, "name")
            .or_else(|| field_string(g, "title"))
            .or_else(|| prev.as_ref().map(|p| p.name.clone()))
            .unwrap_or_else(default_group_name);
        self.groups.insert(id.clone(), GroupMeta { name, members });
        Some(id)
    }

    pub fn group_members_of(
        &self,
        group_id: &str,
        my_ids: &[String],
        my_name: &str,
    ) -> Vec<ConversationMember> {
        let raw: Vec<String> = self
            .groups
            .get(group_id)
            .map(|g| g.members.clone())
            .unwrap_or_default();
        let mut out: Vec<ConversationMember> = Vec::new();
        let mut seen: Vec<String> = Vec::new();
        for raw_id in &raw {
            let id = self
                .contact_aliases
                .get(raw_id)
                .cloned()
                .unwrap_or_else(|| raw_id.clone());
            if id.is_empty() || seen.contains(&id) {
                continue;
            }
            seen.push(id.clone());
            let is_self = my_ids.iter().any(|m| m == raw_id || m == &id);
            let name = if is_self {
                my_name.to_string()
            } else {
                self.contacts
                    .get(&id)
                    .cloned()
                    .or_else(|| self.contacts.get(raw_id).cloned())
                    .unwrap_or_else(|| id.clone())
            };
            out.push(ConversationMember {
                id,
                name,
                is_self: is_self.then_some(true),
            });
        }
        out
    }

    pub fn alias_of(&self, id: &str) -> Option<String> {
        self.contact_aliases.get(id).cloned()
    }

    fn is_self_identifier(&self, id: &str, my_ids: &[String]) -> bool {
        if id.is_empty() {
            return false;
        }
        let canonical = self
            .contact_aliases
            .get(id)
            .map(String::as_str)
            .unwrap_or(id);
        my_ids.iter().any(|mine| {
            mine == id
                || mine == canonical
                || self.contact_aliases.get(mine).map(String::as_str) == Some(canonical)
        })
    }

    pub fn is_group_external(&self, external_id: &str) -> bool {
        self.chats
            .get(external_id)
            .map(|c| c.is_group)
            .unwrap_or(false)
            || self.groups.contains(external_id)
    }

    pub fn chat_title(&self, external_id: &str) -> Option<String> {
        self.chats.get(external_id).map(|c| c.title.clone())
    }

    // -- snapshot helpers for normalize ---------------------------------------

    pub fn names_map(&self) -> HashMap<String, String> {
        self.contacts
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub fn aliases_map(&self) -> HashMap<String, String> {
        self.contact_aliases
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub fn groups_value_map(&self) -> HashMap<String, Value> {
        self.groups
            .iter()
            .map(|(k, v)| (k.clone(), serde_json::to_value(v).unwrap_or(Value::Null)))
            .collect()
    }

    pub fn normalize_opts(
        &self,
        my_number: Option<String>,
        my_name: Option<String>,
        my_ids: Vec<String>,
    ) -> NormalizeOpts {
        NormalizeOpts {
            names: self.names_map(),
            groups: self.groups_value_map(),
            my_number,
            my_name,
            aliases: self.aliases_map(),
            my_ids,
        }
    }

    // -- message application (server.mjs applyNormalized & friends) ----------

    fn merge_message(existing: &Message, incoming: &Message) -> Message {
        let mut merged = incoming.clone();
        if merged.edited != Some(true) {
            merged.edited = existing.edited;
        }
        // SIGNAL2: re-sync/eco nunca apaga o histórico guardado; com histórico
        // a mensagem conta como editada mesmo que o incoming não o diga.
        let existing_has_history = existing
            .edit_history
            .as_ref()
            .is_some_and(|h| !h.is_empty());
        if existing_has_history {
            merged.edited = Some(true);
            if merged.edit_history.as_ref().is_none_or(|h| h.is_empty()) {
                merged.edit_history = existing.edit_history.clone();
            }
        }
        if merged.deleted != Some(true) {
            merged.deleted = existing.deleted;
        }
        if merged.reply_to.is_none() {
            merged.reply_to = existing.reply_to.clone();
        }
        if merged.reactions.is_none() {
            merged.reactions = existing.reactions.clone();
        }
        if merged.attachments.is_none() {
            merged.attachments = existing.attachments.clone();
        }
        if merged.ts.is_none() {
            merged.ts = existing.ts;
        }
        if merged.at_label.is_empty() {
            merged.at_label = existing.at_label.clone();
        }
        // Re-sync/echo never downgrades status.
        if status_rank(existing.status.as_deref()) > status_rank(merged.status.as_deref()) {
            merged.status = existing.status.clone();
        }
        // Preserve unknown fields from the stored message unless incoming sets them.
        let mut extra = existing.extra.clone();
        for (k, v) in &incoming.extra {
            extra.insert(k.clone(), v.clone());
        }
        merged.extra = extra;
        merged
    }

    pub fn apply_stored_message(
        &mut self,
        external_id: &str,
        title: &str,
        is_group: bool,
        author_id: Option<String>,
        author_number: Option<String>,
        norm_message: Message,
    ) -> ApplyOutcome {
        if self
            .hidden_by_conv
            .get(external_id)
            .is_some_and(|s| s.contains(&norm_message.id))
        {
            return ApplyOutcome {
                message: norm_message,
                existed: false,
                had_chat: self.chats.contains(external_id),
                hidden: true,
            };
        }
        let sort_ts = norm_message
            .id
            .rsplit(':')
            .next()
            .and_then(|s| s.parse::<i64>().ok())
            .filter(|n| *n != 0)
            .unwrap_or_else(|| norm_message.ts.unwrap_or_else(now_ms));
        let had_chat = self.chats.contains(external_id);
        let mut list = self
            .messages_by_conv
            .get(external_id)
            .cloned()
            .unwrap_or_default();
        let existing_idx = list.iter().position(|m| m.id == norm_message.id);
        let (stored, existed) = match existing_idx {
            Some(idx) => {
                let merged = Self::merge_message(&list[idx], &norm_message);
                list[idx] = merged.clone();
                (merged, true)
            }
            None => {
                let stored = norm_message;
                list.push(stored.clone());
                if list.len() > MAX_MESSAGES_PER_CONV {
                    let excess = list.len() - MAX_MESSAGES_PER_CONV;
                    let dropped: Vec<Message> = list.drain(0..excess).collect();
                    for m in dropped {
                        self.records.remove(&m.id);
                    }
                }
                (stored, false)
            }
        };
        self.messages_by_conv.insert(external_id.to_string(), list);
        if !existed {
            let preview = if !stored.text.is_empty() {
                stored.text.clone()
            } else if let Some(atts) = &stored.attachments {
                atts.first()
                    .map(|a| format!("📎 {}", a.name))
                    .unwrap_or_default()
            } else {
                String::new()
            };
            self.remember_chat(
                external_id,
                Some(title),
                Some(is_group),
                Some(sort_ts),
                Some(&preview),
                stored.side == "in",
                None,
            );
        }
        let rec_author_id = author_id.clone().or_else(|| author_number.clone());
        let rec_author_number = author_number.clone().or_else(|| author_id.clone());
        self.records.insert(
            stored.id.clone(),
            Record {
                external_id: external_id.to_string(),
                signal_ts: sort_ts,
                author_id: rec_author_id,
                author_number: rec_author_number,
                author_name: Some(stored.author_name.clone()),
            },
        );
        self.schedule_save();
        ApplyOutcome {
            message: stored,
            existed,
            had_chat,
            hidden: false,
        }
    }

    pub fn apply_normalized(&mut self, norm: &NormalizedEnvelope) -> ApplyOutcome {
        self.apply_stored_message(
            &norm.external_id,
            &norm.title,
            norm.is_group,
            norm.author_id.clone(),
            norm.author_number.clone(),
            norm.message.clone(),
        )
    }

    fn find_message_pos(&self, external_id: &str, suffix: &str) -> Option<usize> {
        self.messages_by_conv
            .get(external_id)
            .and_then(|list| list.iter().position(|m| m.id.ends_with(suffix)))
    }

    pub fn apply_reaction(&mut self, norm: &NormalizedEnvelope) -> Option<Message> {
        let reaction = norm.reaction.as_ref()?;
        let target_ts = reaction.target_timestamp?;
        let suffix = format!(":{target_ts}");
        let idx = self.find_message_pos(&norm.external_id, &suffix)?;
        let msg = self
            .messages_by_conv
            .get_mut(&norm.external_id)
            .expect("list")
            .get_mut(idx)
            .expect("message");
        msg.reactions = if reaction.emoji.is_empty() {
            None
        } else {
            Some(vec![reaction.emoji.clone()])
        };
        let out = msg.clone();
        self.schedule_save();
        Some(out)
    }

    pub fn apply_remote_delete(&mut self, norm: &NormalizedEnvelope) -> Option<Message> {
        let target_ts = norm.target_timestamp?;
        let suffix = format!(":{target_ts}");
        let idx = self.find_message_pos(&norm.external_id, &suffix)?;
        let msg = self
            .messages_by_conv
            .get_mut(&norm.external_id)
            .expect("list")
            .get_mut(idx)
            .expect("message");
        msg.text = "[mensagem apagada]".to_string();
        msg.deleted = Some(true);
        msg.attachments = None;
        msg.reactions = None;
        let out = msg.clone();
        self.schedule_save();
        Some(out)
    }

    pub fn apply_edit(&mut self, norm: &NormalizedEnvelope) -> Option<Message> {
        let edit = norm.edit.as_ref()?;
        let suffix = format!(":{}", edit.target_timestamp);
        // Preferred conversation first, then any other (uuid vs number drift).
        let mut location: Option<(String, usize)> = self
            .find_message_pos(&norm.external_id, &suffix)
            .map(|idx| (norm.external_id.clone(), idx));
        if location.is_none() {
            for (ext, list) in self.messages_by_conv.iter() {
                if let Some(idx) = list.iter().position(|m| m.id.ends_with(&suffix)) {
                    location = Some((ext.clone(), idx));
                    break;
                }
            }
        }
        let (ext, idx) = location?;
        let msg = self
            .messages_by_conv
            .get_mut(&ext)
            .expect("list")
            .get_mut(idx)
            .expect("message");
        // SIGNAL2: snapshot ANTES de sobrescrever — o protocolo só traz o
        // texto novo; o anterior só existe neste store local. Sem alvo local
        // isto nem corre (location? acima) e não se inventa histórico.
        let old_text = msg.text.clone();
        let old_at = msg.ts.unwrap_or(edit.timestamp);
        let history = appended_edit_history(
            msg.edit_history.as_deref(),
            &old_text,
            old_at,
            &edit.text,
            edit.timestamp,
        );
        msg.edit_history = Some(history);
        msg.text = edit.text.clone();
        msg.edited = Some(true);
        if !edit.attachments.is_empty() {
            msg.attachments = Some(edit.attachments.clone());
        }
        let out = msg.clone();
        self.schedule_save();
        Some(out)
    }

    /// Decrements `chats[ext].unread` by one, floored at 0. Caller is
    /// responsible for the exactly-once guard (the read transition).
    fn decrement_unread(&mut self, ext: &str) {
        if let Some(chat) = self.chats.get_mut(ext) {
            chat.unread = (chat.unread - 1).max(0);
        }
    }

    /// Locates a stored message for `mark_incoming_messages_read`: by
    /// record (bare or provider-prefixed id), then exact id anywhere,
    /// then an incoming-only `:ts` suffix search (group sync receipts
    /// carry the sender, not the group id, as source).
    fn locate_message_for_read(&self, raw_id: &str) -> Option<(String, usize)> {
        let stripped = raw_id
            .strip_prefix(&format!("{PROVIDER_ID}:"))
            .unwrap_or(raw_id);
        for cand in [raw_id, stripped] {
            if let Some(rec) = self.records.get(cand) {
                if let Some(idx) = self
                    .messages_by_conv
                    .get(&rec.external_id)
                    .and_then(|list| list.iter().position(|m| m.id == cand))
                {
                    return Some((rec.external_id.clone(), idx));
                }
            }
        }
        for cand in [raw_id, stripped] {
            for (ext, list) in self.messages_by_conv.iter() {
                if let Some(idx) = list.iter().position(|m| m.id == cand) {
                    return Some((ext.clone(), idx));
                }
            }
        }
        let last = stripped.rsplit(':').next().unwrap_or("");
        if last.is_empty() {
            return None;
        }
        let suffix = format!(":{last}");
        for (ext, list) in self.messages_by_conv.iter() {
            if let Some(idx) = list
                .iter()
                .position(|m| m.side == "in" && m.id.ends_with(&suffix))
            {
                return Some((ext.clone(), idx));
            }
        }
        None
    }

    /// Marks incoming messages (bridge ids, deduped here) as read and
    /// decrements each affected chat's unread by one per message,
    /// floor 0. Exactly once per message: the `read` status transition
    /// is the guard, so re-applying the same ids is a no-op. Outgoing
    /// and unknown ids are ignored. Returns the deduped external ids
    /// of the chats touched (in first-touch order).
    pub fn mark_incoming_messages_read(&mut self, message_ids: &[String]) -> Vec<String> {
        let mut touched: Vec<String> = Vec::new();
        let mut seen: Vec<String> = Vec::new();
        for raw_id in message_ids {
            if raw_id.is_empty() || seen.iter().any(|s| s == raw_id) {
                continue;
            }
            seen.push(raw_id.clone());
            let Some((ext, idx)) = self.locate_message_for_read(raw_id) else {
                continue;
            };
            let (side, already_read) = {
                let Some(msg) = self
                    .messages_by_conv
                    .get(&ext)
                    .and_then(|list| list.get(idx))
                else {
                    continue;
                };
                (
                    msg.side.clone(),
                    status_rank(msg.status.as_deref()) >= status_rank(Some("read")),
                )
            };
            if side != "in" || already_read {
                continue;
            }
            if let Some(msg) = self
                .messages_by_conv
                .get_mut(&ext)
                .and_then(|list| list.get_mut(idx))
            {
                msg.status = Some("read".to_string());
            }
            self.decrement_unread(&ext);
            if !touched.contains(&ext) {
                touched.push(ext);
            }
        }
        if !touched.is_empty() {
            self.schedule_save();
        }
        touched
    }

    /// Applies a receipt upgrade-only; returns the matched messages (already
    /// mutated) for broadcast, in receipt timestamp order.
    ///
    /// Outgoing messages keep the previous behaviour (status upgrade
    /// only). A `read` receipt matching an incoming message (sync
    /// `readMessages`/`viewedMessages`: read on another linked device)
    /// transitions that message to `read` and decrements the chat's
    /// unread by one, floor 0 — exactly once per message, guarded by
    /// the status transition, so re-applying the same receipt does not
    /// decrement again. Non-read receipts never touch incoming
    /// messages.
    pub fn apply_status_receipt(&mut self, receipt: &Receipt) -> Vec<Message> {
        let mut updated = Vec::new();
        let is_read = receipt.status == "read";
        for ts in &receipt.timestamps {
            let suffix = format!(":{ts}");
            // Prefer the source conversation (direct id, then its
            // canonical alias, then alias keys pointing at it), then
            // search all conversations.
            let mut location: Option<(String, usize)> = None;
            if let Some(src) = receipt.source_id.as_deref() {
                let mut candidates: Vec<String> = vec![src.to_string()];
                if let Some(canon) = self.alias_of(src) {
                    if !candidates.contains(&canon) {
                        candidates.push(canon);
                    }
                }
                let reverse: Vec<String> = self
                    .contact_aliases
                    .iter()
                    .filter(|(_, v)| *v == src)
                    .map(|(k, _)| k.clone())
                    .collect();
                for cand in reverse {
                    if !candidates.contains(&cand) {
                        candidates.push(cand);
                    }
                }
                for cand in &candidates {
                    if let Some(i) = self.find_message_pos(cand, &suffix) {
                        location = Some((cand.clone(), i));
                        break;
                    }
                }
            }
            if location.is_none() {
                for (ext, list) in self.messages_by_conv.iter() {
                    if let Some(idx) = list
                        .iter()
                        .position(|m| m.side == "out" && m.id.ends_with(&suffix))
                    {
                        location = Some((ext.clone(), idx));
                        break;
                    }
                }
            }
            if location.is_none() && is_read {
                // Sync read of an incoming message whose source is the
                // sender, not the conversation (groups): fall back to
                // any incoming message with this timestamp.
                for (ext, list) in self.messages_by_conv.iter() {
                    if let Some(idx) = list
                        .iter()
                        .position(|m| m.side == "in" && m.id.ends_with(&suffix))
                    {
                        location = Some((ext.clone(), idx));
                        break;
                    }
                }
            }
            let Some((ext, idx)) = location else {
                continue;
            };
            let (side, prev_status) = {
                let msg = self
                    .messages_by_conv
                    .get(&ext)
                    .and_then(|list| list.get(idx))
                    .expect("located message");
                (msg.side.clone(), msg.status.clone())
            };
            if side == "in" {
                if !is_read {
                    // The source-scoped fast path mirrors findOutgoingByTs,
                    // which only ever matches outgoing messages; sync
                    // non-read receipts never mark incoming as read.
                    continue;
                }
                if status_rank(prev_status.as_deref()) < status_rank(Some("read")) {
                    if let Some(msg) = self
                        .messages_by_conv
                        .get_mut(&ext)
                        .and_then(|list| list.get_mut(idx))
                    {
                        msg.status = Some("read".to_string());
                    }
                    self.decrement_unread(&ext);
                }
                // Incoming at_label ("· Signal") is left untouched:
                // only the status (and the unread badge) changes.
                if let Some(msg) = self
                    .messages_by_conv
                    .get(&ext)
                    .and_then(|list| list.get(idx))
                {
                    updated.push(msg.clone());
                }
                continue;
            }
            if side != "out" {
                continue;
            }
            let msg = self
                .messages_by_conv
                .get_mut(&ext)
                .expect("list")
                .get_mut(idx)
                .expect("message");
            if status_rank(Some(&receipt.status)) > status_rank(msg.status.as_deref()) {
                msg.status = Some(receipt.status.clone());
                if let Some(pos) = msg.at_label.rfind(" · ") {
                    let word = status_word(&receipt.status);
                    let prefix = msg.at_label[..pos].to_string();
                    msg.at_label = if word.is_empty() {
                        prefix
                    } else {
                        format!("{prefix} · {word}")
                    };
                }
            }
            updated.push(msg.clone());
        }
        if !receipt.timestamps.is_empty() {
            self.schedule_save();
        }
        updated
    }

    // -- lookups ---------------------------------------------------------------

    pub fn message_clone(&self, external_id: &str, message_id: &str) -> Option<Message> {
        self.messages_by_conv
            .get(external_id)
            .and_then(|list| list.iter().find(|m| m.id == message_id).cloned())
    }

    pub fn get_message_mut(&mut self, external_id: &str, message_id: &str) -> Option<&mut Message> {
        self.messages_by_conv
            .get_mut(external_id)
            .and_then(|list| list.iter_mut().find(|m| m.id == message_id))
    }

    pub fn record_raw(&self, id: &str) -> Option<Record> {
        self.records.get(id).cloned()
    }

    fn record_hit(&self, rid: &str, rec: &Record) -> Option<RecordHit> {
        let msg = self.message_clone(&rec.external_id, rid)?;
        Some(RecordHit {
            id: rid.to_string(),
            external_id: rec.external_id.clone(),
            signal_ts: rec.signal_ts,
            author_id: rec.author_id.clone(),
            author_number: rec.author_number.clone(),
            author_name: rec.author_name.clone(),
            message_text: msg.text.clone(),
            side: msg.side.clone(),
        })
    }

    pub fn find_record(&self, q: &FindRecordQuery) -> Option<RecordHit> {
        // 1) By id first: replyTo.id is `${externalId}:${ts}`.
        if let Some(id) = &q.id {
            if !id.is_empty() {
                let mut candidates: Vec<String> = vec![id.clone()];
                if let Some(stripped) = id.strip_prefix(&format!("{PROVIDER_ID}:")) {
                    candidates.push(stripped.to_string());
                }
                let suffix = id.rsplit(':').next().unwrap_or("");
                if let Some(ext) = &q.external_id {
                    if !suffix.is_empty() && self.records.contains(&format!("{ext}:{suffix}")) {
                        candidates.push(format!("{ext}:{suffix}"));
                    }
                }
                for cand in &candidates {
                    if let Some(rec) = self.records.get(cand) {
                        if let Some(hit) = self.record_hit(cand, rec) {
                            return Some(hit);
                        }
                    }
                }
            }
        }
        // 2) Text/author fallback within the conversation, newest first.
        for (rid, rec) in self.records.iter().rev() {
            if let Some(ext) = &q.external_id {
                if &rec.external_id != ext {
                    continue;
                }
            }
            let Some(hit) = self.record_hit(rid, rec) else {
                continue;
            };
            if let Some(text) = &q.text {
                if &hit.message_text != text {
                    continue;
                }
            }
            if let Some(author) = &q.author {
                let canonical_author = self.alias_of(author).unwrap_or_else(|| author.clone());
                let rec_author_key = rec
                    .author_number
                    .clone()
                    .or_else(|| rec.author_id.clone())
                    .unwrap_or_default();
                let rec_canonical = self
                    .alias_of(&rec_author_key)
                    .unwrap_or(rec_author_key.clone());
                let author_ok = (hit.side == "out" && is_generic_you(author))
                    || rec.author_name.as_deref() == Some(author.as_str())
                    || rec.author_number.as_deref() == Some(author.as_str())
                    || rec.author_id.as_deref() == Some(author.as_str())
                    || canonical_author == rec_canonical
                    || author.as_str() == rec.author_number.clone().unwrap_or_default().as_str()
                    || author.as_str() == rec.author_id.clone().unwrap_or_default().as_str();
                if !author_ok {
                    continue;
                }
            }
            return Some(hit);
        }
        None
    }

    /// ownOutgoingRecord: (record, message) clones, or 404 unknown / 400 not mine.
    pub fn own_outgoing_record(&self, target_id: &str) -> BridgeResult<(Record, Message)> {
        let rec = if target_id.is_empty() {
            None
        } else {
            self.records.get(target_id).cloned()
        };
        let msg = rec
            .as_ref()
            .and_then(|r| self.message_clone(&r.external_id, target_id));
        match (rec, msg) {
            (Some(rec), Some(msg)) => {
                if msg.side != "out" {
                    Err(BridgeError::new(
                        "só podes editar ou apagar mensagens que enviaste",
                        400,
                    ))
                } else {
                    Ok((rec, msg))
                }
            }
            _ => Err(BridgeError::new("mensagem desconhecida nesta sessão", 404)),
        }
    }

    pub fn hide(&mut self, external_id: &str, message_id: &str) -> BridgeResult<()> {
        if external_id.is_empty() || message_id.is_empty() {
            return Err(BridgeError::new(
                "conversationId e messageId são obrigatórios",
                400,
            ));
        }
        let mut set = self
            .hidden_by_conv
            .get(external_id)
            .cloned()
            .unwrap_or_default();
        if !set.iter().any(|m| m == message_id) {
            set.push(message_id.to_string());
        }
        cap_last(&mut set, MAX_HIDDEN_IDS_PER_CONV);
        self.hidden_by_conv.insert(external_id.to_string(), set);
        if let Some(list) = self.messages_by_conv.get_mut(external_id) {
            list.retain(|m| m.id != message_id);
        }
        self.records.remove(message_id);
        self.schedule_save();
        Ok(())
    }

    pub fn mark_avatar_tried(&mut self, external_id: &str) {
        if !self.avatar_tried.iter().any(|x| x == external_id) {
            self.avatar_tried.push(external_id.to_string());
        }
        cap_last(&mut self.avatar_tried, MAX_AVATAR_TRIED);
    }

    // -- presentation ----------------------------------------------------------

    pub fn present_message(
        &self,
        message: &Message,
        external_id: &str,
        opts: &PresentOpts,
    ) -> Message {
        let names = self.names_map();
        let aliases = self.aliases_map();
        let author_name = if message.side == "out" {
            opts.own_profile_name
                .clone()
                .unwrap_or_else(|| message.author_name.clone())
        } else {
            message.author_name.clone()
        };
        let mut out = message.clone();
        out.author_name = author_name;
        if let Some(reply) = &message.reply_to {
            let mut author = display_name_of(
                &reply.author,
                &names,
                &aliases,
                opts.my_number.as_deref(),
                &opts.my_ids,
                Some(&opts.my_name),
            );
            let mut text = reply.text.clone();
            let mut author_is_you = reply.author_is_you == Some(true)
                || is_self_id(
                    &reply.author,
                    &aliases,
                    opts.my_number.as_deref(),
                    &opts.my_ids,
                )
                || opts
                    .own_profile_name
                    .as_deref()
                    .is_some_and(|p| p == reply.author);
            if let Some(target_id) = &reply.id {
                if let Some(target) = self.message_clone(external_id, target_id) {
                    if text.trim().is_empty() {
                        if !target.text.trim().is_empty() {
                            text = target.text.clone();
                        } else if let Some(atts) = &target.attachments {
                            if let Some(first) = atts.first() {
                                text = format!("📎 {}", first.name);
                            }
                        }
                    }
                    let target_author = if target.side == "out" {
                        opts.own_profile_name.clone()
                    } else if target.author_name.is_empty() {
                        None
                    } else {
                        Some(target.author_name.clone())
                    };
                    if let Some(ta) = target_author {
                        author = ta;
                    }
                    if target.side == "out" {
                        author_is_you = true;
                    }
                }
            }
            let changed = author != reply.author
                || text != reply.text
                || (author_is_you && reply.author_is_you != Some(true));
            if changed {
                let mut new_reply = reply.clone();
                new_reply.author = author;
                new_reply.text = text;
                if author_is_you {
                    new_reply.author_is_you = Some(true);
                }
                out.reply_to = Some(new_reply);
            }
        }
        out
    }

    pub fn messages_list(&self, external_id: &str, opts: &PresentOpts) -> Vec<Message> {
        let hidden = self
            .hidden_by_conv
            .get(external_id)
            .cloned()
            .unwrap_or_default();
        self.messages_by_conv
            .get(external_id)
            .map(|list| {
                list.iter()
                    .filter(|m| !hidden.contains(&m.id))
                    .map(|m| self.present_message(m, external_id, opts))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn conversations_list(&mut self, my_ids: &[String], my_name: &str) -> Vec<Conversation> {
        // Groups/contacts without a chat get one (ts 0), like server.mjs.
        let mut changed = false;
        let group_ids: Vec<(String, String)> = self
            .groups
            .iter()
            .map(|(k, v)| (k.clone(), v.name.clone()))
            .collect();
        for (gid, name) in &group_ids {
            if !self.chats.contains(gid) {
                self.remember_chat(gid, Some(name), Some(true), Some(0), Some(""), false, None);
                changed = true;
            }
        }
        let contact_ids: Vec<(String, String)> = self
            .contacts
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (cid, name) in &contact_ids {
            // O próprio contacto sincronizado (perfil/ACI) não é uma conversa.
            if self.is_self_identifier(cid, my_ids) {
                continue;
            }
            if !self.chats.contains(cid) {
                let avatar = self.avatar_urls.get(cid).cloned();
                self.remember_chat(
                    cid,
                    Some(name),
                    Some(false),
                    Some(0),
                    Some(""),
                    false,
                    avatar.as_deref(),
                );
                changed = true;
            }
        }
        if changed {
            self.schedule_save();
        }

        let chat_keys: Vec<String> = self.chats.iter().map(|(k, _)| k.clone()).collect();
        let mut out: Vec<Conversation> = Vec::new();
        for ext in &chat_keys {
            // Conversas fantasma criadas em versões anteriores a partir do
            // contacto da própria conta (sem mensagens) deixam de aparecer.
            if self.is_self_identifier(ext, my_ids)
                && self
                    .messages_by_conv
                    .get(ext)
                    .is_none_or(|list| list.is_empty())
            {
                continue;
            }
            let chat = self.chats.get(ext).expect("chat").clone();
            // Preview = last visible message (stored preview can predate a
            // later delete/hide).
            let mut preview = chat.preview.clone();
            if let Some(list) = self.messages_by_conv.get(ext) {
                let hidden = self.hidden_by_conv.get(ext).cloned().unwrap_or_default();
                for m in list.iter().rev() {
                    if m.deleted == Some(true) || hidden.contains(&m.id) {
                        continue;
                    }
                    let text = m.text.trim();
                    if !text.is_empty() && text != "[mensagem apagada]" {
                        preview = text.to_string();
                        break;
                    }
                    if let Some(atts) = &m.attachments {
                        if let Some(first) = atts.first() {
                            preview = format!("📎 {}", first.name);
                            break;
                        }
                    }
                }
            }
            let title = if chat.title.is_empty() {
                ext.clone()
            } else {
                chat.title.clone()
            };
            let mut conv = build_conversation(ConversationInput {
                provider_id: PROVIDER_ID.to_string(),
                external_id: ext.clone(),
                platform_id: "signal".to_string(),
                platform_name: PLATFORM_NAME.to_string(),
                title,
                subtitle: None,
                kind: if chat.is_group { "group" } else { "dm" }.to_string(),
                online: false,
                unread: chat.unread,
                priority: false,
                archived: false,
                ts: chat.ts,
                preview: Some(preview),
                encryption_note: Some("E2EE Signal".to_string()),
                avatar_url: chat
                    .avatar_url
                    .clone()
                    .or_else(|| self.avatar_urls.get(ext).cloned()),
            });
            if chat.is_group {
                let members = self.group_members_of(ext, my_ids, my_name);
                if !members.is_empty() {
                    conv.members = Some(members);
                }
            }
            out.push(conv);
        }
        out.sort_by_key(|c| std::cmp::Reverse(c.sort_key));
        out
    }

    // -- attachment lookup (for dispatch getMedia) ------------------------------

    pub fn find_attachment_meta(&self, id: &str) -> Option<crate::normalize::AttachmentRef> {
        let suffix = format!("/media/{}", crate::normalize::url_encode_component(id));
        for (_, list) in self.messages_by_conv.iter() {
            for m in list {
                if let Some(atts) = &m.attachments {
                    for a in atts {
                        if a.id.as_deref() == Some(id)
                            || a.url.as_deref().is_some_and(|u| u.ends_with(&suffix))
                        {
                            return Some(a.clone());
                        }
                    }
                }
            }
        }
        None
    }

    pub fn attachment_context(&self, id: &str) -> MediaContext {
        let suffix = format!("/media/{}", crate::normalize::url_encode_component(id));
        for (ext, list) in self.messages_by_conv.iter() {
            let Some(msg) = list.iter().find(|m| {
                m.attachments.as_ref().is_some_and(|atts| {
                    atts.iter().any(|a| {
                        a.id.as_deref() == Some(id)
                            || a.url.as_deref().is_some_and(|u| u.ends_with(&suffix))
                    })
                })
            }) else {
                continue;
            };
            if self.is_group_external(ext) {
                return MediaContext {
                    recipient: None,
                    group_id: Some(ext.clone()),
                };
            }
            let recipient = if msg.side == "in" {
                self.records
                    .get(&msg.id)
                    .and_then(|r| r.author_id.clone().or_else(|| r.author_number.clone()))
            } else {
                Some(ext.clone())
            };
            return MediaContext {
                recipient,
                group_id: None,
            };
        }
        MediaContext::default()
    }
}

fn is_generic_you(author: &str) -> bool {
    matches!(
        author.trim().to_lowercase().as_str(),
        "you" | "eu" | "você" | "voce" | "vc"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::normalize::{build_message, BuildMessageInput};
    use serde_json::json;

    fn temp_session(name: &str) -> PathBuf {
        let unique = format!(
            "strawberry-sidecar-test-{}-{name}-{}",
            std::process::id(),
            now_ms()
        );
        let dir = std::env::temp_dir().join(unique);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    fn msg(id: &str, conv_ext: &str, side: &str, text: &str, status: &str) -> Message {
        let ts = id.rsplit(':').next().and_then(|s| s.parse::<i64>().ok());
        build_message(BuildMessageInput {
            id: id.to_string(),
            conversation_id: format!("com.strawberry.signal:{conv_ext}"),
            side: side.to_string(),
            author_name: if side == "out" { "Eu" } else { "Ana Martins" }.to_string(),
            text: text.to_string(),
            ts,
            platform_name: "Signal".to_string(),
            status: Some(status.to_string()),
            edited: false,
            edit_history: None,
            deleted: false,
            reply_to: None,
            reactions: None,
            attachments: None,
        })
    }

    #[test]
    fn v1_round_trip_and_keys() {
        let dir = temp_session("roundtrip");
        let mut s = Store::load(dir.clone());
        s.remember_contact(
            &json!({"number": "+351910000001", "uuid": "uuid-ana", "name": "Ana Martins"}),
        );
        s.remember_group(
            &json!({"id": "grp1", "name": "Equipa Signal", "members": ["+351910000001"]}),
        );
        s.apply_stored_message(
            "+351910000001",
            "Ana Martins",
            false,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            msg(
                "+351910000001:1790000001000",
                "+351910000001",
                "in",
                "Olá Signal",
                "received",
            ),
        );
        s.hide("+351910000001", "+351910000001:999").unwrap();
        s.avatar_urls
            .insert("grp1".to_string(), "/media/avatar-x".to_string());
        assert!(s.save_now());

        let raw: Value =
            serde_json::from_str(&std::fs::read_to_string(s.store_path()).unwrap()).unwrap();
        let keys: Vec<&str> = raw
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            vec![
                "version",
                "contacts",
                "contactAliases",
                "groups",
                "chats",
                "messagesByConv",
                "records",
                "hiddenByConv",
                "avatarUrls"
            ]
        );
        assert_eq!(raw["version"], 1);
        assert_eq!(raw["contacts"]["+351910000001"], "Ana Martins");
        assert_eq!(raw["contactAliases"]["uuid-ana"], "+351910000001");
        assert_eq!(raw["groups"]["grp1"]["name"], "Equipa Signal");
        assert_eq!(
            raw["messagesByConv"]["+351910000001"][0]["text"],
            "Olá Signal"
        );
        assert_eq!(
            raw["records"]["+351910000001:1790000001000"]["signalTs"],
            1790000001000i64
        );
        assert_eq!(raw["hiddenByConv"]["+351910000001"][0], "+351910000001:999");

        let s2 = Store::load(dir.clone());
        assert_eq!(
            s2.contacts.get("+351910000001").map(String::as_str),
            Some("Ana Martins")
        );
        assert_eq!(s2.messages_by_conv.get("+351910000001").unwrap().len(), 1);
        assert!(s2.records.contains("+351910000001:1790000001000"));
        assert_eq!(
            s2.avatar_urls.get("grp1").map(String::as_str),
            Some("/media/avatar-x")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn loads_js_seeded_store_with_string_groups_and_hidden_filter() {
        let dir = temp_session("seeded");
        std::fs::write(
            dir.join("bridge-store.json"),
            json!({
                "version": 1,
                "contacts": {"+351910000001": "Ana Martins"},
                "contactAliases": {},
                "groups": {"grp1": "Equipa Signal"},
                "chats": {},
                "messagesByConv": {"+351910000001": [
                    {"id": "+351910000001:1", "conversationId": "com.strawberry.signal:+351910000001", "side": "in", "authorName": "Ana", "text": "keep", "atLabel": "10:00", "status": "received"},
                    {"id": "+351910000001:2", "conversationId": "com.strawberry.signal:+351910000001", "side": "in", "authorName": "Ana", "text": "drop", "atLabel": "10:01", "status": "received"}
                ]},
                "records": {},
                "hiddenByConv": {"+351910000001": ["+351910000001:2"]},
                "avatarUrls": {}
            })
            .to_string(),
        )
        .unwrap();
        let s = Store::load(dir.clone());
        assert_eq!(s.groups.get("grp1").unwrap().name, "Equipa Signal");
        let list = s.messages_by_conv.get("+351910000001").unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].text, "keep");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn caps_messages_100_and_hidden_500() {
        let dir = temp_session("caps");
        let mut s = Store::load(dir.clone());
        for i in 0..105 {
            let ts = 1790000000000i64 + i;
            s.apply_stored_message(
                "ext1",
                "Ana",
                false,
                Some("ext1".into()),
                Some("ext1".into()),
                msg(
                    &format!("ext1:{ts}"),
                    "ext1",
                    "in",
                    &format!("m{i}"),
                    "received",
                ),
            );
        }
        let list = s.messages_by_conv.get("ext1").unwrap();
        assert_eq!(list.len(), MAX_MESSAGES_PER_CONV);
        assert_eq!(list.first().unwrap().text, "m5", "oldest 5 dropped");
        assert!(!s.records.contains("ext1:1790000000000"));
        assert!(s.records.contains("ext1:1790000000104"));

        for i in 0..505 {
            s.hide("ext1", &format!("hidden-{i}")).unwrap();
        }
        let hidden = s.hidden_by_conv.get("ext1").unwrap();
        assert_eq!(hidden.len(), MAX_HIDDEN_IDS_PER_CONV);
        assert_eq!(hidden.first().unwrap(), "hidden-5");

        // Avatar tried cap keeps the newest 2000.
        let mut s2 = Store::load(temp_session("caps2"));
        for i in 0..2005 {
            s2.mark_avatar_tried(&format!("a{i}"));
        }
        assert_eq!(s2.avatar_tried.len(), MAX_AVATAR_TRIED);
        assert_eq!(s2.avatar_tried.first().unwrap(), "a5");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn receipt_upgrade_only_no_downgrade() {
        let dir = temp_session("receipt");
        let mut s = Store::load(dir.clone());
        s.apply_stored_message(
            "ext1",
            "Ana",
            false,
            Some("+351910000099".into()),
            Some("+351910000099".into()),
            msg("ext1:1000", "ext1", "out", "hi", "sent"),
        );
        let updated = s.apply_status_receipt(&Receipt {
            status: "delivered".into(),
            timestamps: vec![1000],
            source_id: Some("ext1".into()),
        });
        assert_eq!(updated.len(), 1);
        assert_eq!(updated[0].status.as_deref(), Some("delivered"));
        assert!(updated[0].at_label.ends_with("· Delivered"));

        s.apply_status_receipt(&Receipt {
            status: "read".into(),
            timestamps: vec![1000],
            source_id: Some("ext1".into()),
        });
        let after = s.message_clone("ext1", "ext1:1000").unwrap();
        assert_eq!(after.status.as_deref(), Some("read"));
        assert!(after.at_label.ends_with("· Seen"));

        // Late DELIVERY must not downgrade the read.
        s.apply_status_receipt(&Receipt {
            status: "delivered".into(),
            timestamps: vec![1000],
            source_id: Some("ext1".into()),
        });
        let after2 = s.message_clone("ext1", "ext1:1000").unwrap();
        assert_eq!(after2.status.as_deref(), Some("read"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn unread_of(s: &Store, ext: &str) -> i64 {
        s.chats.get(ext).map(|c| c.unread).unwrap_or(-1)
    }

    #[test]
    fn sync_read_receipt_incoming_decrements_unread_once() {
        let dir = temp_session("sync-read-once");
        let mut s = Store::load(dir.clone());
        s.apply_stored_message(
            "ext1",
            "Ana",
            false,
            Some("ext1".into()),
            Some("ext1".into()),
            msg("ext1:1000", "ext1", "in", "primeira", "received"),
        );
        s.apply_stored_message(
            "ext1",
            "Ana",
            false,
            Some("ext1".into()),
            Some("ext1".into()),
            msg("ext1:2000", "ext1", "in", "segunda", "received"),
        );
        assert_eq!(unread_of(&s, "ext1"), 2, "remember_chat conta as duas");

        let receipt = Receipt {
            status: "read".into(),
            timestamps: vec![1000],
            source_id: Some("ext1".into()),
        };
        let updated = s.apply_status_receipt(&receipt);
        assert_eq!(updated.len(), 1);
        assert_eq!(updated[0].status.as_deref(), Some("read"));
        assert_eq!(unread_of(&s, "ext1"), 1, "baixa exatamente uma vez");
        let stored = s.message_clone("ext1", "ext1:1000").unwrap();
        assert_eq!(stored.status.as_deref(), Some("read"));
        assert!(
            stored.at_label.ends_with("· Signal"),
            "at_label incoming não é reescrito: {}",
            stored.at_label
        );
        assert!(s.dirty, "schedule_save após o decremento");

        // Re-aplicação do mesmo recibo (re-sync) não decrementa outra vez.
        s.apply_status_receipt(&receipt);
        assert_eq!(unread_of(&s, "ext1"), 1, "reapply não duplica o decremento");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sync_read_receipt_incoming_unread_floor_zero() {
        let dir = temp_session("sync-read-floor");
        let mut s = Store::load(dir.clone());
        s.apply_stored_message(
            "ext1",
            "Ana",
            false,
            Some("ext1".into()),
            Some("ext1".into()),
            msg("ext1:1000", "ext1", "in", "só esta", "received"),
        );
        s.chats.get_mut("ext1").unwrap().unread = 0;
        s.apply_status_receipt(&Receipt {
            status: "read".into(),
            timestamps: vec![1000],
            source_id: Some("ext1".into()),
        });
        assert_eq!(unread_of(&s, "ext1"), 0, "floor 0, nunca negativo");
        assert_eq!(
            s.message_clone("ext1", "ext1:1000").unwrap().status.as_deref(),
            Some("read")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn receipt_out_only_upgrades_status_unread_unchanged() {
        let dir = temp_session("receipt-out-unchanged");
        let mut s = Store::load(dir.clone());
        s.apply_stored_message(
            "ext1",
            "Ana",
            false,
            Some("ext1".into()),
            Some("ext1".into()),
            msg("ext1:1000", "ext1", "in", "incoming não lida", "received"),
        );
        s.apply_stored_message(
            "ext1",
            "Ana",
            false,
            Some("+351910000099".into()),
            Some("+351910000099".into()),
            msg("ext1:2000", "ext1", "out", "a minha", "sent"),
        );
        assert_eq!(unread_of(&s, "ext1"), 1);
        let updated = s.apply_status_receipt(&Receipt {
            status: "read".into(),
            timestamps: vec![2000],
            source_id: Some("ext1".into()),
        });
        assert_eq!(updated.len(), 1);
        assert_eq!(updated[0].status.as_deref(), Some("read"));
        assert!(updated[0].at_label.ends_with("· Seen"));
        assert_eq!(unread_of(&s, "ext1"), 1, "recibo out não mexe no unread");
        assert_eq!(
            s.message_clone("ext1", "ext1:1000").unwrap().status.as_deref(),
            Some("received"),
            "incoming vizinha intacta"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sync_read_receipt_resolves_alias_and_group_fallback() {
        let dir = temp_session("sync-read-alias");
        let mut s = Store::load(dir.clone());
        // DM guardada sob o número canónico; recibo sync só traz o uuid.
        s.remember_contact(
            &json!({"number": "+351910000001", "uuid": "uuid-ana", "name": "Ana Martins"}),
        );
        s.apply_stored_message(
            "+351910000001",
            "Ana Martins",
            false,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            msg("+351910000001:1000", "+351910000001", "in", "dm", "received"),
        );
        // Grupo: o sender do sync é um membro, não o id do grupo.
        s.apply_stored_message(
            "grp1",
            "Equipa Signal",
            true,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            msg("grp1:3000", "grp1", "in", "no grupo", "received"),
        );
        assert_eq!(unread_of(&s, "+351910000001"), 1);
        assert_eq!(unread_of(&s, "grp1"), 1);

        s.apply_status_receipt(&Receipt {
            status: "read".into(),
            timestamps: vec![1000],
            source_id: Some("uuid-ana".into()),
        });
        assert_eq!(
            unread_of(&s, "+351910000001"),
            0,
            "source uuid resolvido via alias para o número canónico"
        );

        s.apply_status_receipt(&Receipt {
            status: "read".into(),
            timestamps: vec![3000],
            source_id: Some("+351910000001".into()),
        });
        assert_eq!(
            unread_of(&s, "grp1"),
            0,
            "fallback global incoming encontra a conversa do grupo"
        );
        assert_eq!(
            s.message_clone("grp1", "grp1:3000").unwrap().status.as_deref(),
            Some("read")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mark_incoming_messages_read_helper_dedupes_and_is_once_only() {
        let dir = temp_session("mark-read-helper");
        let mut s = Store::load(dir.clone());
        s.apply_stored_message(
            "ext1",
            "Ana",
            false,
            Some("ext1".into()),
            Some("ext1".into()),
            msg("ext1:1000", "ext1", "in", "uma", "received"),
        );
        s.apply_stored_message(
            "ext1",
            "Ana",
            false,
            Some("ext1".into()),
            Some("ext1".into()),
            msg("ext1:2000", "ext1", "in", "duas", "received"),
        );
        s.apply_stored_message(
            "ext1",
            "Ana",
            false,
            Some("+351910000099".into()),
            Some("+351910000099".into()),
            msg("ext1:3000", "ext1", "out", "minha", "sent"),
        );
        assert_eq!(unread_of(&s, "ext1"), 2);

        // Duplicados, um out e um desconhecido: só as duas incoming contam.
        let touched = s.mark_incoming_messages_read(&[
            "ext1:1000".to_string(),
            "ext1:1000".to_string(),
            "com.strawberry.signal:ext1:2000".to_string(),
            "ext1:3000".to_string(),
            "ext1:9999".to_string(),
        ]);
        assert_eq!(touched, vec!["ext1".to_string()]);
        assert_eq!(unread_of(&s, "ext1"), 0);
        assert_eq!(
            s.message_clone("ext1", "ext1:1000").unwrap().status.as_deref(),
            Some("read")
        );
        assert_eq!(
            s.message_clone("ext1", "ext1:2000").unwrap().status.as_deref(),
            Some("read")
        );
        assert_eq!(
            s.message_clone("ext1", "ext1:3000").unwrap().status.as_deref(),
            Some("sent"),
            "out nunca é marcado lido por este helper"
        );
        assert!(s.dirty, "schedule_save quando toca em chats");

        // Segunda passagem (mesmos ids, outra grafia): no-op, floor 0.
        let touched2 = s.mark_incoming_messages_read(&[
            "ext1:1000".to_string(),
            "com.strawberry.signal:ext1:2000".to_string(),
        ]);
        assert!(touched2.is_empty(), "já lidas: nada volta a tocar");
        assert_eq!(unread_of(&s, "ext1"), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn find_record_by_id_variants_and_fallback() {
        let dir = temp_session("findrecord");
        let mut s = Store::load(dir.clone());
        s.remember_contact(
            &json!({"number": "+351910000001", "uuid": "uuid-ana", "name": "Ana Martins"}),
        );
        s.apply_stored_message(
            "+351910000001",
            "Ana Martins",
            false,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            msg(
                "+351910000001:1000",
                "+351910000001",
                "in",
                "Olá Signal",
                "received",
            ),
        );
        s.apply_stored_message(
            "+351910000001",
            "Ana Martins",
            false,
            Some("+351910000099".into()),
            Some("+351910000099".into()),
            msg(
                "+351910000001:2000",
                "+351910000001",
                "out",
                "mensagem do telemóvel",
                "sent",
            ),
        );

        // Full bridge id and bare external id both resolve.
        let by_full = s.find_record(&FindRecordQuery {
            id: Some("com.strawberry.signal:+351910000001:1000".into()),
            ..Default::default()
        });
        assert_eq!(by_full.unwrap().id, "+351910000001:1000");
        let by_suffix = s.find_record(&FindRecordQuery {
            id: Some("whatever:1000".into()),
            external_id: Some("+351910000001".into()),
            ..Default::default()
        });
        assert_eq!(by_suffix.unwrap().signal_ts, 1000);

        // Text+author fallback in the same conversation ("Eu" matches my out msg).
        let fallback = s
            .find_record(&FindRecordQuery {
                text: Some("mensagem do telemóvel".into()),
                author: Some("Eu".into()),
                external_id: Some("+351910000001".into()),
                ..Default::default()
            })
            .expect("fallback");
        assert_eq!(fallback.id, "+351910000001:2000");
        assert_eq!(fallback.side, "out");

        assert!(s
            .find_record(&FindRecordQuery {
                text: Some("nope".into()),
                author: Some("Ana Martins".into()),
                external_id: Some("+351910000001".into()),
                ..Default::default()
            })
            .is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn hide_removes_message_and_record() {
        let dir = temp_session("hide");
        let mut s = Store::load(dir.clone());
        s.apply_stored_message(
            "ext1",
            "Ana",
            false,
            Some("ext1".into()),
            Some("ext1".into()),
            msg("ext1:1", "ext1", "in", "secret", "received"),
        );
        s.hide("ext1", "ext1:1").unwrap();
        assert!(s.messages_by_conv.get("ext1").unwrap().is_empty());
        assert!(!s.records.contains("ext1:1"));
        assert!(s.hide("", "x").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn prune_orphans_and_present_historical_quote() {
        let dir = temp_session("prune");
        let mut s = Store::load(dir.clone());
        s.remember_contact(
            &json!({"number": "+351910000001", "uuid": "uuid-ana", "name": "Ana Martins"}),
        );
        s.apply_stored_message(
            "+351910000001",
            "Ana Martins",
            false,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            msg(
                "+351910000001:1000",
                "+351910000001",
                "in",
                "Olá Signal",
                "received",
            ),
        );
        let mut quoted = msg(
            "+351910000001:2000",
            "+351910000001",
            "in",
            "responde",
            "received",
        );
        quoted.reply_to = Some(crate::normalize::ReplyTo {
            id: Some("+351910000001:1000".into()),
            author: "+351910000001".to_string(), // historical raw number
            author_is_you: None,
            text: String::new(),
            extra: Map::new(),
        });
        s.apply_stored_message(
            "+351910000001",
            "Ana Martins",
            false,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            quoted,
        );
        // Orphan record: point a record at a missing message.
        s.records.insert(
            "ghost:1".to_string(),
            Record {
                external_id: "+351910000001".into(),
                signal_ts: 1,
                author_id: None,
                author_number: None,
                author_name: None,
            },
        );
        s.prune_orphan_records();
        assert!(!s.records.contains("ghost:1"));

        let opts = PresentOpts {
            my_number: Some("+351910000099".into()),
            my_ids: vec!["+351910000099".into()],
            my_name: "Test User".into(),
            own_profile_name: Some("Test User".into()),
        };
        let list = s.messages_list("+351910000001", &opts);
        let q = list.iter().find(|m| m.text == "responde").unwrap();
        let reply = q.reply_to.as_ref().unwrap();
        assert_eq!(
            reply.author, "Ana Martins",
            "raw number resolved at serve time"
        );
        assert_eq!(
            reply.text, "Olá Signal",
            "empty quote text filled from target"
        );
        assert_eq!(reply.author_is_you, None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn apply_remote_reaction_delete_edit_from_envelopes() {
        use crate::normalize::normalize_envelope;
        let dir = temp_session("remoteops");
        let mut s = Store::load(dir.clone());
        s.apply_stored_message(
            "+351910000001",
            "Ana Martins",
            false,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            msg(
                "+351910000001:1000",
                "+351910000001",
                "in",
                "Olá Signal",
                "received",
            ),
        );
        s.apply_stored_message(
            "grp1",
            "Equipa Signal",
            true,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            msg("grp1:2000", "grp1", "in", "No grupo", "received"),
        );
        s.apply_stored_message(
            "+351910000001",
            "Ana Martins",
            false,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            msg(
                "+351910000001:3000",
                "+351910000001",
                "in",
                "para editar",
                "received",
            ),
        );

        let opts = s.normalize_opts(
            Some("+351910000099".into()),
            Some("Test User".into()),
            vec!["+351910000099".into()],
        );
        let react_env = json!({"sourceNumber": "+351910000001", "timestamp": 1500,
            "dataMessage": {"timestamp": 1500, "reaction": {"emoji": "❤️", "targetTimestamp": 1000}}});
        let n = normalize_envelope(&react_env, &opts).unwrap();
        let updated = s.apply_reaction(&n).expect("react applied");
        assert_eq!(updated.reactions, Some(vec!["❤️".to_string()]));

        let del_env = json!({"sourceNumber": "+351910000001", "timestamp": 2600,
            "dataMessage": {"timestamp": 2600, "groupInfo": {"groupId": "grp1"}, "delete": {"targetTimestamp": 2000}}});
        let n2 = normalize_envelope(&del_env, &opts).unwrap();
        let deleted = s.apply_remote_delete(&n2).expect("delete applied");
        assert_eq!(deleted.text, "[mensagem apagada]");
        assert_eq!(deleted.deleted, Some(true));

        let edit_env = json!({"sourceNumber": "+351910000001", "timestamp": 7000,
            "editMessage": {"targetSentTimestamp": 3000, "dataMessage": {"timestamp": 7000, "message": "para editar (editado)"}}});
        let n3 = normalize_envelope(&edit_env, &opts).unwrap();
        let edited = s.apply_edit(&n3).expect("edit applied");
        assert_eq!(edited.text, "para editar (editado)");
        assert_eq!(edited.edited, Some(true));
        assert_eq!(
            s.messages_by_conv
                .get("+351910000001")
                .unwrap()
                .iter()
                .filter(|m| m.id.ends_with(":3000"))
                .count(),
            1,
            "edit does not create a new message"
        );
        // SIGNAL2: a edição guarda snapshot da versão anterior (ts original)
        // + da nova (ts da edição), antes de sobrescrever.
        let hist: Vec<(&str, i64)> = edited
            .edit_history
            .as_ref()
            .expect("editHistory guardado")
            .iter()
            .map(|v| (v.text.as_str(), v.at))
            .collect();
        assert_eq!(
            hist,
            vec![("para editar", 3000), ("para editar (editado)", 7000)],
            "editHistory: versão antiga (ts original) + nova (ts da edição)"
        );
        // Segunda edição: acrescenta sem duplicar a versão que era atual.
        let edit2_env = json!({"sourceNumber": "+351910000001", "timestamp": 8000,
            "editMessage": {"targetSentTimestamp": 3000, "dataMessage": {"timestamp": 8000, "message": "para editar (editado 2)"}}});
        let n4 = normalize_envelope(&edit2_env, &opts).unwrap();
        let edited2 = s.apply_edit(&n4).expect("second edit applied");
        let hist2: Vec<&str> = edited2
            .edit_history
            .as_ref()
            .unwrap()
            .iter()
            .map(|v| v.text.as_str())
            .collect();
        assert_eq!(
            hist2,
            vec!["para editar", "para editar (editado)", "para editar (editado 2)"]
        );
        // Re-sync/eco (incoming sem edited/histórico) não apaga o histórico.
        let resync = s.apply_stored_message(
            "+351910000001",
            "Ana Martins",
            false,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            msg(
                "+351910000001:3000",
                "+351910000001",
                "in",
                "para editar (editado 2)",
                "received",
            ),
        );
        assert_eq!(resync.message.edited, Some(true));
        assert_eq!(resync.message.edit_history.as_ref().unwrap().len(), 3);
        // Replay pós re-sync: o original recua o texto (merge), reaplicar a
        // mesma edição não duplica entradas do histórico.
        s.apply_stored_message(
            "+351910000001",
            "Ana Martins",
            false,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            msg("+351910000001:3000", "+351910000001", "in", "para editar", "received"),
        );
        let replayed = s.apply_edit(&n4).expect("edit replay applied");
        assert_eq!(replayed.text, "para editar (editado 2)");
        assert_eq!(
            replayed.edit_history.as_ref().unwrap().len(),
            3,
            "replay da mesma edição não duplica histórico"
        );
        // Edição sem alvo local: None, sem inventar mensagem/histórico.
        let orphan_env = json!({"sourceNumber": "+351910000001", "timestamp": 9000,
            "editMessage": {"targetSentTimestamp": 9999999, "dataMessage": {"timestamp": 9000, "message": "órfã"}}});
        let n5 = normalize_envelope(&orphan_env, &opts).unwrap();
        assert!(s.apply_edit(&n5).is_none());
        // Persistência: editHistory sobrevive a save/load do bridge-store.json.
        assert!(s.save_now());
        let reloaded = Store::load(dir.clone());
        let stored = reloaded
            .messages_by_conv
            .get("+351910000001")
            .unwrap()
            .iter()
            .find(|m| m.id.ends_with(":3000"))
            .expect("mensagem editada persistida");
        assert_eq!(stored.edit_history.as_ref().unwrap().len(), 3);
        assert_eq!(stored.text, "para editar (editado 2)");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn conversations_preview_last_visible_and_members() {
        let dir = temp_session("convs");
        let mut s = Store::load(dir.clone());
        s.remember_contact(
            &json!({"number": "+351910000001", "uuid": "uuid-ana", "name": "Ana Martins"}),
        );
        s.remember_group(&json!({"id": "grp1", "name": "Equipa Signal", "members": ["+351910000001", "+351910000002"]}));
        s.remember_contact(&json!({"number": "+351910000002", "name": "Bruno Profile"}));
        s.apply_stored_message(
            "+351910000001",
            "Ana Martins",
            false,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            msg(
                "+351910000001:1000",
                "+351910000001",
                "in",
                "primeira",
                "received",
            ),
        );
        let mut tomb = msg(
            "+351910000001:2000",
            "+351910000001",
            "in",
            "[mensagem apagada]",
            "received",
        );
        tomb.deleted = Some(true);
        s.apply_stored_message(
            "+351910000001",
            "Ana Martins",
            false,
            Some("+351910000001".into()),
            Some("+351910000001".into()),
            tomb,
        );
        let convs = s.conversations_list(&["+351910000099".to_string()], "Eu");
        let ana = convs
            .iter()
            .find(|c| c.external_id == "+351910000001")
            .expect("ana conv");
        assert_eq!(
            ana.last_preview, "primeira",
            "preview skips the deleted tombstone"
        );
        let grp = convs
            .iter()
            .find(|c| c.external_id == "grp1")
            .expect("group conv");
        assert_eq!(grp.kind, "group");
        let member_names: Vec<&str> = grp
            .members
            .as_ref()
            .unwrap()
            .iter()
            .map(|m| m.name.as_str())
            .collect();
        assert_eq!(member_names, vec!["Ana Martins", "Bruno Profile"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn conversations_skip_self_contact_ghost() {
        let dir = temp_session("self-ghost");
        let mut s = Store::load(dir.clone());
        s.remember_contact(&json!({"uuid": "self-uuid", "name": "Sérgio Gabriel"}));
        s.remember_contact(
            &json!({"number": "+351969898075", "uuid": "sofia-uuid", "name": "Sofia"}),
        );
        s.apply_stored_message(
            "+351969898075",
            "Sofia",
            false,
            Some("+351969898075".into()),
            Some("+351969898075".into()),
            msg(
                "+351969898075:1000",
                "+351969898075",
                "in",
                "bom dia",
                "received",
            ),
        );
        // Versões antigas criavam a conversa fantasma a partir do contacto próprio.
        let legacy = s.conversations_list(&[], "Eu");
        assert!(legacy.iter().any(|c| c.external_id == "self-uuid"));
        let convs = s.conversations_list(&["self-uuid".to_string()], "Eu");
        assert_eq!(convs.len(), 1, "só a conversa real fica visível");
        assert_eq!(convs[0].external_id, "+351969898075");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
