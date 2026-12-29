//! Signal backend trait (Wave 3 = presage implementation).
//!
//! The dispatch layer (`server.rs`) owns all bridge-store semantics and
//! validation, exactly like the `server.mjs` handlers do before calling the
//! signal-cli RPC. The backend is only the transport to Signal itself:
//! send/edit/delete/react/typing/read-receipts/media bytes/auth state.
//!
//! Wave 1 ships [`UnlinkedBackend`]: an honest placeholder that serves
//! the imported `bridge-store.json` history but cannot talk to Signal.
//! Wave 3 adds the real presage implementation (`backend_presage.rs`,
//! cargo feature `presage`). No faked Signal client.

use std::fmt;
use std::future::Future;

#[cfg(test)]
use std::collections::HashMap;
#[cfg(test)]
use std::sync::Mutex;

#[derive(Debug, Clone)]
pub struct BridgeError {
    pub message: String,
    pub status: u16,
}

impl BridgeError {
    pub fn new(message: impl Into<String>, status: u16) -> Self {
        Self {
            message: message.into(),
            status,
        }
    }
}

impl fmt::Display for BridgeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for BridgeError {}

pub type BridgeResult<T> = Result<T, BridgeError>;

/// `requireLoggedIn` from server.mjs:927 — status **409** when not logged
/// in (coordinator decision, Wave 3; this replaces the Wave-1 skeleton's
/// 502). The PT message is unchanged from the skeleton.
pub fn require_logged_in(logged_in: bool) -> BridgeResult<()> {
    if logged_in {
        Ok(())
    } else {
        Err(BridgeError::new(
            "Signal ainda não ligado — abre a extensão e faz login com QR",
            409,
        ))
    }
}

#[derive(Debug, Clone)]
pub struct AuthStatus {
    pub state: String,
    pub detail: String,
    pub account_label: Option<String>,
}

#[derive(Debug, Clone)]
pub struct MediaBytes {
    pub buffer: Vec<u8>,
    pub content_type: String,
    pub filename: Option<String>,
}

#[derive(Debug, Clone)]
pub struct QuoteRequest {
    pub timestamp: i64,
    pub author: String,
    pub message_plain: String,
}

#[derive(Debug, Clone)]
pub struct SendRequest {
    pub external_id: String,
    pub is_group: bool,
    /// Plain text (manifest markers already stripped) + native styles.
    pub text_plain: String,
    pub text_styles: Vec<String>,
    pub attachment_data_uris: Vec<String>,
    pub quote: Option<QuoteRequest>,
}

#[derive(Debug, Clone)]
pub struct EditRequest {
    pub external_id: String,
    pub is_group: bool,
    pub text_plain: String,
    pub text_styles: Vec<String>,
    pub edit_timestamp: i64,
}

#[derive(Debug, Clone)]
pub struct DeleteRequest {
    pub external_id: String,
    pub is_group: bool,
    pub target_timestamp: i64,
}

#[derive(Debug, Clone)]
pub struct ReactRequest {
    pub external_id: String,
    pub is_group: bool,
    pub emoji: String,
    pub target_author: String,
    pub target_timestamp: i64,
}

#[derive(Debug, Clone)]
pub struct TypingRequest {
    pub external_id: String,
    pub is_group: bool,
    pub stop: bool,
}

#[derive(Debug, Clone)]
pub struct ReadGroup {
    pub author: String,
    pub timestamps: Vec<i64>,
}

/// Where an attachment lives, for backends that need a recipient/group
/// context to download it (signal-cli `getAttachment` parity).
#[derive(Debug, Clone, Default)]
pub struct MediaContext {
    pub recipient: Option<String>,
    pub group_id: Option<String>,
}

pub trait SignalBackend: Send + Sync {
    fn is_logged_in(&self) -> bool;
    /// My account number (canonical id), for quote/receipt resolution.
    fn my_number(&self) -> Option<String> {
        None
    }
    /// All my ids (aci/uuid/number), for alias resolution.
    fn my_ids(&self) -> Vec<String> {
        self.my_number().into_iter().collect()
    }
    /// Display name for my own messages/quotes; falls back to "Eu".
    fn my_name(&self) -> String {
        "Eu".to_string()
    }
    /// Signal profile name when known (distinct from the generic my_name).
    fn own_profile_name(&self) -> Option<String> {
        None
    }
    /// The capabilities payload lists `media.file` when the backend can
    /// serve attachment bytes (handlers.getMedia parity in bridge-server).
    fn supports_media_file(&self) -> bool {
        true
    }

    // RPITIT with explicit + Send bounds: axum handlers require Send
    // futures, and plain `async fn` in traits does not guarantee that.
    fn status(&self) -> impl Future<Output = BridgeResult<AuthStatus>> + Send;
    /// Returns the provisioning URI, or None when there is nothing to show.
    fn qr(&self) -> impl Future<Output = BridgeResult<Option<String>>> + Send;
    fn cookie(&self) -> impl Future<Output = BridgeResult<AuthStatus>> + Send {
        async move {
            Err(BridgeError::new(
                "o Signal liga-se por QR, não por cookie",
                400,
            ))
        }
    }
    fn logout(&self) -> impl Future<Output = BridgeResult<()>> + Send {
        async move { Ok(()) }
    }

    /// Sends a message; returns the Signal timestamp assigned to it.
    fn send_message(&self, req: SendRequest) -> impl Future<Output = BridgeResult<i64>> + Send;
    fn edit_message(&self, req: EditRequest) -> impl Future<Output = BridgeResult<()>> + Send;
    fn delete_message(&self, req: DeleteRequest) -> impl Future<Output = BridgeResult<()>> + Send;
    fn react(&self, req: ReactRequest) -> impl Future<Output = BridgeResult<()>> + Send;
    fn typing(&self, req: TypingRequest) -> impl Future<Output = BridgeResult<()>> + Send;
    fn read_receipts(
        &self,
        groups: Vec<ReadGroup>,
    ) -> impl Future<Output = BridgeResult<()>> + Send;
    fn get_media<'a>(
        &'a self,
        id: &'a str,
        context: &'a MediaContext,
    ) -> impl Future<Output = BridgeResult<Option<MediaBytes>>> + Send + 'a;
}

/// Wave-1 placeholder: no Signal client is linked yet (presage lands in
/// Wave 3). History from the imported store is still served by dispatch.
///
/// - status: `logged_out` with an honest detail (re-link required)
/// - qr: 501 (nothing to provision with)
/// - cookie: 400 (Signal links by QR), via the trait default
/// - send/edit/delete/react: 409 not-logged-in (requireLoggedIn parity);
///   dispatch checks `is_logged_in` first, so these are belt-and-braces
/// - typing/read: dispatch never calls the backend while unlinked and
///   returns `{ok:true}`; these methods are also harmless no-ops
/// - get_media: reads only hit the on-disk cache in dispatch; the backend
///   itself has no bytes to fetch
#[derive(Debug, Default)]
pub struct UnlinkedBackend;

impl UnlinkedBackend {
    pub fn new() -> Self {
        Self
    }
    fn not_linked<T>() -> BridgeResult<T> {
        require_logged_in(false).map(|_| unreachable!())
    }
}

impl SignalBackend for UnlinkedBackend {
    fn is_logged_in(&self) -> bool {
        false
    }

    async fn status(&self) -> BridgeResult<AuthStatus> {
        Ok(AuthStatus {
            state: "logged_out".to_string(),
            detail:
                "Rust sidecar has no Signal client yet (presage not integrated) — re-link required; imported history is served locally"
                    .to_string(),
            account_label: None,
        })
    }

    async fn qr(&self) -> BridgeResult<Option<String>> {
        Err(BridgeError::new(
            "Signal não ligado nesta build Rust — presage ainda não integrado; re-link necessário depois da integração",
            501,
        ))
    }

    async fn send_message(&self, _req: SendRequest) -> BridgeResult<i64> {
        Self::not_linked()
    }
    async fn edit_message(&self, _req: EditRequest) -> BridgeResult<()> {
        Self::not_linked()
    }
    async fn delete_message(&self, _req: DeleteRequest) -> BridgeResult<()> {
        Self::not_linked()
    }
    async fn react(&self, _req: ReactRequest) -> BridgeResult<()> {
        Self::not_linked()
    }
    async fn typing(&self, _req: TypingRequest) -> BridgeResult<()> {
        Ok(())
    }
    async fn read_receipts(&self, _groups: Vec<ReadGroup>) -> BridgeResult<()> {
        Ok(())
    }
    async fn get_media(
        &self,
        _id: &str,
        _context: &MediaContext,
    ) -> BridgeResult<Option<MediaBytes>> {
        Ok(None)
    }
}

/// Test double: records every backend call as a compact string, hands out
/// synthetic timestamps, and serves media from an in-memory map.
#[cfg(test)]
#[derive(Debug)]
pub struct FakeBackend {
    pub logged_in: bool,
    pub my_number: Option<String>,
    pub my_name: String,
    pub my_ids: Vec<String>,
    pub own_profile_name: Option<String>,
    pub calls: Mutex<Vec<String>>,
    pub media: Mutex<HashMap<String, MediaBytes>>,
    next_ts: Mutex<i64>,
}

#[cfg(test)]
impl FakeBackend {
    pub fn new(logged_in: bool) -> Self {
        Self {
            logged_in,
            my_number: Some("+351910000099".to_string()),
            my_name: "Eu".to_string(),
            my_ids: vec!["fake-aci".to_string(), "+351910000099".to_string()],
            own_profile_name: None,
            calls: Mutex::new(Vec::new()),
            media: Mutex::new(HashMap::new()),
            next_ts: Mutex::new(1_890_000_000_000),
        }
    }
    pub fn calls_snapshot(&self) -> Vec<String> {
        self.calls.lock().expect("calls lock").clone()
    }
    fn record(&self, msg: String) {
        self.calls.lock().expect("calls lock").push(msg);
    }
    fn tick(&self) -> i64 {
        let mut ts = self.next_ts.lock().expect("ts lock");
        *ts += 1000;
        *ts
    }
}

#[cfg(test)]
impl SignalBackend for FakeBackend {
    fn is_logged_in(&self) -> bool {
        self.logged_in
    }
    fn my_number(&self) -> Option<String> {
        self.my_number.clone()
    }
    fn my_ids(&self) -> Vec<String> {
        self.my_ids.clone()
    }
    fn my_name(&self) -> String {
        self.my_name.clone()
    }
    fn own_profile_name(&self) -> Option<String> {
        self.own_profile_name.clone()
    }

    async fn status(&self) -> BridgeResult<AuthStatus> {
        Ok(AuthStatus {
            state: if self.logged_in {
                "logged_in"
            } else {
                "logged_out"
            }
            .to_string(),
            detail: "fake backend".to_string(),
            account_label: self.my_number.clone(),
        })
    }
    async fn qr(&self) -> BridgeResult<Option<String>> {
        Ok(Some("sgnl://linkdevice?uuid=fake".to_string()))
    }
    async fn send_message(&self, req: SendRequest) -> BridgeResult<i64> {
        require_logged_in(self.logged_in)?;
        let text = req.text_plain.clone();
        self.record(format!(
            "send ext={} group={} text={text} styles={:?} atts={} quote={:?}",
            req.external_id,
            req.is_group,
            req.text_styles,
            req.attachment_data_uris.len(),
            req.quote
                .as_ref()
                .map(|q| format!("{}:{}:{}", q.timestamp, q.author, q.message_plain)),
        ));
        Ok(self.tick())
    }
    async fn edit_message(&self, req: EditRequest) -> BridgeResult<()> {
        require_logged_in(self.logged_in)?;
        self.record(format!(
            "edit ext={} group={} ts={} text={} styles={:?}",
            req.external_id, req.is_group, req.edit_timestamp, req.text_plain, req.text_styles
        ));
        Ok(())
    }
    async fn delete_message(&self, req: DeleteRequest) -> BridgeResult<()> {
        require_logged_in(self.logged_in)?;
        self.record(format!(
            "delete ext={} group={} ts={}",
            req.external_id, req.is_group, req.target_timestamp
        ));
        Ok(())
    }
    async fn react(&self, req: ReactRequest) -> BridgeResult<()> {
        require_logged_in(self.logged_in)?;
        self.record(format!(
            "react ext={} group={} emoji={} author={} ts={}",
            req.external_id, req.is_group, req.emoji, req.target_author, req.target_timestamp
        ));
        Ok(())
    }
    async fn typing(&self, req: TypingRequest) -> BridgeResult<()> {
        self.record(format!(
            "typing ext={} group={} stop={}",
            req.external_id, req.is_group, req.stop
        ));
        Ok(())
    }
    async fn read_receipts(&self, groups: Vec<ReadGroup>) -> BridgeResult<()> {
        for g in &groups {
            self.record(format!("read author={} ts={:?}", g.author, g.timestamps));
        }
        Ok(())
    }
    async fn get_media(
        &self,
        id: &str,
        context: &MediaContext,
    ) -> BridgeResult<Option<MediaBytes>> {
        self.record(format!(
            "getMedia id={id} recipient={:?} group={:?}",
            context.recipient, context.group_id
        ));
        Ok(self.media.lock().expect("media lock").get(id).cloned())
    }
}
