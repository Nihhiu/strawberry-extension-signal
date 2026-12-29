# Presage spike (Wave 1-A) — Rust Signal sidecar feasibility

Date of spike: 2026-12-29. Machine: Windows, `x86_64-pc-windows-msvc`,
cargo/rustc **1.95.0**. Scratch: `%LOCALAPPDATA%\Temp\opencode\presage-spike\`
(clones + three throwaway cargo projects; nothing in either repo was changed
except this file).

Verdict up front: **GO for a plain-sqlite presage build**, with one condition —
`protoc` must be on PATH at build time (dev machine and CI). As-is on this
machine without protoc the build fails immediately (verbatim errors below).
The default SQLCipher store does **not** build on this Windows machine
(missing OpenSSL); the plain-sqlite configuration builds, links, and runs
(debug *and* release), with no cmake/clang/OpenSSL/perl needed.

## 1. Upstream state (verified by cloning, 2026-12-29)

| Repo | Default branch HEAD | Date | Notes |
|---|---|---|---|
| `whisperfish/presage` | `ce0802f902dfab4ab44111edef0e6a1b25cd0331` ("fix(manager): ack envelopes the receive loop drops (#537)") | 2026-12-22 | version `0.8.0-dev` (unreleased). Last tag `v0.7.0` = `d3a760088617b657b41ccd4f43e4629e3c3188ac`, 2025-05-14 — stale, do not pin the tag. |
| `whisperfish/libsignal-service-rs` | `e4b545d588102fb21782c88cfef8e2e9f29d45d4` ("feat: envelope ack handle (#442)") | 2026-12-11 | presage pins exactly this rev (`presage/Cargo.toml:15`). |
| `signalapp/libsignal` (via libsignal-service-rs) | tag `v0.108.2` = `956e1cab…` (as resolved by cargo) | — | `libsignal-service-rs/Cargo.toml:13-22` pins `libsignal-protocol/-core/-account-keys/-net/-net-grpc`, `signal-crypto`, `zkgroup`, `usernames` all at tag `v0.108.2`. This is current upstream libsignal — no fork needed for a newer libsignal. |

Editions/MSRV:

- `presage` edition 2021; `presage-store-sqlite` edition **2024**;
  `libsignal-service` edition 2021.
- No `rust-version` fields anywhere. libsignal-service-rs README states
  MSRV **Rust 1.93.1** (dictated by `libsignal-protocol`), and its CI
  (`.github/workflows/ci.yaml:49`) builds a `1.93.1` toolchain leg.
  Our rustc 1.95.0 satisfies this (proven by the builds below).
- Upstream presage CI (`.github/workflows/build.yml`): ubuntu-latest,
  stable Rust, `apt-get install -y protobuf-compiler`, then
  `cargo build --all-targets --all-features` + tests. That is the
  reference CI recipe (note `--all-features` there includes `cdsi`).

Forks checked:

- `fifteenlabs/presage` HEAD `cadd3a5cca421832222c9832311dc773ff5ed506`
  (2026-12-28) and `fifteenlabs/libsignal-service-rs` HEAD
  `82f4f6bd9e15a87a6f4d9a07f710a5ce8604e157` (2026-12-28) are actively
  developed, but their pinning is tangled for downstream use:
  `fifteen-presage/presage/Cargo.toml:15` pins whisperfish
  libsignal-service-rs rev `d85018fa2cdf02eb0f818d4564cf1e06c5aa7aa0`
  (2026-11-22, "Rework pre-key management (#462)") — verified by fetch
  from whisperfish: that rev is **not** an ancestor of whisperfish main
  (unmerged branch), and the `backups` feature fifteenlabs enables on it
  does not exist at that rev. It only resolves because
  `fifteen-presage/Cargo.toml:13-14` patches libsignal-service (git-source
  patch) to fifteenlabs' own fork rev `82f4f6b…`, which adds a `backups`
  feature (`libsignal-message-backup`, also at libsignal `v0.108.2`).
  Consumers would have to copy that patch into their root manifest.
  The added value (message backups, blocked-list fields) is not needed
  for our manifest capabilities. **Not recommended; also not build-tested
  by this spike (see UNVERIFIED).**
- `johnsideserf/siggy` (terminal Signal client) is today a signal-cli
  JSON-RPC wrapper; its RFC #635 (2026-07-06, open) proposes an optional
  native presage backend behind a Cargo feature and relicensed to
  AGPL-3.0 in preparation. Ecosystem signal that presage is the path,
  but siggy is not evidence of a shipped presage build.
- crates.io: as the coordinator already verified, crates.io `presage` /
  `libsignal-service` are unrelated/not usable; presage is a git-only
  dependency. Our builds used git deps (confirmed in cargo output).

### Recommended pin

```toml
presage = { git = "https://github.com/whisperfish/presage", rev = "ce0802f902dfab4ab44111edef0e6a1b25cd0331" }
presage-store-sqlite = { git = "https://github.com/whisperfish/presage", rev = "ce0802f902dfab4ab44111edef0e6a1b25cd0331", default-features = false }
# plus, to enable sqlx's sqlite driver (see §4):
sqlx = { version = "0.9.0", features = ["sqlite", "runtime-tokio"] }
```

That pin transitively fixes libsignal-service-rs
`e4b545d588102fb21782c88cfef8e2e9f29d45d4` → signalapp/libsignal
`v0.108.2` (`956e1cab…`).

## 2. Build attempt (real runs on this machine)

Machine facts (measured): cargo/rustc 1.95.0 (host `x86_64-pc-windows-msvc`);
`protoc`, `clang`, `cmake`, `perl`, `nasm`, `ninja`, `pkg-config` **not** on
PATH; no OpenSSL install (`OPENSSL_DIR` unset, no `C:\Program Files\OpenSSL*`,
no vcpkg openssl). Correction to the coordinator's note: MSVC is present
but off-PATH — VS 2022 BuildTools with MSVC `14.44.35207`
(`…\VC\Tools\MSVC\14.44.35207\bin\Hostx64\x64\cl.exe`) and Windows SDK
10.0.26100. The `cc` crate finds it (proven below).

Scratch project `spike-build/` (tiny bin naming `presage::Manager` +
`presage_store_sqlite::SqliteStore` types), deps pinned as in §1 but with
store **default features** first.

### Run 1 — as-is on this machine: `cargo fetch` OK, `cargo build` fails on missing protoc

```
cargo fetch   →  Updating git repository `https://github.com/whisperfish/presage` …
                 Locking 450 packages to latest compatible versions
                 FETCH_EXIT=0
cargo build   →  BUILD_EXIT=101
```

Resolution against the pinned rev works (450 packages). First real errors,
verbatim (from `spike-build/build1.log`):

```
error: failed to run custom build command for `spqr v1.7.0 (https://github.com/signalapp/SparsePostQuantumRatchet.git?tag=v1.7.0#3a69df8f)`
  thread 'main' (25592) panicked at C:\Users\Gabriel\.cargo\git\checkouts\sparsepostquantumratchet-b58d7f56e3645ccd\3a69df8\build.rs:9:10:
  Protobufs in src are valid: Custom { kind: NotFound, error: "Could not find `protoc`. If `protoc` is installed, try setting the `PROTOC` environment variable to the path of the `protoc` binary. Try installing `protobuf-compiler` or `protobuf` using your package manager. It is also available at https://github.com/protocolbuffers/protobuf/releases   For more information: https://docs.rs/prost-build/#sourcing-protoc" }

error: failed to run custom build command for `libsignal-protocol v0.1.0 (https://github.com/signalapp/libsignal?tag=v0.108.2#956e1cab)`
  thread 'main' (23664) panicked at C:\Users\Gabriel\.cargo\git\checkouts\libsignal-2a193a9867decbc4\956e1ca\rust\protocol\build.rs:18:10:
  Protobufs in src are valid: Custom { kind: NotFound, error: "Could not find `protoc`. …" }
```

How far it got: ~200 crates compiled (including `libsignal-core`,
`signal-crypto`, aws-lc-sys C build and a plain-sqlite `libsqlite3-sys`
unit) before cargo aborted on the two protoc build scripts. Full log:
scratch `spike-build/build1.log`.

### Run 2 — scratch-local protoc (no system install): SQLCipher unit fails on OPENSSL_DIR

Downloaded `protoc-25.1-win64.zip` into scratch only
(`tools\protoc-25.1\bin\protoc.exe`, process-local `PROTOC` env; nothing
installed system-wide, no winget). `cargo build` then failed on the
store's default `bundled-sqlcipher` feature (verbatim, `build2.log`):

```
error: failed to run custom build command for `libsqlite3-sys v0.36.0`
  thread 'main' (10100) panicked at C:\Users\Gabriel\.cargo\registry\src\index.crates.io-1949cf8c6b5b557f\libsqlite3-sys-0.36.0\build.rs:172:29:
  Missing environment variable OPENSSL_DIR or OPENSSL_DIR is not set
```

Note: the crates.io `libsqlite3-sys 0.36.0` was used, **not** whisperfish's
rusqlite fork — presage's `[patch.crates-io]` for the fork lives in the
presage workspace root (`presage/Cargo.toml:11`) and does not apply to
downstream consumers unless copied into the consumer's root manifest.
(Checking the fork at the patched rev `2a42b335…` shows its build.rs has
the same Windows `OPENSSL_DIR` panic unless the vendored-openssl or
custom-crypto features are used; see §4.)

### Run 3 — plain sqlite: builds and runs (debug + release)

Scratch project `spike-plain/`: store dep with `default-features = false`
plus a direct `sqlx = { version = "0.9.0", features = ["sqlite", "runtime-tokio"] }`
to enable sqlx's sqlite driver by feature unification (the store crate
exposes no plain-sqlite feature of its own; its `bundled-sqlcipher` feature
is what normally enables `sqlx/sqlite`).

First retry error (verbatim, `build-plain.log`) — a second protoc lookup
that ignores the `PROTOC` env var and searches PATH:

```
error: failed to run custom build command for `libsignal-account-keys v0.1.0 (https://github.com/signalapp/libsignal?tag=v0.108.2#956e1cab)`
  thread 'main' (21500) panicked at …\protobuf-parse-3.7.2\src\protoc\command.rs:174:17:
  protoc binary not found: cannot find binary path
```

With the scratch protoc dir prepended to this process's PATH only:

```
cargo build           →  Compiling presage v0.8.0-dev (https://github.com/whisperfish/presage?rev=ce0802f9…)
                         Compiling presage-store-sqlite v0.8.0-dev (…)
                         Finished `dev` profile [unoptimized + debuginfo] target(s) in 18.05s   (incremental segment)
                         PLAIN2_EXIT=0
.\target\debug\presage-spike-build.exe   →  "presage spike build ok", exit 0

cargo build --release →  Finished `release` profile [optimized] target(s) in 1m 17s   RELEASE_EXIT=0
.\target\release\presage-spike-build.exe →  "presage spike build ok", exit 0
```

So on this machine the plain configuration needed **only**: Rust ≥1.93.1
(have 1.95.0), `protoc` on PATH, and a C compiler for `cc` (MSVC 14.44
found off-PATH). It did **not** need cmake, clang/libclang, OpenSSL, perl,
or nasm (all absent) — aws-lc-sys (rustls `aws-lc-rs` provider, pulled by
libsignal-service) built and linked its static lib without them here.
sqlx compile-time macros worked without `DATABASE_URL` (the crate's
checked-in `.sqlx/` offline cache, 142 files).

### Verdict

- **This machine: GO (plain sqlite) / NO-GO (default SQLCipher, and NO-GO
  for anything without protoc).** Without protoc the first build error is
  the verbatim prost-build panic above. To build locally, Wave 3 needs
  either (a) protoc installed/on PATH, or (b) fetch a protoc binary in CI/
  dev setup (as done here in scratch). Shipping users do not need protoc —
  only builders.
- **CI (GitHub Actions ubuntu): GO.** `apt-get install -y protobuf-compiler`
  (exactly what upstream presage CI does) plus the runner's preinstalled
  gcc/clang/cmake covers the `cc` builds; for the plain-sqlite feature set
  cmake/clang aren't even exercised by our Windows run. Pin Rust stable
  ≥1.93.1 (use current stable). If CI ever builds the default
  `bundled-sqlcipher` feature on Windows runners it will additionally need
  an MSVC-compatible OpenSSL with `OPENSSL_DIR` set — another reason to
  use plain sqlite (§4).
- Coordinator's skeleton constraint ("default build must compile without
  protoc/clang/cmake") is **not achievable** for any presage-linked build:
  prost-build in `spqr`/`libsignal-protocol`/`libsignal-service` requires
  protoc unconditionally. The skeleton's no-presage default build is
  unaffected; the `presage` feature build needs protoc in the builder
  environment. Release-profile builds must also keep the workspace
  `[profile.dev.package.libcrux-ml-kem] opt-level = 3` workaround in mind
  (presage root Cargo.toml:5-7) — debug-only stack-overflow risk if a
  consumer builds dev profile without it; copy that profile snippet.

## 3. Capability coverage vs manifest (`com.strawberry.signal` v0.3.0)

Paths below are relative to the presage clone root at the pinned rev.
"Send via construction" means: there is no dedicated Manager helper, but the
wire type is a `DataMessage`/`ContentBody` field the caller sets and passes
to `Manager::send_message` (`presage/src/manager/registered.rs:1278`) or
`send_message_to_group` (`registered.rs:1464`), both taking
`impl Into<ContentBody>` (libsignal-service `src/content.rs:153,216-227`).
Receive side: `Manager::receive_messages` (`registered.rs:672`) yields
`Received::Content(Box<Content>)` for every decrypted content (the loop
yields the content at `registered.rs:1167` regardless of internal store
decisions), so the sidecar sees edits/deletes/typing/receipts as received.

| Manifest capability | Grade | API / evidence |
|---|---|---|
| QR link (secondary device) | **COVERED** | `Manager::<S, Linking>::link_secondary_device(store, SignalServers::Production, device_name, oneshot::Sender<Url>)` — `presage/src/manager/linking.rs:64`; QR URL delivered on the channel, then syncs Storage Service. Resume: `Manager::load_registered` (`registered.rs:203`). |
| `sendText` | **COVERED** | `send_message(recipient, impl Into<ContentBody>, timestamp)` (`registered.rs:1278`); groups: `send_message_to_group(master_key, …)` (`registered.rs:1464`). |
| `media` | **COVERED** | Send: `upload_attachment` / `upload_attachments` (`registered.rs:1431,1444`) → `AttachmentPointer`s on the `DataMessage`. Receive: `get_attachment(&AttachmentPointer) -> Vec<u8>` downloads+decrypts (`registered.rs:1659`). |
| `voiceNotes` | **COVERED** | No separate function: `AttachmentSpec { content_type: "audio/…", voice_note: Some(true), .. }` (libsignal-service `src/sender.rs:80-85`); wire flag `AttachmentPointer.Flags.VOICE_MESSAGE = 1` (`protobuf/SignalService.proto:892-897`). Receive: pointer `flags`/`contentType` on the incoming message. |
| `reactions` | **COVERED** (send via construction) | Receive: `DataMessage.reaction: Option<Reaction{emoji, remove, targetAuthorAci(Binary), targetSentTimestamp}>` (`SignalService.proto:338-345,431`; parsed in `presage-cli/src/main.rs:514-537`). Send: set `reaction` on the `DataMessage` passed to `send_message`. |
| `reply` (quote) | **COVERED** (send via construction) | `DataMessage.quote: Option<Quote{id, authorAci(Binary), text, attachments, bodyRanges, type}>` (`SignalService.proto:239-260,425`; receive parsed `presage-cli/src/main.rs:503-513`). |
| `edit` | **COVERED** | Send: `ContentBody::EditMessage(EditMessage{target_sent_timestamp, data_message})` (`SignalService.proto:978-981`, `content.rs:163`) via `send_message`. Receive: `ContentBody::EditMessage` and `SyncMessage::Sent.edit_message` both surface to the caller (`registered.rs:2785-2800`). Sidecar must apply the edit onto its own `bridge-store.json` history. |
| `delete` (remote delete-for-everyone) | **COVERED** (send via construction) | Send: `DataMessage.delete: Option<Delete{targetSentTimestamp}>` (field 17, `SignalService.proto:347-349,432`). Receive: presage's store replaces the target with a `NullMessage` tombstone (`registered.rs:2703-2729`) **and** the receive stream still yields the original delete content (`registered.rs:1167`), so the sidecar can emit a delete event to the UI. Local delete-for-me sync also handled (`registered.rs:2741-2784`). |
| `typing` | **PARTIAL** | Receive: `ContentBody::TypingMessage` is yielded (deliberately not saved, `registered.rs:2830-2833`); parsed by CLI (`presage-cli/src/main.rs:593`). Send: **no helper** — construct `TypingMessage{timestamp, action: STARTED/STOPPED, groupId?}` (`SignalService.proto:462-471`) and pass to `send_message`. Risks: presage's `send_message` hardcodes `online_only = false` (`registered.rs:1287,1323`), and there is no in-repo example of sending typing. Current bridge sends typing incl. groups (`server.mjs:1340-1362`). On-device behavior **UNVERIFIED** (see §7). `set_typing_indicators` (`manager/settings.rs:40`) is only the privacy toggle. |
| `readReceipts` | **PARTIAL** | Receive: `ContentBody::ReceiptMessage{type: DELIVERY/READ/VIEWED, timestamp[]}` (`SignalService.proto:451-460`; CLI `presage-cli/src/main.rs:594-603`). Delivery receipts are auto-sent by the receive loop (`registered.rs:2511-2541`). Send READ on demand: **no public helper** — the internal `send_receipt` is private (`registered.rs:368`, used for Delivery and story Viewed). Construct `ReceiptMessage` and pass to `send_message` (same internal `MessageSender` path); current bridge groups READ receipts by author (`server.mjs:1363ff`). On-device behavior **UNVERIFIED**. `set_read_receipts` (`manager/settings.rs:24`) is the privacy toggle. |
| `groups` (list; create not in current bridge) | **COVERED list / PARTIAL create** | List: `store.groups()` / `store.group(key)` (`presage/src/store/mod.rs:322,325`) populated by `sync_from_storage_service()` (`registered.rs:654`); `thread_title` (`registered.rs:2032`). Send to group: COVERED (`send_message_to_group`). Create: libsignal-service has `GroupsManager::create_group` (`libsignal-service-rs/src/groups_v2/manager.rs:268`) but presage's `Manager` exposes **no** create-group wrapper — would need lss-level wiring in Wave 3 if ever required (current bridge only lists/syncs groups). |
| contacts / profiles (via Storage Service) | **COVERED** | `store.contacts()` / `contact_by_id` (`store/mod.rs:301,306`); `retrieve_profile`, `retrieve_profile_by_uuid`, `retrieve_profile_avatar_by_uuid`, `retrieve_group_avatar` (`registered.rs:438,444,594,536`); all synced by `sync_from_storage_service`. Phone-number discovery (`discover_contacts_by_phone_number`, `registered.rs:1231`) is `cfg(feature="cdsi")` only — **MISSING** in the recommended no-cdsi build, by design; the bridge addresses contacts by serviceId/UUID from sync, so this is acceptable (revisit only if phone→UUID lookup is ever needed). |
| stories / stickers | present (`stories()`, `mark_story_viewed`, sticker APIs `registered.rs:1712ff,1858ff`) — irrelevant to the manifest, ignored. | — |

One receive-loop contract Wave 3 must honor (doc comment
`registered.rs:665-671`): process the stream until `Received::QueueEmpty`
before allowing sends, so session/prekey updates land first.

## 4. Store decision: plain sqlite vs SQLCipher

`presage-store-sqlite` (`presage/presage-store-sqlite/Cargo.toml:7-11`)
features: `default = ["bundled-sqlcipher"]`, `unbundled-sqlcipher`, and
`cdsi` (= `presage/cdsi` + `libsqlite3-sys/bundled-sqlcipher-custom-crypto`).
There is **no plain-sqlite feature**; plain sqlite is obtained with
`default-features = false` plus enabling sqlx's `sqlite` driver from the
consumer side (feature unification — exactly what Run 3 did and proved).

| Option | Build needs (Windows) | Encryption at rest | Verdict here |
|---|---|---|---|
| **Plain sqlite** (`SqliteStore::open(url, trust)`, `presage-store-sqlite/src/lib.rs:44`) | C compiler for `cc` only (MSVC found off-PATH). **Builds today** (Run 3, debug+release). | None. `open_with_passphrase` sets `PRAGMA key` (`lib.rs:51-67`) which has no cipher to act on in a plain build — do not pass a passphrase and claim encryption. | **Recommended for v1.** |
| `bundled-sqlcipher` (default, crates.io or whisperfish fork) | OpenSSL dev install + `OPENSSL_DIR` env (hard panic on Windows otherwise — Run 2 verbatim; fork build.rs at `2a42b335` has the same Windows panic). | SQLCipher with passphrase via `open_with_passphrase`. | NO-GO on this machine; extra builder burden in CI (Windows runners need MSVC OpenSSL). |
| `bundled-sqlcipher-vendored-openssl` (whisperfish fork only) | Builds OpenSSL from source (`openssl-src`): needs perl (+ typically nasm) on Windows — absent here. | SQLCipher, self-contained. | UNVERIFIED (not attempted); heavy. |
| `bundled-sqlcipher-custom-crypto` (fork; Rust crypto provider) | No OpenSSL, but in presage-store-sqlite this feature is only reachable via `cdsi`, which also pulls `libsignal-net` (boringssl native build stack) — the heaviest option. | SQLCipher with Rust provider. | UNVERIFIED (not attempted); revisit only if `cdsi` is ever required. |
| `unbundled-sqlcipher` | System SQLCipher dev library — not a normal Windows install. | SQLCipher. | Not viable Windows-first. |

**Recommendation: plain sqlite for the Windows-first desktop sidecar.**
The session dir already lives under the user's profile (same trust boundary
as today's signal-cli data dir and the accepted forced re-link); the store
format is presage's own and is incompatible with the signal-cli data dir
(accepted). If at-rest encryption becomes a requirement, the upgrade path
is the custom-crypto SQLCipher variant — but that decision should be made
with eyes open about the `cdsi`/libsignal-net build stack it drags in.
Note the plain build links `libsqlite3-sys 0.36.0` from crates.io; the
whisperfish fork patch (`presage/Cargo.toml:11`, rev `2a42b335…`) is only
needed for the custom-crypto feature and was not required (or used) here.

## 5. Runtime hosts (for future manifest network permissions)

From `libsignal-service-rs/src/configuration.rs:239-250`
(`SignalServers::Production`, mirroring Signal-Desktop production config):

| Host | Role in presage/lss |
|---|---|
| `chat.signal.org` | service_url — REST push service + identified/unidentified WebSocket (`wss://chat.signal.org/…`) |
| `grpc.chat.signal.org` | grpc_url — groups-v2 / net gRPC endpoints |
| `storage.signal.org` | storage_url — Storage Service sync (contacts/groups/profiles) |
| `cdn.signal.org` | CDN 0 — attachments |
| `cdn2.signal.org` | CDN 2 — attachments |
| `cdn3.signal.org` | CDN 3 — attachments (e.g. stickers) |

No `textsecure-service.whispersystems.org` (or any whispersystems host)
appears anywhere in current libsignal-service-rs sources — all endpoints
derive from `ServiceConfiguration`. `signal.group` / `signal.me` appear
only as link-format constants (invite/username links), not as connections.

Suggested future manifest permissions (Wave 2/coordinator to apply):
`network:chat.signal.org`, `network:grpc.chat.signal.org`,
`network:storage.signal.org`, `network:cdn.signal.org`,
`network:cdn2.signal.org`, `network:cdn3.signal.org` — alongside the
existing `network:127.0.0.1`. One caution: presage can fetch link-preview
URLs from message bodies (`Manager::link_preview`, `registered.rs:1368`;
auto-attached in `fetch_link_previews` when `settings.link_previews` is
on). If Wave 3 enables previews, the sidecar will contact arbitrary hosts
from message content — either disable previews or accept/document that in
permissions. (Current glue: previews default on in presage `Settings`.)

## 6. License note (facts, not legal advice)

- Presage, presage-store-sqlite and libsignal-service-rs are
  **AGPL-3.0-only** (Cargo `license` fields; AGPLv3 text in `LICENSE.md`).
- This extension ships GPL-3.0 (repo `LICENSE` is GPLv3 text).
- Facts: AGPL-3.0 adds GPLv3's section 13 network-use copyleft trigger on
  top of GPLv3. A combined work that links presage and is conveyed (or its
  functionality offered over a network) must satisfy the AGPL as well;
  in practice the combined sidecar cannot be treated as plain GPL-3.0-only
  while it contains AGPL-3.0-only code. The user has already accepted
  AGPL-3.0 for this replacement (coordinator plan, decision 3). Exact
  relicensing mechanics for the extension package are a coordinator/user
  decision — not assessed here beyond these facts.

## 7. UNVERIFIED (explicitly not established by this spike)

- **UNVERIFIED** — fifteenlabs fork build (not attempted; only its pinning
  was inspected). Recommendation rests on upstream builds, not on the fork
  failing.
- **UNVERIFIED** — SQLCipher vendored-openssl and custom-crypto builds
  (not attempted; only the OPENSSL_DIR panic path was run).
- **UNVERIFIED** — on-device/runtime behavior of sends constructed from
  proto fields with no Manager helper (typing via `TypingMessage`, READ
  receipts via `ReceiptMessage`, also reactions/quote/edit/delete sends).
  Types and receive handling are source-verified; wire acceptance by
  Signal clients requires the Wave 3 device QA in the coordination plan.
  Typing additionally carries the `online_only = false` hardcoded-param
  question noted in §3.
- **UNVERIFIED** — `cargo test` of presage itself was not run (only a
  downstream build + trivial run). Upstream CI runs tests on ubuntu.
- **UNVERIFIED** — macOS/Linux local builds (only Windows MSVC run here;
  ubuntu evidence is upstream CI's recipe, not our run).
- **UNVERIFIED** — `open_with_passphrase` semantics on a plain-sqlite
  build (presumed no-op encryption; do not rely on it).
- **UNVERIFIED** — real sidecar binary size/RSS (the spike binary names
  types only and dead-code-eliminates almost everything; its ~125 KB
  release size is not representative).

## Appendix — scratch artifacts (outside both repos)

Root: `%LOCALAPPDATA%\Temp\opencode\presage-spike\`

- `presage/` — whisperfish/presage clone @ `ce0802f9…`
- `libsignal-service-rs/` — whisperfish/libsignal-service-rs clone @ `e4b545d5…`
- `fifteen-presage/`, `fifteen-libsignal-service/` — fifteenlabs clones @ `cadd3a5c…` / `82f4f6bd…`
- `rusqlite-fork/` — whisperfish/rusqlite fork clone (patch rev `2a42b335…` inspected via `git show`)
- `spike-build/` — default-features attempt; `fetch.log`, `build1.log` (protoc panic), `build2.log` (OPENSSL_DIR panic)
- `spike-plain/` — plain-sqlite attempt (successful); `build-plain.log`, `build-plain2.log`, `build-release.log`
- `tools/protoc-25.1/` — scratch-local protoc 25.1 (zip download; no system install)
