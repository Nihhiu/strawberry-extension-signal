# Strawberry Signal Extension

Official [Strawberry](https://github.com/Nihhiu/Strawberry) Signal extension
(`com.strawberry.signal`). From 0.4.0 it connects your Signal account through a
standalone Rust sidecar binary (built on
[presage](https://github.com/whisperfish/presage)), speaking the Strawberry
Bridge protocol over stdio (desktop) and localhost HTTP/SSE (dev/other hosts);
earlier versions used [signal-cli](https://github.com/AsamK/signal-cli) in
`jsonRpc` mode (the Node bridge is kept in this repo for rollback).
**Status: experimental** —
the real path (install, QR link, receive/send) is validated with a phone; the
automated tests use a fake RPC, without a real account.

## Requirements

- **From 0.4.0: nothing at runtime** — the package ships a standalone Rust
  binary (`server`/`server.exe`). The items below apply only to the legacy
  Node bridge (`server.mjs`, kept for rollback) and local Node tooling.
- **signal-cli ≥ 0.14** and **Java 25**. You usually do not need to install
  these yourself: on **Connect**, Strawberry checks the machine and offers a
  permission card. Only after you accept does it download pinned, SHA-256
  verified archives into `~/.strawberry-tools/` (no `PATH` changes, no admin
  rights). You can also install signal-cli and Java 25 manually and point
  `SIGNAL_CLI_BIN` / `JAVA_HOME` at them.

## Install

Install the Signal extension from the **Strawberry catalog** (Extensions →
Signal → Install/Connect), or point Strawberry at the release archive from this
repository. In the app, open **Extensions → Signal → Connect**, accept the
dependency setup if prompted, then scan the QR code in Signal under
**Settings → Linked devices → +**.

Received message history is stored locally in the bridge session store.
**Disconnecting in the app does not unlink the device**: to end the link, remove
"Strawberry" under **Settings → Linked devices** on your phone.

## Local development

```bash
npm install
npm start        # starts server.mjs (default http://127.0.0.1:8792)
npm test         # fake-RPC + setup fixture tests; no real account/Java 25 needed
npm run bundle   # esbuild bundle -> build/server.mjs (self-contained ESM)
```

Environment overrides: `PORT` (default `8792`), `SIGNAL_CLI_BIN`,
`JAVA_HOME`, `SIGNAL_ACCOUNT`, `SIGNAL_SESSION_DIR`, `STRAWBERRY_TOOLS_DIR`,
`SIGNAL_JAVA_OPTS` (space-separated JVM flags; replaces the defaults, which
cap the heap at 128 MB and use SerialGC to keep the idle RSS low), and
`STRAWBERRY_TRANSPORT=stdio` for NDJSON over stdin/stdout.

With no linked account the `signal-cli` JVM is suspended right after the
account probe (it is only restarted for QR linking), so an unused extension
does not keep ~150 MB of Java alive.

## Rust sidecar (from 0.4.0)

The shipped entrypoint (`server` in `manifest.json`; `server.exe` on Windows)
is a single Rust binary built on
[presage](https://github.com/whisperfish/presage) pinned at
`ce0802f902dfab4ab44111edef0e6a1b25cd0331` (libsignal-service-rs
`e4b545d588102fb21782c88cfef8e2e9f29d45d4` → libsignal v0.108.2; presage is
AGPL-3.0, this extension is GPL-3.0 — see `docs/research/presage-spike.md`).
No Node, Java/JRE or signal-cli is downloaded. Idle memory is ~16 MB RSS
(measured), versus ~220 MB for the Node + JVM bridge.

- **Upgrading from 0.3.x forces a re-link.** The presage store is incompatible
  with the signal-cli data directory. Link again as a new "Strawberry" Linked
  Device: scan the QR in Strawberry from Signal → Settings → Linked devices → +.
  Your `bridge-store.json` history is imported and already served locally
  before you re-link. Once the new device works, the old signal-cli
  "Strawberry" entry can be removed on the phone.
- Session files: `bridge-store.json` (history, v1-compatible),
  `presage-store.sqlite3`, `presage-attachments.json`, and `media/`.
- Build from source (needs `protoc` on `PATH`, e.g. protobuf-compiler 25.x;
  Rust ≥ 1.93.1):

  ```bash
  cargo test --manifest-path sidecar/Cargo.toml --features presage
  cargo build --release --manifest-path sidecar/Cargo.toml --features presage
  # -> sidecar/target/release/server[.exe]
  ```

  Without `--features presage` the same code builds with no `protoc` and
  serves only the imported history (honest logged-out stub).
- Releases: `.github/workflows/rust-sidecar.yml` builds per-platform zips
  (`signal-<version>-<target>.zip` + `SHA256SUMS`) on version tags;
  `release.yml` still attaches the legacy Node bundle zip.

### Rollback to the Node bridge

The Node implementation (`server.mjs`, `rpc.mjs`, `setup.mjs`, …) is kept in
this repo and is not deleted by the Rust switch. To roll back: set
`entrypoint` back to `"server.mjs"` and restore the 0.3.x description and
permissions (see git history at `v0.3.0`), reinstall the extension, and link
again with signal-cli — the presage store/device cannot be used by signal-cli
(and vice versa), so a re-link is needed in this direction too. Removing the
extension does not unlink devices; remove "Strawberry" under Linked devices
on the phone to end a link for good.

## Release and versioning

1. Bump the version in **both** `manifest.json` and `package.json` (keep them
   identical, e.g. `0.1.0` → `0.1.1`).
2. Commit the change: `git commit -am "Release vX.Y.Z"`.
3. Tag and push: `git tag vX.Y.Z && git push origin main --tags`.
4. GitHub Actions (`.github/workflows/release.yml`) runs `npm ci`, `npm test`,
   `npm run bundle`, verifies the tag matches `manifest.json`, and creates
   `signal-<version>.zip` (with `manifest.json`, bundled `server.mjs` and
   `LICENSE` at the zip root) attached to a new GitHub Release.

## License and provenance

Provenance: extracted from [Nihhiu/Strawberry](https://github.com/Nihhiu/Strawberry)
(`bridges/signal` + shared bridge harness). Licensed under **GPL-3.0** — see
[`LICENSE`](LICENSE).

---

# Extensão Signal da Strawberry

Extensão oficial de Signal da [Strawberry](https://github.com/Nihhiu/Strawberry)
(`com.strawberry.signal`). Desde a 0.4.0 liga a tua conta Signal através de um
binário sidecar Rust standalone (baseado em
[presage](https://github.com/whisperfish/presage)), falando o protocolo Bridge
da Strawberry em stdio (desktop) e HTTP/SSE em localhost (dev/outros hosts);
as versões anteriores usavam o [signal-cli](https://github.com/AsamK/signal-cli)
em modo `jsonRpc` (a bridge Node fica neste repositório para rollback).
**Estado: experimental** — o
fluxo real (instalação, leitura do QR, receber/enviar) é validado com um
telemóvel; os testes automáticos usam um RPC falso, sem conta real.

## Requisitos

- **Desde a 0.4.0: nada em runtime** — o pacote traz um binário Rust standalone
  (`server`/`server.exe`). Os itens abaixo aplicam-se apenas à bridge Node
  legada (`server.mjs`, mantida para rollback) e a ferramentas Node locais.
- **signal-cli ≥ 0.14** e **Java 25**. Normalmente não precisas de os instalar
  à mão: ao clicar em **Connect**, a Strawberry sonda a máquina e mostra um
  cartão de permissão. Só depois de aceitares descarrega arquivos oficiais com
  versão e SHA-256 fixos para `~/.strawberry-tools/` (sem alterar o `PATH` e
  sem privilégios de administrador). Também podes instalar manualmente e usar
  `SIGNAL_CLI_BIN` / `JAVA_HOME`.

## Instalação

Instala a extensão Signal a partir do **catálogo da Strawberry** (Extensions →
Signal → Install/Connect), ou aponta a Strawberry para o arquivo de release
deste repositório. Na app: **Extensions → Signal → Connect**, aceita o setup de
dependências se for pedido, e lê o código QR no Signal em
**Definições → Dispositivos ligados → +**.

O histórico recebido fica guardado localmente na sessão da bridge.
**Desligar na app não desvincula o dispositivo**: para terminar a ligação,
remove "Strawberry" em **Definições → Dispositivos ligados** no telemóvel.

## Desenvolvimento local

```bash
npm install
npm start        # arranca server.mjs (por omissão http://127.0.0.1:8792)
npm test         # testes com RPC falso + fixture de setup; sem conta/Java 25 reais
npm run bundle   # bundle esbuild -> build/server.mjs (ESM autossuficiente)
```

Variáveis de ambiente: `PORT` (por omissão `8792`), `SIGNAL_CLI_BIN`,
`JAVA_HOME`, `SIGNAL_ACCOUNT`, `SIGNAL_SESSION_DIR`, `STRAWBERRY_TOOLS_DIR`,
`SIGNAL_JAVA_OPTS` (flags da JVM separadas por espaços; substituem os defaults,
que limitam o heap a 128 MB e usam SerialGC para manter o RSS baixo em ocioso)
e `STRAWBERRY_TRANSPORT=stdio` para NDJSON sobre stdin/stdout.

Sem conta ligada, a JVM do `signal-cli` é suspensa logo após a sonda de contas
(só é relançada para ligar por QR), pelo que uma extensão sem uso não mantém
~150 MB de Java vivos.

## Sidecar Rust (desde a 0.4.0)

O entrypoint distribuído (`server` no `manifest.json`; `server.exe` no
Windows) é um único binário Rust baseado em
[presage](https://github.com/whisperfish/presage) fixado em
`ce0802f902dfab4ab44111edef0e6a1b25cd0331` (libsignal-service-rs
`e4b545d588102fb21782c88cfef8e2e9f29d45d4` → libsignal v0.108.2; o presage é
AGPL-3.0, esta extensão é GPL-3.0 — ver `docs/research/presage-spike.md`).
Nada de Node, Java/JRE ou signal-cli é descarregado. A memória em ocioso é
~16 MB de RSS (medido), contra ~220 MB da bridge Node + JVM.

- **Atualizar da 0.3.x obriga a relinkar.** A store do presage é incompatível
  com a pasta de dados do signal-cli. Liga de novo como um novo dispositivo
  ligado "Strawberry": lê o QR na Strawberry a partir de Signal →
  Definições → Dispositivos ligados → +. O histórico em `bridge-store.json` é
  importado e já é servido localmente antes do relink. Quando o novo
  dispositivo funcionar, a entrada antiga "Strawberry" do signal-cli pode ser
  removida no telemóvel.
- Ficheiros da sessão: `bridge-store.json` (histórico, compatível v1),
  `presage-store.sqlite3`, `presage-attachments.json` e `media/`.
- Compilar a partir do código (precisa de `protoc` no `PATH`, ex.:
  protobuf-compiler 25.x; Rust ≥ 1.93.1):

  ```bash
  cargo test --manifest-path sidecar/Cargo.toml --features presage
  cargo build --release --manifest-path sidecar/Cargo.toml --features presage
  # -> sidecar/target/release/server[.exe]
  ```

  Sem `--features presage`, o mesmo código compila sem `protoc` e serve só o
  histórico importado (stub desligado honesto).
- Releases: `.github/workflows/rust-sidecar.yml` constrói zips por plataforma
  (`signal-<versão>-<target>.zip` + `SHA256SUMS`) em tags de versão; o
  `release.yml` continua a anexar o zip Node legado.

### Rollback para a bridge Node

A implementação Node (`server.mjs`, `rpc.mjs`, `setup.mjs`, …) fica neste
repositório e não é apagada pela mudança para Rust. Para fazer rollback:
repõe `"entrypoint": "server.mjs"` e restaura a descrição/permissões da 0.3.x
(ver histórico git em `v0.3.0`), reinstala a extensão e liga de novo com o
signal-cli — a store/dispositivo do presage não é utilizável pelo signal-cli
(e vice-versa), por isso o relink também é preciso neste sentido. Remover a
extensão não desvincula dispositivos; remove "Strawberry" nos dispositivos
ligados do telemóvel para terminar uma ligação de vez.

## Release e versionamento

1. Sobe a versão em **ambos** `manifest.json` e `package.json` (iguais, ex.:
   `0.1.0` → `0.1.1`).
2. Faz commit: `git commit -am "Release vX.Y.Z"`.
3. Cria a tag e envia: `git tag vX.Y.Z && git push origin main --tags`.
4. O GitHub Actions (`.github/workflows/release.yml`) corre `npm ci`,
   `npm test`, `npm run bundle`, verifica que a tag coincide com o
   `manifest.json` e cria `signal-<version>.zip` (com `manifest.json`,
   `server.mjs` empacotado e `LICENSE` na raiz do zip) numa nova GitHub Release.

## Licença e proveniência

Proveniência: extraída de [Nihhiu/Strawberry](https://github.com/Nihhiu/Strawberry)
(`bridges/signal` + harness partilhado). Licenciada sob **GPL-3.0** — ver
[`LICENSE`](LICENSE).
