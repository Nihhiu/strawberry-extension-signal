# Strawberry Signal Extension

Official [Strawberry](https://github.com/Nihhiu/Strawberry) Signal extension
(`com.strawberry.signal`). It connects your Signal account through
[signal-cli](https://github.com/AsamK/signal-cli) in `jsonRpc` mode, speaking
the Strawberry Bridge protocol over localhost/stdio. **Status: experimental** —
the real path (install, QR link, receive/send) is validated with a phone; the
automated tests use a fake RPC, without a real account.

## Requirements

- **Node ≥ 20** for local tooling (the extension itself has zero runtime
  dependencies).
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
(`com.strawberry.signal`). Liga a tua conta Signal através do
[signal-cli](https://github.com/AsamK/signal-cli) em modo `jsonRpc`, falando o
protocolo Bridge da Strawberry em localhost/stdio. **Estado: experimental** — o
fluxo real (instalação, leitura do QR, receber/enviar) é validado com um
telemóvel; os testes automáticos usam um RPC falso, sem conta real.

## Requisitos

- **Node ≥ 20** para ferramentas locais (a extensão não tem dependências de
  runtime).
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
