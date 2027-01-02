// Teste da bridge Signal contra um signal-cli FALSO (fixture JSON-RPC).
// Não toca em nenhuma conta real: o "signal-cli" aqui é um script .mjs gerado
// em temp que implementa o modo jsonRpc moderno (listAccounts/startLink/
// finishLink/listContacts/listGroups/send/sendReaction/sendSyncRequest) e
// emite eventos receive. O estado ligado/desligado vive num ficheiro para o
// fluxo de QR (segunda instância) arrancar "sem conta".
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import {
  chmodSync,
  copyFileSync,
  existsSync,
  mkdtempSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { markersToSignalStyles, signalStylesToMarkers } from "./format.mjs";
import { DEFAULT_JAVA_OPTS, javaOpts } from "./rpc.mjs";

const PORT = 18792;
const BASE = `http://127.0.0.1:${PORT}`;
const HERE = dirname(fileURLToPath(import.meta.url));
const dir = mkdtempSync(join(tmpdir(), "strawberry-signal-test-"));
const fakePath = join(dir, "fake-signal-cli.mjs");
const fixturePath = join(dir, "fixture.json");
const logPath = join(dir, "requests.log");
const statePath = join(dir, "state.json");
const sessionDir = join(dir, "session");
const dataDir = join(dir, "signal-data");
mkdirSync(join(dataDir, "avatars"), { recursive: true });
writeFileSync(
  join(dataDir, "avatars", "contact-+351910000001"),
  Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 1, 2, 3]),
);
// Bruno só tem avatar de PERFIL (profile-*), nunca contact-*.
writeFileSync(
  join(dataDir, "avatars", "profile-+351910000002"),
  Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 4, 5, 6]),
);

const readState = () => { try { return JSON.parse(readFileSync(statePath, "utf8")); } catch { return { linked: true }; } };
const writeState = (s) => writeFileSync(statePath, JSON.stringify(s));

writeFileSync(fakePath, `
import { readFileSync, appendFileSync, writeFileSync } from "node:fs";
const fixture = JSON.parse(readFileSync(process.env.SIGNAL_FAKE_FIXTURE, "utf8"));
const readState = () => { try { return JSON.parse(readFileSync(process.env.SIGNAL_FAKE_STATE, "utf8")); } catch { return { linked: true }; } };
const writeState = (s) => writeFileSync(process.env.SIGNAL_FAKE_STATE, JSON.stringify(s));
let seq = 1890000000000;
try { appendFileSync(process.env.SIGNAL_FAKE_LOG, JSON.stringify({ spawnPid: process.pid }) + "\\n"); } catch {}
setTimeout(() => {
  for (const env of fixture.events) {
    console.log(JSON.stringify({ jsonrpc: "2.0", method: "receive", params: { envelope: env } }));
  }
}, 80);
let buf = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk) => {
  buf += chunk;
  let i;
  while ((i = buf.indexOf("\\n")) >= 0) {
    const line = buf.slice(0, i).trim(); buf = buf.slice(i + 1);
    if (!line) continue;
    const req = JSON.parse(line);
    const reply = (result) => console.log(JSON.stringify({ jsonrpc: "2.0", id: req.id, result }));
    if (req.method === "listAccounts") {
      reply(readState().linked ? [{ number: "+351910000099", aci: "fake-aci" }] : []);
    } else if (req.method === "startLink") {
      reply({ deviceLinkUri: "sgnl://linkdevice?uuid=fake-uuid&pub_key=fake" });
    } else if (req.method === "finishLink") {
      appendFileSync(process.env.SIGNAL_FAKE_LOG, JSON.stringify({ finishLink: req.params }) + "\\n");
      setTimeout(() => {
        writeState({ linked: true });
        reply({ number: "+351910000099", aci: "fake-aci" });
      }, 1200);
    } else if (req.method === "listContacts") {
      if (!readState().linked) { reply([]); }
      else if (req.params?.allRecipients) {
        // Como o real: inclui a própria conta (só via allRecipients) com profile.*
        reply([...fixture.contacts, { number: "+351910000099", uuid: "fake-aci", name: "", profile: { givenName: "Test", familyName: "User" } }]);
      } else { reply(fixture.contacts); }
    } else if (req.method === "listGroups") {
      reply(readState().linked ? fixture.groups : []);
    } else if (req.method === "send") {
      appendFileSync(process.env.SIGNAL_FAKE_LOG, JSON.stringify(req.params) + "\\n");
      if (req.params?.message === "__HANG__") {
        // Simula signal-cli vivo mas bloqueado (ex.: lock de configuração):
        // não responde para forçar o timeout e a recuperação do rpc.
      } else {
        reply({ timestamp: (seq += 1000) });
      }
    } else if (req.method === "sendTyping") {
      appendFileSync(process.env.SIGNAL_FAKE_LOG, JSON.stringify({ sendTyping: req.params }) + "\\n");
      reply(null);
    } else if (req.method === "sendReceipt") {
      appendFileSync(process.env.SIGNAL_FAKE_LOG, JSON.stringify({ sendReceipt: req.params }) + "\\n");
      reply(null);
    } else if (req.method === "sendReaction") {
      appendFileSync(process.env.SIGNAL_FAKE_LOG, JSON.stringify({ sendReaction: req.params }) + "\\n");
      reply({ timestamp: (seq += 1000) });
    } else if (req.method === "getAttachment") {
      // Contrato REAL do signal-cli 0.14 (GetAttachmentCommand no jar):
      // {id, recipient} ou {id, groupId} -> { data: base64 }
      appendFileSync(process.env.SIGNAL_FAKE_LOG, JSON.stringify({ getAttachment: req.params }) + "\\n");
      const p = req.params ?? {};
      const contextOk = p.recipient === "+351910000001" || p.groupId === "grp1";
      reply(p.id === "att-img-1" && contextOk
        ? { data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8Xw8AAwMCAO+ip1sAAAAASUVORK5CYII=" }
        : null);
    } else if (req.method === "getAvatar") {
      appendFileSync(process.env.SIGNAL_FAKE_LOG, JSON.stringify({ getAvatar: req.params }) + "\\n");
      reply({ data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8Xw8AAwMCAO+ip1sAAAAASUVORK5CYII=" });
    } else if (req.method === "remoteDelete") {
      appendFileSync(process.env.SIGNAL_FAKE_LOG, JSON.stringify({ remoteDelete: req.params }) + "\\n");
      reply({ timestamp: (seq += 1000) });
    } else if (req.method === "sendSyncRequest") {
      reply(null);
    } else {
      reply(null);
    }
  }
});
`);

writeFileSync(fixturePath, JSON.stringify({
  contacts: [
    { number: "+351910000001", uuid: "uuid-ana", name: "Ana Martins" },
    { number: "+351910000002", uuid: "uuid-bruno", name: "Bruno Profile" },
  ],
  groups: [{ id: "grp1", name: "Equipa Signal", members: ["+351910000001", "+351910000002"] }],
  events: [
    {
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000001000,
      dataMessage: { timestamp: 1790000001000, message: "Olá Signal" },
    },
    {
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000001500,
      dataMessage: {
        timestamp: 1790000001500,
        reaction: { emoji: "❤️", targetAuthor: "+351910000001", targetTimestamp: 1790000001000 },
      },
    },
    {
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000002000,
      dataMessage: {
        timestamp: 1790000002000, message: "No grupo",
        groupInfo: { groupId: "grp1" },
      },
    },
    {
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000004000,
      dataMessage: {
        timestamp: 1790000004000, message: "",
        attachments: [
          { id: "att-img-1", fileName: "foto.png", contentType: "image/png", size: 68, width: 8, height: 6, caption: "a nossa foto" },
          { id: "att-img-2", filename: "segunda.jpg", contentType: "image/jpeg", size: 100 },
        ],
      },
    },
    {
      timestamp: 1790000003000,
      syncMessage: {
        sentMessage: {
          destination: "+351910000001", destinationNumber: "+351910000001",
          timestamp: 1790000003000, message: "mensagem do telemóvel",
        },
      },
    },
    {
      // Citação: author é identificador (número) — a bridge resolve o nome.
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000003500,
      dataMessage: {
        timestamp: 1790000003500, message: "a responder-te",
        quote: { author: "+351910000001", text: "Olá Signal", timestamp: 1790000001000 },
      },
    },
    {
      // Citação a MIM (+351910000099 = a minha conta): author deve ser o nome do perfil ("Test User" via listContacts detalhado).
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000003600,
      dataMessage: {
        timestamp: 1790000003600, message: "concordo contigo",
        quote: { author: "+351910000099", text: "mensagem do telemóvel", timestamp: 1790000003000 },
      },
    },
    {
      // Citação SEM texto (sync do telemóvel): o servidor preenche a partir
      // da mensagem alvo (quote.id aponta ao "Olá Signal" já guardado).
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000004500,
      dataMessage: {
        timestamp: 1790000004500, message: "a citar sem texto",
        quote: { id: 1790000001000, authorNumber: "+351910000001", authorUuid: "uuid-ana" },
      },
    },
    {
      // Citação só com authorUuid: resolve pelo alias uuid->número.
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000004600,
      dataMessage: {
        timestamp: 1790000004600, message: "a citar por uuid",
        quote: { id: 1790000001000, authorUuid: "uuid-ana", text: "Olá Signal" },
      },
    },
    {
      // Recibos da mensagem do telemóvel: DELIVERY → READ; um DELIVERY tardio
      // depois do READ nunca pode descer o estado.
      source: "+351910000001", sourceNumber: "+351910000001", timestamp: 1790000003700,
      receiptMessage: { when: 1790000003700, isDelivery: true, timestamps: [1790000003000] },
    },
    {
      source: "+351910000001", sourceNumber: "+351910000001", timestamp: 1790000003800,
      receiptMessage: { when: 1790000003800, isRead: true, timestamps: [1790000003000] },
    },
    {
      source: "+351910000001", sourceNumber: "+351910000001", timestamp: 1790000003900,
      receiptMessage: { when: 1790000003900, isDelivery: true, timestamps: [1790000003000] },
    },
    {
      // Outra mensagem minha (telemóvel) SEM receiptMessage: o "seen" chega
      // só por syncMessage.readMessages (JsonSyncReadMessage{ sender*, ts }).
      timestamp: 1790000008000,
      syncMessage: {
        sentMessage: {
          destination: "+351910000001", destinationNumber: "+351910000001",
          timestamp: 1790000008000, message: "outra do telemóvel",
        },
      },
    },
    {
      timestamp: 1790000008100,
      syncMessage: {
        readMessages: [{ sender: "+351910000001", senderNumber: "+351910000001", timestamp: 1790000008000 }],
      },
    },
    {
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000002600,
      dataMessage: {
        timestamp: 1790000002600,
        groupInfo: { groupId: "grp1" },
        delete: { targetTimestamp: 1790000002000 },
      },
    },
    {
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000006000,
      dataMessage: { timestamp: 1790000006000, message: "para editar" },
    },
    {
      // Forma REAL do signal-cli 0.14: edição de outra pessoa =
      // envelope.editMessage {targetSentTimestamp, dataMessage} (sem dataMessage).
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000007000,
      editMessage: {
        targetSentTimestamp: 1790000006000,
        dataMessage: { timestamp: 1790000007000, message: "para editar (editado)" },
      },
    },
    {
      // Edição MINHA no telemóvel (sync): sentMessage.editMessage.dataMessage.
      // Mensagem dedicada para não perturbar as asserções sobre a do telemóvel.
      timestamp: 1790000020000,
      syncMessage: {
        sentMessage: {
          destination: "+351910000001", destinationNumber: "+351910000001",
          timestamp: 1790000020000, message: "minha para editar no telemóvel",
        },
      },
    },
    {
      timestamp: 1790000021000,
      syncMessage: {
        sentMessage: {
          destination: "+351910000001", destinationNumber: "+351910000001",
          editMessage: {
            targetSentTimestamp: 1790000020000,
            dataMessage: { timestamp: 1790000021000, message: "minha para editar no telemóvel (editada)" },
          },
        },
      },
    },
    {
      // Edição em GRUPO: o groupId vem de editMessage.dataMessage.groupInfo.
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000022000,
      dataMessage: {
        timestamp: 1790000022000, message: "grupo para editar",
        groupInfo: { groupId: "grp1" },
      },
    },
    {
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000023000,
      editMessage: {
        targetSentTimestamp: 1790000022000,
        dataMessage: {
          timestamp: 1790000023000, message: "grupo para editar (editado)",
          groupInfo: { groupId: "grp1" },
        },
      },
    },
    {
      // Formatação nativa (JsonDataMessage.textStyles, offsets UTF-16):
      // BOLD+ITALIC sobrepostos em "negrito", ITALIC, MONOSPACE e STRIKETHROUGH.
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000030000,
      dataMessage: {
        timestamp: 1790000030000, message: "negrito itálico mono riscado",
        textStyles: [
          { style: "BOLD", start: 0, length: 7 },
          { style: "ITALIC", start: 0, length: 7 },
          { style: "ITALIC", start: 8, length: 7 },
          { style: "MONOSPACE", start: 16, length: 4 },
          { style: "STRIKETHROUGH", start: 21, length: 7 },
        ],
      },
    },
    {
      // Edição formatada: BOLD aplica-se; SPOILER não tem formato core e perde-se.
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000031000,
      editMessage: {
        targetSentTimestamp: 1790000030000,
        dataMessage: {
          timestamp: 1790000031000, message: "editado aqui",
          textStyles: [
            { style: "BOLD", start: 0, length: 7 },
            { style: "SPOILER", start: 8, length: 4 },
          ],
        },
      },
    },
    {
      // Mensagem formatada sem edição posterior: BOLD + MONOSPACE.
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000032000,
      dataMessage: {
        timestamp: 1790000032000, message: "incógnita formatada",
        textStyles: [
          { style: "BOLD", start: 0, length: 9 },
          { style: "MONOSPACE", start: 10, length: 9 },
        ],
      },
    },
    {
      // Contacto NOVO via syncMessage (sync do telemóvel): deve gerar
      // conversation.updated e aparecer na lista sem restart da bridge.
      timestamp: 1790000009500,
      syncMessage: { contacts: [{ number: "+351910000003", uuid: "uuid-carla", name: "Carla Nova" }] },
    },
    {
      // Typing DM (número+uuid): START.
      source: "+351910000001", sourceNumber: "+351910000001", sourceUuid: "uuid-ana", timestamp: 1790000010000,
      typingMessage: { action: "START_TYPING", timestamp: 1790000010000 },
    },
    {
      // Typing DM só-uuid (sem sourceNumber): tem de canonicalizar para o
      // número via aliases, senão não bate com a conversa aberta.
      sourceUuid: "uuid-ana", timestamp: 1790000010500,
      typingMessage: { action: "START_TYPING", timestamp: 1790000010500 },
    },
    {
      // Typing em grupo: groupId base64 do grupo.
      source: "+351910000001", sourceNumber: "+351910000001", timestamp: 1790000011000,
      typingMessage: { action: "START_TYPING", timestamp: 1790000011000, groupId: "grp1" },
    },
    {
      // Typing DM: STOP.
      source: "+351910000001", sourceNumber: "+351910000001", sourceUuid: "uuid-ana", timestamp: 1790000012000,
      typingMessage: { action: "STOP_TYPING", timestamp: 1790000012000 },
    },
    {
      // SIGNAL1: START outra vez — a mensagem seguinte do mesmo autor tem de
      // sintetizar typing:false ANTES do broadcast da mensagem; a segunda
      // mensagem (já sem START registado) não pode gerar STOP espúrio.
      source: "+351910000001", sourceNumber: "+351910000001", sourceUuid: "uuid-ana", timestamp: 1790000013000,
      typingMessage: { action: "START_TYPING", timestamp: 1790000013000 },
    },
    {
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000014000,
      dataMessage: { timestamp: 1790000014000, message: "chegou depois do typing" },
    },
    {
      source: "+351910000001", sourceNumber: "+351910000001", sourceName: "Ana Martins", timestamp: 1790000015000,
      dataMessage: { timestamp: 1790000015000, message: "sem typing antes" },
    },
  ],
}));

let server = null;
let stderr = "";
let setupRoot = null;
let setupDownloadServer = null;

function startServer(extraEnv = {}) {
  stderr = "";
  const env = {
    ...process.env,
    PORT: String(PORT),
    SIGNAL_CLI_BIN: fakePath,
    SIGNAL_FAKE_FIXTURE: fixturePath,
    SIGNAL_FAKE_LOG: logPath,
    SIGNAL_FAKE_STATE: statePath,
    SIGNAL_SESSION_DIR: sessionDir,
    SIGNAL_CLI_DATA_DIR: dataDir,
    SIGNAL_RECONNECT_BASE_MS: "300",
    SIGNAL_REQUEST_TIMEOUT_MS: "500",
  };
  // Overrides sem depender da capitalização das variáveis no Windows (Path/PATH).
  for (const [key, value] of Object.entries(extraEnv)) {
    for (const existing of Object.keys(env)) {
      if (existing.toLowerCase() === key.toLowerCase()) delete env[existing];
    }
    env[key] = value;
  }
  server = spawn(process.execPath, ["server.mjs"], {
    cwd: HERE,
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  server.stderr.on("data", (c) => { stderr += c; });
  return server;
}

async function stopServer() {
  if (!server) return;
  const proc = server;
  server = null;
  proc.kill();
  await new Promise((r) => {
    proc.once("exit", r);
    setTimeout(r, 3000);
  });
}

async function waitFor(fn, timeoutMs = 10000) {
  const start = Date.now();
  let lastErr;
  while (Date.now() - start < timeoutMs) {
    try { const v = await fn(); if (v) return v; } catch (e) { lastErr = e; }
    await new Promise((r) => setTimeout(r, 200));
  }
  throw lastErr ?? new Error("timeout");
}

const getJson = async (path) => (await fetch(`${BASE}${path}`)).json();
const postJson = async (path, body = {}) => {
  const res = await fetch(`${BASE}${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: res.status, body: await res.json() };
};
const spawnPids = () => {
  try {
    return (readFileSync(logPath, "utf8").match(/"spawnPid":(\d+)/g) ?? []).map((s) => Number(s.match(/\d+/)[0]));
  } catch { return []; }
};

/**
 * Fixture do setup: arquivos .tar.gz falsos servidos por HTTP local, catálogo
 * com os URLs/hashes reais desses arquivos e um PATH controlado (só tar/gzip)
 * para o preflight não apanhar o Java/signal-cli da máquina que corre o teste.
 */
async function createSetupFixture() {
  const root = mkdtempSync(join(tmpdir(), "strawberry-signal-setup-test-"));
  const binDir = join(root, "bin");
  mkdirSync(binDir, { recursive: true });
  const isWin = process.platform === "win32";
  const javaName = isWin ? "java.exe" : "java";
  const cliBinName = isWin ? "signal-cli.bat" : "signal-cli";
  let tarCmd;
  if (isWin) {
    const sys32 = join(process.env.SystemRoot ?? process.env.windir ?? "C:\\Windows", "System32");
    const realTar = join(sys32, "tar.exe");
    if (!existsSync(realTar)) throw new Error(`tar.exe não encontrado em ${realTar}`);
    copyFileSync(realTar, join(binDir, "tar.exe"));
    tarCmd = join(binDir, "tar.exe");
  } else {
    const whichTar = spawnSync("which", ["tar"], { encoding: "utf8" });
    const realTar = (whichTar.stdout ?? "").trim() || "/usr/bin/tar";
    copyFileSync(realTar, join(binDir, "tar"));
    chmodSync(join(binDir, "tar"), 0o755);
    tarCmd = join(binDir, "tar");
    // GNU tar chama gzip externo em -xzf; o PATH do servidor de teste só tem binDir.
    const whichGzip = spawnSync("which", ["gzip"], { encoding: "utf8" });
    const realGzip = (whichGzip.stdout ?? "").trim();
    if (realGzip) {
      copyFileSync(realGzip, join(binDir, "gzip"));
      chmodSync(join(binDir, "gzip"), 0o755);
    }
  }

  const cliBuild = join(root, "cli-build");
  const cliRoot = join(cliBuild, "signal-cli-0.14.11");
  mkdirSync(join(cliRoot, "bin"), { recursive: true });
  mkdirSync(join(cliRoot, "lib"), { recursive: true });
  writeFileSync(join(cliRoot, "bin", cliBinName), "fixture");
  if (!isWin) chmodSync(join(cliRoot, "bin", cliBinName), 0o755);
  writeFileSync(join(cliRoot, "lib", "signal-cli-0.14.11.jar"), "fixture");

  const jreBuild = join(root, "jre-build");
  const jreRoot = join(jreBuild, "jdk-25.0.5.1+2-jre");
  mkdirSync(join(jreRoot, "bin"), { recursive: true });
  writeFileSync(join(jreRoot, "bin", javaName), "fixture");
  if (!isWin) chmodSync(join(jreRoot, "bin", javaName), 0o755);

  const signalArchivePath = join(root, "signal-cli.tar.gz");
  const jreArchivePath = join(root, "jre.tar.gz");
  execFileSync(tarCmd, ["-czf", signalArchivePath, "-C", cliBuild, "signal-cli-0.14.11"], { stdio: "pipe" });
  execFileSync(tarCmd, ["-czf", jreArchivePath, "-C", jreBuild, "jdk-25.0.5.1+2-jre"], { stdio: "pipe" });
  const sha256 = (buf) => createHash("sha256").update(buf).digest("hex");
  const signalArchive = readFileSync(signalArchivePath);
  const jreArchive = readFileSync(jreArchivePath);
  // No Windows o JRE oficial é .zip (bsdtar extrai zip); testa esse caminho
  // em vez do tar.gz que só existe para macOS/Linux.
  let jreZipArchive = null;
  if (isWin) {
    const jreZipPath = join(root, "jre.zip");
    execFileSync(tarCmd, ["-a", "-cf", jreZipPath, "-C", jreBuild, "jdk-25.0.5.1+2-jre"], { stdio: "pipe" });
    jreZipArchive = readFileSync(jreZipPath);
  }
  const jreServed = jreZipArchive ?? jreArchive;
  const jreRoute = jreZipArchive ? "/jre.zip" : "/jre.tar.gz";
  const slowArchive = Buffer.concat([signalArchive, Buffer.alloc(1024 * 1024, 0)]);
  const signalSha = sha256(signalArchive);
  const jreSha = sha256(jreServed);
  const platformKey = `${process.platform}-${process.arch}`;

  const downloadLog = [];
  const downloadServer = createServer((req, res) => {
    const path = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
    downloadLog.push(path);
    if (path === "/slow-signal.tar.gz") {
      res.writeHead(200, {
        "Content-Type": "application/gzip",
        "Content-Length": String(slowArchive.length),
      });
      let offset = 0;
      let timer = null;
      const stop = () => {
        if (timer) clearInterval(timer);
        timer = null;
      };
      const pump = () => {
        if (res.destroyed) return stop();
        if (offset >= slowArchive.length) {
          stop();
          res.end();
          return;
        }
        const chunk = slowArchive.subarray(offset, offset + 32 * 1024);
        offset += chunk.length;
        res.write(chunk);
      };
      res.on("close", stop);
      pump();
      if (offset < slowArchive.length) timer = setInterval(pump, 150);
      return;
    }
    const map = {
      "/signal-cli.tar.gz": signalArchive,
      "/jre.tar.gz": jreArchive,
      ...(jreZipArchive ? { "/jre.zip": jreZipArchive } : {}),
    };
    const buf = map[path];
    if (!buf) {
      res.writeHead(404);
      res.end("not found");
      return;
    }
    res.writeHead(200, { "Content-Type": "application/gzip", "Content-Length": String(buf.length) });
    res.end(buf);
  });
  await new Promise((resolve) => downloadServer.listen(0, "127.0.0.1", resolve));
  const downloadBase = `http://127.0.0.1:${downloadServer.address().port}`;

  return {
    root,
    binDir,
    signalArchive,
    jreArchive,
    jreServed,
    jreRoute,
    slowArchive,
    signalSha,
    jreSha,
    downloadBase,
    downloadServer,
    downloadLog,
    writeCatalog(name, { signal = {}, jre = {} } = {}) {
      const file = join(root, `catalog-${name}.json`);
      writeFileSync(file, JSON.stringify({
        signalCli: {
          url: `${downloadBase}/signal-cli.tar.gz`,
          sha256: signalSha,
          downloadBytes: signalArchive.length,
          installBytes: 150_000,
          ...signal,
        },
        jreArchives: {
          [platformKey]: {
            archive: jreZipArchive ? "zip" : "tar.gz",
            url: `${downloadBase}${jreRoute}`,
            sha256: jreSha,
            downloadBytes: jreServed.length,
            installBytes: 200_000,
            ...jre,
          },
        },
      }));
      return file;
    },
    serverEnv(tag, toolsDir, catalogPath) {
      const session = join(root, `session-${tag}`);
      const data = join(root, `data-${tag}`);
      mkdirSync(session, { recursive: true });
      mkdirSync(data, { recursive: true });
      return {
        SIGNAL_CLI_BIN: "",
        SIGNAL_SETUP_CATALOG: catalogPath,
        STRAWBERRY_TOOLS_DIR: toolsDir,
        STRAWBERRY_SESSION_DIR: session,
        SIGNAL_SESSION_DIR: session,
        SIGNAL_CLI_DATA_DIR: data,
        JAVA_HOME: join(root, "no-java-home"),
        PATH: binDir,
      };
    },
  };
}

// Store pré-semeado: citações HISTÓRICAS guardadas pela bridge antiga com o
// número cru como autor — ao servir, têm de aparecer resolvidas para nome.
mkdirSync(sessionDir, { recursive: true });
writeFileSync(join(sessionDir, "bridge-store.json"), JSON.stringify({
  version: 1, contacts: {}, contactAliases: {}, groups: {}, chats: {},
  messagesByConv: {
    "+351910000001": [
      {
        id: "+351910000001:1790000009000", conversationId: "com.strawberry.signal:+351910000001",
        side: "in", authorName: "Ana Martins", text: "responde à histórica", ts: 1790000009000,
        atLabel: "21:00", status: "received",
        replyTo: { author: "+351910000001", text: "Olá Signal" },
      },
      {
        id: "+351910000001:1790000009100", conversationId: "com.strawberry.signal:+351910000001",
        side: "in", authorName: "Ana Martins", text: "responde à minha histórica", ts: 1790000009100,
        atLabel: "21:01", status: "received",
        replyTo: { author: "+351910000099", text: "mensagem do telemóvel" },
      },
    ],
  },
  records: {}, hiddenByConv: {}, avatarUrls: {},
}));

try {
  // ---- Flags de memória da JVM (SIGNAL_JAVA_OPTS override) ----
  const prevJavaOpts = process.env.SIGNAL_JAVA_OPTS;
  delete process.env.SIGNAL_JAVA_OPTS;
  assert.ok(DEFAULT_JAVA_OPTS.includes("-XX:+UseSerialGC"), "JVM usa SerialGC para baixar o RSS");
  assert.ok(DEFAULT_JAVA_OPTS.some((o) => /^-Xmx\d+m$/.test(o)), "heap máximo limitado");
  assert.deepEqual(javaOpts(), DEFAULT_JAVA_OPTS, "sem override usa os defaults");
  process.env.SIGNAL_JAVA_OPTS = "-Xmx64m  -XX:+UseSerialGC";
  assert.deepEqual(javaOpts(), ["-Xmx64m", "-XX:+UseSerialGC"], "override separado por espaços");
  process.env.SIGNAL_JAVA_OPTS = "";
  assert.deepEqual(javaOpts(), [], "override vazio desliga as flags");
  if (prevJavaOpts == null) delete process.env.SIGNAL_JAVA_OPTS;
  else process.env.SIGNAL_JAVA_OPTS = prevJavaOpts;

  // ---- Instância 1: conta já ligada no signal-cli ----
  writeState({ linked: true });
  startServer();

  const health = await waitFor(async () => {
    const r = await fetch(`${BASE}/health`);
    return r.ok ? await r.json() : null;
  });
  assert.equal(health.ok, true);

  const caps = await getJson("/capabilities");
  assert.ok(caps.capabilities.includes("sendText"));
  assert.ok(caps.capabilities.includes("media"), "Signal declara media (envia/recebe imagens)");
  assert.ok(caps.capabilities.includes("edit"), "Signal declara edit (send com editTimestamp)");
  assert.ok(caps.capabilities.includes("delete"), "Signal declara delete (remoteDelete)");
  assert.ok(caps.capabilities.includes("readReceipts"), "Signal declara readReceipts (receiptMessage)");
  assert.ok(caps.capabilities.includes("typing"), "Signal declara typing (sendTyping + typingMessage)");
  assert.ok(!caps.capabilities.includes("calls") && !caps.capabilities.includes("videoCalls"),
    "signal-cli não faz chamadas — botões não aparecem");

  const auth = await waitFor(async () => {
    const a = await getJson("/auth/status");
    return a.state === "logged_in" ? a : null;
  });
  assert.match(auth.detail, /signal-cli/);

  const convs = await waitFor(async () => {
    const list = await getJson("/conversations");
    return list.some((c) => c.title === "Ana Martins") ? list : null;
  });
  assert.ok(convs.some((c) => c.title === "Equipa Signal"), "grupo do signal-cli aparece");
  const anaConv = convs.find((c) => c.title === "Ana Martins");
  assert.match(anaConv?.avatarUrl ?? "", /^\/media\/avatar-/, "avatar do contacto servido via /media");
  const brunoConv = convs.find((c) => c.title === "Bruno Profile");
  assert.match(brunoConv?.avatarUrl ?? "", /^\/media\/avatar-/, "avatar só-profile (profile-*) também é servido");
  const withCarla = await waitFor(async () => {
    const list = await getJson("/conversations");
    return list.some((c) => c.title === "Carla Nova") ? list : null;
  });
  assert.ok(withCarla.some((c) => c.title === "Carla Nova"), "contacto novo via syncMessage aparece sem restart");
  assert.ok(!withCarla.some((c) => c.externalId === "+351910000099"), "o contacto da própria conta não cria conversa fantasma");

  const msgs = await waitFor(async () => {
    const list = await getJson(`/conversations/${encodeURIComponent("+351910000001")}/messages`);
    const ola = list.find((m) => m.text === "Olá Signal");
    return ola?.reactions?.includes("❤️") ? list : null;
  });
  assert.ok(msgs.some((m) => m.text === "Olá Signal"), `mensagem recebida normalizada: ${JSON.stringify(msgs)}`);
  assert.ok(msgs.some((m) => m.text === "mensagem do telemóvel" && m.side === "out"),
    `syncMessage.sentMessage aparece como enviada: ${JSON.stringify(msgs)}`);

  // Citações: author resolvido para nome (e "Eu" quando sou eu), id derivado.
  const quoted = msgs.find((m) => m.text === "a responder-te");
  assert.equal(quoted?.replyTo?.author, "Ana Martins", `quote.author (número) vira nome: ${JSON.stringify(quoted?.replyTo)}`);
  assert.equal(quoted?.replyTo?.id, "+351910000001:1790000001000", "replyTo.id deriva de quote.timestamp");
  assert.ok(!quoted?.replyTo?.authorIsYou, "quote da Ana não é marcada como minha");
  const quotedMe = msgs.find((m) => m.text === "concordo contigo");
  assert.equal(quotedMe?.replyTo?.author, "Test User", `quote minha usa o nome do perfil: ${JSON.stringify(quotedMe?.replyTo)}`);
  assert.equal(quotedMe?.replyTo?.authorIsYou, true, "quote minha marcada authorIsYou (UI mostra You/Eu local)");
  const quotedNoText = msgs.find((m) => m.text === "a citar sem texto");
  assert.equal(quotedNoText?.replyTo?.text, "Olá Signal", `texto da citação preenchido pelo alvo: ${JSON.stringify(quotedNoText?.replyTo)}`);
  assert.equal(quotedNoText?.replyTo?.author, "Ana Martins");
  const quotedUuid = msgs.find((m) => m.text === "a citar por uuid");
  assert.equal(quotedUuid?.replyTo?.author, "Ana Martins", `quote só-UUID resolve pelo alias: ${JSON.stringify(quotedUuid?.replyTo)}`);
  // Históricas guardadas com número cru: resolvidas ao servir.
  const hist = msgs.find((m) => m.text === "responde à histórica");
  assert.equal(hist?.replyTo?.author, "Ana Martins", `autor histórico (número) vira nome: ${JSON.stringify(hist?.replyTo)}`);
  assert.ok(!hist?.replyTo?.authorIsYou, "histórica da Ana não é marcada como minha");
  const histMe = msgs.find((m) => m.text === "responde à minha histórica");
  assert.equal(histMe?.replyTo?.author, "Test User", `autor histórico meu vira o nome do perfil: ${JSON.stringify(histMe?.replyTo)}`);
  assert.equal(histMe?.replyTo?.authorIsYou, true, "histórica minha marcada authorIsYou ao servir");

  // Recibos: DELIVERY→READ aplica upgrade-only (DELIVERY tardio não desce).
  const phoneList = await waitFor(async () => {
    const list = await getJson(`/conversations/${encodeURIComponent("+351910000001")}/messages`);
    return list.find((m) => m.text === "mensagem do telemóvel")?.status === "read" ? list : null;
  });
  assert.equal(
    phoneList.find((m) => m.text === "mensagem do telemóvel")?.status, "read",
    "receiptMessage READ marca a mensagem como lida, sem downgrade tardio",
  );

  // Sync readMessages também marca "seen" (sem receiptMessage para esta).
  const syncReadList = await waitFor(async () => {
    const list = await getJson(`/conversations/${encodeURIComponent("+351910000001")}/messages`);
    return list.find((m) => m.text === "outra do telemóvel")?.status === "read" ? list : null;
  });
  assert.equal(
    syncReadList.find((m) => m.text === "outra do telemóvel")?.status, "read",
    "syncMessage.readMessages marca a mensagem como vista",
  );

  const groupMsgs = await waitFor(async () => {
    const list = await getJson(`/conversations/${encodeURIComponent("grp1")}/messages`);
    const del = list.find((m) => m.id.endsWith(":1790000002000"));
    return del?.deleted ? list : null;
  });
  const deletedMsg = groupMsgs.find((m) => m.id.endsWith(":1790000002000"));
  assert.equal(deletedMsg.text, "[mensagem apagada]");
  assert.equal(deletedMsg.deleted, true);
  assert.ok(!deletedMsg.attachments, "apagada não mantém anexos");

  const sent = await (
    await fetch(`${BASE}/messages/send`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ conversationId: "+351910000001", text: "olá de volta" }),
    })
  ).json();
  assert.equal(sent.status, "sent", "sem recibo ainda: nasce 'sent' (não 'delivered' inventado)");
  assert.equal(sent.text, "olá de volta");
  const log1 = readFileSync(logPath, "utf8");
  assert.ok(log1.includes("olá de volta"), "daemon falso recebeu o envio");
  assert.ok(log1.includes('"recipient":["+351910000001"]'), `send usa recipient em array: ${log1}`);

  // ---- signal-cli vivo mas bloqueado: timeout mata e o pedido seguinte recupera ----
  // Sem recuperação, um processo preso (ex.: à espera do lock do ficheiro de
  // configuração) deixava todos os send/edit seguintes em timeout para sempre.
  const pidsBeforeHang = spawnPids();
  const hangRes = await fetch(`${BASE}/messages/send`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "+351910000001", text: "__HANG__" }),
  });
  assert.equal(hangRes.status, 500, "processo bloqueado devolve erro (não 200)");
  const hangBody = await hangRes.json();
  assert.match(hangBody.error ?? "", /timeout do signal-cli em send/, `erro de timeout claro: ${JSON.stringify(hangBody)}`);
  await waitFor(
    async () => (spawnPids().length > pidsBeforeHang.length ? spawnPids() : null),
    10000,
  );
  const afterHangRes = await fetch(`${BASE}/messages/send`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "+351910000001", text: "depois do timeout" }),
  });
  assert.equal(afterHangRes.status, 200, `envio seguinte recupera: ${await afterHangRes.clone().text()}`);

  // ---- Reply: quoteTimestamp + quoteAuthor(identificador) + quoteMessage ----
  const replyRes = await fetch(`${BASE}/messages/send`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      conversationId: "+351910000001", text: "a mentir",
      replyTo: { id: "+351910000001:1790000001000", author: "Ana Martins", text: "Olá Signal" },
    }),
  });
  assert.equal(replyRes.status, 200, `reply devolve 200: ${await replyRes.clone().text()}`);
  const replySent = await replyRes.json();
  assert.equal(replySent.status, "sent");
  assert.equal(replySent.replyTo?.author, "Ana Martins", "reply devolvido traz o nome resolvido");
  assert.equal(replySent.replyTo?.id, "+351910000001:1790000001000");
  const logReply = readFileSync(logPath, "utf8");
  assert.ok(
    logReply.includes('"quoteTimestamp":1790000001000')
      && logReply.includes('"quoteAuthor":"+351910000001"')
      && logReply.includes('"quoteMessage":"Olá Signal"'),
    `send inclui quoteTimestamp+quoteAuthor+quoteMessage: ${logReply.slice(-600)}`,
  );

  // Reply a mensagem MINHA (frontend manda author localizado "Eu", sem id):
  // o fallback tem de casar pelo lado + texto, com quoteAuthor = meu número.
  const replyOwnRes = await fetch(`${BASE}/messages/send`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      conversationId: "+351910000001", text: "sim, fui eu",
      replyTo: { author: "Eu", text: "mensagem do telemóvel" },
    }),
  });
  assert.equal(replyOwnRes.status, 200, `reply à própria mensagem devolve 200: ${await replyOwnRes.clone().text()}`);
  const logReplyOwn = readFileSync(logPath, "utf8");
  assert.ok(
    logReplyOwn.includes('"quoteTimestamp":1790000003000') && logReplyOwn.includes('"quoteAuthor":"+351910000099"'),
    `reply à própria mensagem cita o meu ts/número: ${logReplyOwn.slice(-600)}`,
  );

  // Reply irresolúvel: falha explícita, nunca envio silencioso sem citação.
  const replyBadRes = await fetch(`${BASE}/messages/send`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      conversationId: "+351910000001", text: "isto não devia enviar",
      replyTo: { author: "Ninguém", text: "mensagem inexistente xyz" },
    }),
  });
  assert.equal(replyBadRes.status, 404, "reply irresolúvel devolve 404");
  assert.match((await replyBadRes.json()).error ?? "", /citada/);

  const reactRes = await fetch(`${BASE}/messages/react`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "+351910000001", messageId: sent.id, reaction: "👍" }),
  });
  assert.equal(reactRes.status, 200, "reagir devolve 200");
  assert.ok(readFileSync(logPath, "utf8").includes("sendReaction"), "reação usa sendReaction");

  const sentTs = sent.id.split(":").pop();
  const editRes = await fetch(`${BASE}/messages/edit`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "+351910000001", messageId: sent.id, text: "texto editado" }),
  });
  assert.equal(editRes.status, 200, `editar devolve 200: ${await editRes.clone().text()}`);
  const afterEdit = await getJson(`/conversations/${encodeURIComponent("+351910000001")}/messages`);
  const editMsg = afterEdit.find((m) => m.id === sent.id);
  assert.equal(editMsg?.text, "texto editado", "mensagem editada fica com o texto novo");
  assert.equal(editMsg?.edited, true, "mensagem editada fica marcada edited");
  // SIGNAL2: snapshot anterior + nova guardado localmente (espelho do Rust).
  assert.deepEqual(
    editMsg?.editHistory?.map((v) => v.text),
    // O daemon falso reutiliza o mesmo ts em cada send: o texto corrente desta
    // mensagem à hora da edição é o do envio pós-timeout.
    ["depois do timeout", "texto editado"],
    "edição própria guarda editHistory [anterior, atual]",
  );
  assert.equal(editMsg?.editHistory?.[0]?.at, Number(sentTs), "at anterior = ts original");
  assert.ok(
    Number.isFinite(editMsg?.editHistory?.[1]?.at) && editMsg.editHistory[1].at > 0,
    "at atual = hora da edição (relógio local; os ts da fixture são sintéticos)",
  );
  const logEdit = readFileSync(logPath, "utf8");
  assert.ok(
    logEdit.includes(`"editTimestamp":${sentTs}`) && logEdit.includes('"message":"texto editado"'),
    `edição usa send com editTimestamp=ts original: ${logEdit.slice(-400)}`,
  );

  // ---- Formatação de saída: marcadores -> texto simples + textStyle ----
  const fmtText = "**🎉 festa** e *itálico* e `código` e ~~riscado~~ e ***ambos***";
  const fmtRes = await fetch(`${BASE}/messages/send`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "+351910000001", text: fmtText }),
  });
  assert.equal(fmtRes.status, 200, `envio formatado devolve 200: ${await fmtRes.clone().text()}`);
  const fmtSent = await fmtRes.json();
  assert.equal(fmtSent.text, fmtText, "texto guardado localmente mantém os marcadores");
  const logFmt = readFileSync(logPath, "utf8");
  assert.ok(
    logFmt.includes('"message":"🎉 festa e itálico e código e riscado e ambos"'),
    `send Signal recebe texto simples sem marcadores: ${logFmt.slice(-600)}`,
  );
  // Offsets UTF-16 sobre o texto simples (🎉 = 2 code units, daí BOLD 0:8).
  for (const style of ['"0:8:BOLD"', '"11:7:ITALIC"', '"21:6:MONOSPACE"', '"30:7:STRIKETHROUGH"', '"40:5:BOLD"', '"40:5:ITALIC"']) {
    assert.ok(logFmt.includes(style), `textStyle inclui ${style}: ${logFmt.slice(-600)}`);
  }
  // Escape declarado: marcadores literais saem como texto simples e voltam escapados.
  const escapedSend = markersToSignalStyles("\\*literal\\* e **negrito**");
  assert.equal(escapedSend.text, "*literal* e negrito", "escape sai como marcador literal no envio");
  assert.deepEqual(escapedSend.textStyles, ["12:7:BOLD"], "escape não altera offsets dos estilos");
  assert.equal(
    signalStylesToMarkers("a * b ~ c ` d", []),
    "a \\* b \\~ c \\` d",
    "marcadores literais recebidos ficam escapados para a app",
  );
  assert.equal(
    signalStylesToMarkers("negrito e *literal*", ["0:7:BOLD"]),
    "**negrito** e \\*literal\\*",
    "texto formatado recebido escapa marcadores literais fora do estilo",
  );

  // Edição formatada: mesma tradução, texto local guarda os marcadores.
  const fmtEditRes = await fetch(`${BASE}/messages/edit`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "+351910000001", messageId: fmtSent.id, text: "**editado** aqui" }),
  });
  assert.equal(fmtEditRes.status, 200, `edição formatada devolve 200: ${await fmtEditRes.clone().text()}`);
  const logFmtEdit = readFileSync(logPath, "utf8");
  assert.ok(
    logFmtEdit.includes('"message":"editado aqui"') && logFmtEdit.includes('"0:7:BOLD"'),
    `edição usa send com texto simples + textStyle: ${logFmtEdit.slice(-400)}`,
  );
  const afterFmtEdit = await getJson(`/conversations/${encodeURIComponent("+351910000001")}/messages`);
  assert.equal(
    afterFmtEdit.find((m) => m.id === fmtSent.id)?.text, "**editado** aqui",
    "texto editado local mantém os marcadores",
  );

  const delRes = await fetch(`${BASE}/messages/delete`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "+351910000001", messageId: sent.id }),
  });
  assert.equal(delRes.status, 200, "delete devolve 200");
  const logDel = readFileSync(logPath, "utf8");
  assert.ok(
    logDel.includes('"remoteDelete"') && logDel.includes(`"targetTimestamp":${sentTs}`),
    `delete usa remoteDelete com targetTimestamp: ${logDel.slice(-400)}`,
  );
  const afterDel = await getJson(`/conversations/${encodeURIComponent("+351910000001")}/messages`);
  const delMsg = afterDel.find((m) => m.id === sent.id);
  assert.equal(delMsg?.deleted, true, "mensagem apagada fica tombstone local");
  assert.equal(delMsg?.text, "[mensagem apagada]");

  // Apagar mensagem DE OUTRA PESSOA: a bridge recusa (só as minhas).
  const delOtherRes = await fetch(`${BASE}/messages/delete`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "+351910000001", messageId: "+351910000001:1790000001000" }),
  });
  assert.equal(delOtherRes.status, 400, "delete de mensagem alheia devolve 400");

  // ---- Typing de saída: POST /messages/typing → rpc sendTyping ----
  // Verificado no jar 0.14.11: dests recipient/group-id/stop (como no send).
  const typStart = await fetch(`${BASE}/messages/typing`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "+351910000001", typing: true }),
  });
  assert.equal(typStart.status, 200, "typing START devolve 200");
  let logTyping = readFileSync(logPath, "utf8");
  assert.ok(
    logTyping.includes('"sendTyping"') && logTyping.includes('"recipient":["+351910000001"]'),
    `typing DM usa sendTyping {recipient:[id]}: ${logTyping.slice(-400)}`,
  );

  const typStop = await fetch(`${BASE}/messages/typing`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "com.strawberry.signal:+351910000001", typing: false }),
  });
  assert.equal(typStop.status, 200, "typing STOP (id com prefixo) devolve 200");
  logTyping = readFileSync(logPath, "utf8");
  assert.ok(logTyping.includes('"stop":true'), `typing STOP envia {stop:true}: ${logTyping.slice(-400)}`);

  const typGroup = await fetch(`${BASE}/messages/typing`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "grp1", typing: true }),
  });
  assert.equal(typGroup.status, 200, "typing em grupo devolve 200");
  logTyping = readFileSync(logPath, "utf8");
  assert.ok(logTyping.includes('"groupId":"grp1"'), `typing em grupo usa {groupId}: ${logTyping.slice(-400)}`);

  const typEmpty = await fetch(`${BASE}/messages/typing`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "", typing: true }),
  });
  assert.equal(typEmpty.status, 400, "typing sem conversa devolve 400");

  // ---- Confirmação de leitura de saída (v1.4): POST /messages/read → rpc sendReceipt ----
  // Contrato do jar 0.14.11: recipient ÚNICO = autor, targetTimestamp=[ts], type read.
  // Sem parâmetro de grupo: em grupo o recibo vai ao autor de cada mensagem.
  const readRes = await fetch(`${BASE}/messages/read`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "+351910000001", messageIds: ["+351910000001:1790000001000"] }),
  });
  assert.equal(readRes.status, 200, "read devolve 200");
  let logRead = readFileSync(logPath, "utf8");
  assert.ok(
    logRead.includes('"sendReceipt"') &&
      logRead.includes('"recipient":"+351910000001"') &&
      logRead.includes('"targetTimestamp":[1790000001000]') &&
      logRead.includes('"type":"read"'),
    `read DM usa sendReceipt {recipient:autor, targetTimestamp:[ts], type:read}: ${logRead.slice(-400)}`,
  );

  const readGroupOffset = readFileSync(logPath, "utf8").length;
  const readGroupRes = await fetch(`${BASE}/messages/read`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "grp1", messageIds: ["grp1:1790000002000"] }),
  });
  assert.equal(readGroupRes.status, 200, "read em grupo devolve 200");
  const logReadGroup = readFileSync(logPath, "utf8").slice(readGroupOffset);
  assert.ok(
    logReadGroup.includes('"sendReceipt"') &&
      logReadGroup.includes('"recipient":"+351910000001"') &&
      logReadGroup.includes('"targetTimestamp":[1790000002000]') &&
      !logReadGroup.includes('"groupId"'),
    `read em grupo vai ao autor (sem groupId): ${logReadGroup.slice(-400)}`,
  );

  const readEmpty = await fetch(`${BASE}/messages/read`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "", messageIds: [] }),
  });
  assert.equal(readEmpty.status, 400, "read sem conversa devolve 400");

  // ---- Imagens: receber (todos os anexos + url), /media/:id e enviar ----
  const TINY_PNG_B64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8Xw8AAwMCAO+ip1sAAAAASUVORK5CYII=";
  const withImage = await waitFor(async () => {
    const list = await getJson(`/conversations/${encodeURIComponent("+351910000001")}/messages`);
    return list.some((m) => m.attachments?.some((a) => a.id === "att-img-1")) ? list : null;
  });
  const imgMsg = withImage.find((m) => m.attachments?.some((a) => a.id === "att-img-1"));
  assert.equal(imgMsg.attachments.length, 2, `todos os anexos são normalizados: ${JSON.stringify(imgMsg.attachments)}`);
  const firstAtt = imgMsg.attachments.find((a) => a.id === "att-img-1");
  assert.equal(firstAtt.kind, "image");
  assert.equal(firstAtt.mimeType, "image/png");
  assert.equal(firstAtt.url, "/media/att-img-1");
  assert.equal(firstAtt.width, 8);
  assert.equal(imgMsg.text, "a nossa foto", "caption do anexo vence o body vazio da foto");

  const mediaRes = await fetch(`${BASE}/media/att-img-1`);
  assert.equal(mediaRes.status, 200, "GET /media/:id serve os bytes do RPC attachment");
  assert.match(mediaRes.headers.get("content-type") ?? "", /image\/png/);
  const mediaBytes = Buffer.from(await mediaRes.arrayBuffer());
  assert.ok(mediaBytes.equals(Buffer.from(TINY_PNG_B64, "base64")), "bytes servidos = bytes do anexo falso");
  const logMedia = readFileSync(logPath, "utf8");
  assert.ok(
    logMedia.includes('"getAttachment"') && logMedia.includes('"id":"att-img-1"') && logMedia.includes('"recipient":"+351910000001"'),
    "getAttachment recebe {id, recipient} da conversa DM",
  );

  const missingRes = await fetch(`${BASE}/media/nao-existe`);
  assert.equal(missingRes.status, 404, "media desconhecido devolve 404 JSON");

  const imgSentRes = await fetch(`${BASE}/messages/send`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      conversationId: "+351910000001",
      text: "",
      attachments: [{
        name: "pasted-image-1.png", meta: "PNG · 2 KB", kind: "image",
        mimeType: "image/png", sizeBytes: 68, dataBase64: TINY_PNG_B64,
      }],
    }),
  });
  assert.equal(imgSentRes.status, 200, "envio só-imagem é aceite (sem texto)");
  const imgSent = await imgSentRes.json();
  assert.equal(imgSent.text, "");
  assert.equal(imgSent.attachments?.[0]?.kind, "image");
  assert.match(imgSent.attachments?.[0]?.url ?? "", /^\/media\/upload-/);
  assert.ok(!("dataBase64" in (imgSent.attachments?.[0] ?? {})), "resposta nunca devolve bytes");
  const logImg = readFileSync(logPath, "utf8");
  assert.ok(
    logImg.includes(`data:image/png;filename=pasted-image-1.png;base64,${TINY_PNG_B64}`),
    `signal-cli recebeu data URI com filename+base64: ${logImg.slice(-500)}`,
  );

  const bigRes = await fetch(`${BASE}/messages/send`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      conversationId: "+351910000001",
      text: "",
      attachments: [{
        name: "enorme.png", meta: "PNG", kind: "image", mimeType: "image/png",
        dataBase64: Buffer.alloc(10 * 1024 * 1024 + 1, 7).toString("base64"),
      }],
    }),
  });
  assert.equal(bigRes.status, 400, "imagem >10MB é rejeitada no servidor");
  assert.match((await bigRes.json()).error ?? "", /demasiado grande/);

  const noBytesRes = await fetch(`${BASE}/messages/send`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      conversationId: "+351910000001",
      text: "",
      attachments: [{ name: "foto.png", meta: "PNG · 2 KB", kind: "image", mimeType: "image/png" }],
    }),
  });
  assert.equal(noBytesRes.status, 400, "anexo sem bytes + sem texto não vira mensagem vazia");
  assert.match((await noBytesRes.json()).error ?? "", /sem dados/);

  // ---- Hide: ocultar mensagem na bridge (não volta no sync) ----
  const hideRes = await fetch(`${BASE}/messages/hide`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ conversationId: "+351910000001", messageId: sent.id }),
  });
  assert.equal(hideRes.status, 200, "hide devolve 200");
  const afterHide = await getJson(`/conversations/${encodeURIComponent("+351910000001")}/messages`);
  assert.ok(!afterHide.some((m) => m.id === sent.id), "mensagem ocultada sai da lista da bridge");

  // ---- Edição recebida (envelope.editMessage) aplica-se à mensagem alvo ----
  const editedList = await waitFor(async () => {
    const list = await getJson(`/conversations/${encodeURIComponent("+351910000001")}/messages`);
    return list.some((m) => m.id.endsWith(":1790000006000") && m.text === "para editar (editado)") ? list : null;
  });
  const editedMsg = editedList.find((m) => m.id.endsWith(":1790000006000"));
  assert.equal(editedMsg.edited, true, "mensagem editada recebida fica marcada edited");
  assert.deepEqual(
    editedMsg.editHistory,
    [
      { text: "para editar", at: 1790000006000 },
      { text: "para editar (editado)", at: 1790000007000 },
    ],
    "edição recebida guarda editHistory [original@ts, nova@ts da edição]",
  );
  assert.equal(editedList.filter((m) => m.id.endsWith(":1790000006000")).length, 1, "edição recebida não cria mensagem nova");

  // ---- Edição própria via telemóvel (syncMessage.sentMessage.editMessage) ----
  const phoneEdited = editedList.find((m) => m.id.endsWith(":1790000020000"));
  assert.equal(phoneEdited?.text, "minha para editar no telemóvel (editada)", `edição via sync aplica-se: ${JSON.stringify(phoneEdited)}`);
  assert.equal(phoneEdited?.edited, true, "mensagem editada via telemóvel fica marcada edited");
  assert.deepEqual(
    phoneEdited?.editHistory,
    [
      { text: "minha para editar no telemóvel", at: 1790000020000 },
      { text: "minha para editar no telemóvel (editada)", at: 1790000021000 },
    ],
    "edição via sync guarda editHistory",
  );
  assert.equal(editedList.filter((m) => m.id.endsWith(":1790000020000")).length, 1, "edição via sync não cria mensagem nova");

  // ---- Edição em grupo (groupId dentro de editMessage.dataMessage) ----
  const groupEditedList = await waitFor(async () => {
    const list = await getJson(`/conversations/${encodeURIComponent("grp1")}/messages`);
    return list.some((m) => m.id.endsWith(":1790000022000") && m.text === "grupo para editar (editado)") ? list : null;
  });
  const groupEdited = groupEditedList.find((m) => m.id.endsWith(":1790000022000"));
  assert.equal(groupEdited?.edited, true, "mensagem de grupo editada fica marcada edited");
  assert.deepEqual(
    groupEdited?.editHistory,
    [
      { text: "grupo para editar", at: 1790000022000 },
      { text: "grupo para editar (editado)", at: 1790000023000 },
    ],
    "edição de grupo guarda editHistory",
  );
  assert.equal(groupEditedList.filter((m) => m.id.endsWith(":1790000022000")).length, 1, "edição de grupo não cria mensagem nova");

  // ---- Formatação de entrada: textStyles -> marcadores do manifesto ----
  const fmtList = await waitFor(async () => {
    const list = await getJson(`/conversations/${encodeURIComponent("+351910000001")}/messages`);
    return list.some((m) => m.id.endsWith(":1790000032000")) ? list : null;
  });
  assert.equal(
    fmtList.find((m) => m.id.endsWith(":1790000032000"))?.text, "**incógnita** `formatada`",
    "textStyles BOLD+MONOSPACE viram marcadores do manifesto",
  );
  assert.equal(
    fmtList.find((m) => m.id.endsWith(":1790000030000"))?.text, "**editado** aqui",
    "edição formatada: BOLD vira marcador, SPOILER (sem formato core) perde-se",
  );

  // ---- Watchdog: o signal-cli falso morre a meio da sessão ----
  // Antes disto a bridge servia a store velha para sempre (só desligar/ligar
  // a extensão recuperava). Agora: onExit → relançamento com backoff →
  // login.updated logged_in por SSE, sem reiniciar a bridge.
  const beforePid = spawnPids().at(-1);
  assert.ok(beforePid, "fake registou o pid ao arrancar");
  const sseCtrl = new AbortController();
  let sseText = "";
  const ssePromise = fetch(`${BASE}/events`, { signal: sseCtrl.signal })
    .then(async (r) => {
      const reader = r.body.getReader();
      const dec = new TextDecoder();
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        sseText += dec.decode(value, { stream: true });
      }
    })
    .catch(() => {});
  assert.ok(await waitFor(async () => (sseText.includes("strawberry-bridge") ? true : null), 5000), "SSE ligado antes da queda");
  process.kill(beforePid); // SIGTERM ao fake — simula queda do signal-cli real
  await waitFor(
    async () => (spawnPids().length >= 2 && spawnPids().at(-1) !== beforePid ? spawnPids() : null),
    15000,
  );
  await waitFor(
    async () => (sseText.includes('"type":"login.updated"') && sseText.includes('"state":"logged_in"') ? true : null),
    10000,
  );
  const afterRevive = await getJson("/auth/status");
  assert.equal(afterRevive.state, "logged_in", "após relançamento, volta a logged_in sem restart da bridge");
  const convsAfter = await getJson("/conversations");
  assert.ok(convsAfter.some((c) => c.title === "Ana Martins"), "conversas continuam a ser servidas após a queda");
  const signalGroup = convsAfter.find((c) => c.externalId === "grp1");
  assert.ok(signalGroup, "grupo Signal listado");
  assert.deepEqual(
    (signalGroup.members ?? []).map((m) => m.name).sort(),
    ["Ana Martins", "Bruno Profile"],
    "grupo Signal expõe membros (Conversation.members) resolvidos por contactos",
  );
  // Typing de entrada: no respawn os eventos da fixture re-emitem já com os
  // aliases conhecidos — o DM só-uuid tem de chegar canonicalizado ao número.
  await waitFor(
    async () => (sseText.includes('"type":"typing"') ? true : null),
    10000,
  );
  assert.ok(
    sseText.includes('"conversationId":"com.strawberry.signal:+351910000001","typing":true'),
    `typing DM (incl. só-uuid canonicalizado) chega por SSE: ${sseText.slice(-600)}`,
  );
  assert.ok(
    sseText.includes('"conversationId":"com.strawberry.signal:grp1","typing":true') &&
      sseText.includes('"authorId":"+351910000001","authorName":"Ana Martins"'),
    `typing em grupo chega por SSE com autor: ${sseText.slice(-600)}`,
  );
  assert.ok(
    sseText.includes('"conversationId":"com.strawberry.signal:+351910000001","typing":false'),
    `STOP_TYPING chega por SSE: ${sseText.slice(-600)}`,
  );
  // SIGNAL1: no replay, o START extra + mensagem real da Ana sintetiza um
  // typing:false ANTES do broadcast dessa mensagem; a mensagem seguinte (sem
  // START registado) não gera STOP espúrio (total DM: explícito + sintético).
  const DM_TYPING_FALSE = '"conversationId":"com.strawberry.signal:+351910000001","typing":false';
  await waitFor(
    async () =>
      sseText.includes("chegou depois do typing") &&
      sseText.split(DM_TYPING_FALSE).length - 1 >= 2 &&
      sseText.includes("sem typing antes")
        ? true
        : null,
    10000,
  );
  const depoisIdx = sseText.indexOf("chegou depois do typing");
  const depoisUpdatedIdx = sseText.lastIndexOf('"type":"message.updated"', depoisIdx);
  const sinteticoIdx = sseText.lastIndexOf(DM_TYPING_FALSE, depoisUpdatedIdx);
  assert.ok(
    sinteticoIdx >= 0 && sinteticoIdx < depoisUpdatedIdx,
    `typing:false sintético chega antes de message.updated da mensagem pós-typing: ${sseText.slice(Math.max(0, sinteticoIdx - 120), depoisUpdatedIdx + 120)}`,
  );
  assert.equal(
    sseText.split(DM_TYPING_FALSE).length - 1,
    2,
    "sem START recente não há STOP sintético espúrio na mensagem seguinte",
  );
  sseCtrl.abort();
  await ssePromise;

  // ---- Attachments page (Fase 2 Signal, D3/D5): paginação por entradas ----
  // Bruno (+351910000002) não tem mensagens com anexos até aqui: semeamos
  // duas via send (A com 3 anexos, B com 2) e exercitamos a rota HTTP +
  // handler mjs com a mesma semântica do Rust (paridade onde aplicável).
  const attPathBruno = `/conversations/${encodeURIComponent("+351910000002")}/attachments`;
  const getAtts = async (qs = "") => {
    const r = await fetch(`${BASE}${attPathBruno}${qs}`);
    return { status: r.status, body: await r.json() };
  };
  const attNames = (body) => body.entries.map((e) => e.attachment.name);
  const ATT_ALLOWLIST = new Set(["name", "kind", "mimeType", "url", "sizeBytes", "meta", "waveform", "durationMs"]);

  const capsAtt = await getJson("/capabilities");
  assert.equal(capsAtt.protocol, "bridge/1.7", "attachments.page não muda o protocolo");
  assert.ok(capsAtt.features?.includes("attachments.page"), `feature attachments.page anunciada: ${JSON.stringify(capsAtt.features)}`);

  const sendAttsRes = await postJson("/messages/send", {
    conversationId: "+351910000002", text: "",
    attachments: [
      { name: "a1.png", kind: "image", mimeType: "image/png", dataBase64: TINY_PNG_B64 },
      { name: "a2.png", kind: "image", mimeType: "image/png", dataBase64: TINY_PNG_B64 },
      { name: "a3.ogg", kind: "audio", mimeType: "audio/ogg", dataBase64: TINY_PNG_B64, durationMs: 4321 },
    ],
  });
  assert.equal(sendAttsRes.status, 200, "semear msg A (3 anexos) devolve 200");
  const attA = sendAttsRes.body;
  assert.equal(attA.attachments?.length, 3);
  const sendAttsResB = await postJson("/messages/send", {
    conversationId: "+351910000002", text: "",
    attachments: [
      { name: "b1.mp4", kind: "video", mimeType: "video/mp4", dataBase64: TINY_PNG_B64 },
      { name: "b2.pdf", kind: "file", mimeType: "application/pdf", dataBase64: TINY_PNG_B64 },
    ],
  });
  assert.equal(sendAttsResB.status, 200, "semear msg B (2 anexos) devolve 200");
  const attB = sendAttsResB.body;
  assert.equal(attB.attachments?.length, 2);

  // Edita A: a mensagem passa a ter editHistory/texto — nada disso pode sair
  // nas entradas de anexos (allowlist D3.6).
  const editAttRes = await postJson("/messages/edit", {
    conversationId: "+351910000002", messageId: attA.id, text: "a1 editada",
  });
  assert.equal(editAttRes.status, 200, "editar msg A devolve 200");

  const allAtts = await getAtts("?limit=200");
  assert.equal(allAtts.status, 200);
  assert.deepEqual(attNames(allAtts.body),
    ["b1.mp4", "b2.pdf", "a1.png", "a2.png", "a3.ogg"],
    "ordem mais-recente→mais-antiga, ordem original dentro da mensagem");
  assert.equal(allAtts.body.total, 5);
  assert.equal(allAtts.body.hasMore, false);
  assert.ok(!("nextCursor" in allAtts.body), "sem nextCursor na última página");
  assert.deepEqual(allAtts.body.entries.map((e) => e.messageId),
    [attB.id, attB.id, attA.id, attA.id, attA.id]);
  for (const entry of allAtts.body.entries) {
    assert.ok(Number.isFinite(entry.ts), "entrada traz ts da mensagem");
    assert.ok(!("text" in entry) && !("editHistory" in entry) && !("dataBase64" in entry),
      `allowlist: entrada sem text/editHistory/dataBase64: ${JSON.stringify(entry)}`);
    for (const k of Object.keys(entry.attachment)) {
      assert.ok(ATT_ALLOWLIST.has(k), `allowlist: campo ${k} fora dos 8 permitidos`);
    }
    assert.ok(!("id" in entry.attachment) && !("dataBase64" in entry.attachment),
      "allowlist: anexo sem id/dataBase64");
  }
  assert.equal(
    allAtts.body.entries.find((e) => e.attachment.name === "a3.ogg")?.attachment.durationMs,
    4321, "durationMs preservado na allowlist");

  // limit conta ENTRADAS: limit=1 devolve a msg B inteira (2 > 1, nunca cortada).
  const pageAtt1 = await getAtts("?limit=1");
  assert.deepEqual(attNames(pageAtt1.body), ["b1.mp4", "b2.pdf"],
    "1.ª mensagem da página excede limit=1 inteira");
  assert.equal(pageAtt1.body.hasMore, true);
  assert.equal(pageAtt1.body.nextCursor, attB.id);
  const pageAtt2 = await getAtts(`?limit=1&before=${encodeURIComponent(attB.id)}`);
  assert.deepEqual(attNames(pageAtt2.body), ["a1.png", "a2.png", "a3.ogg"],
    "continuação devolve a msg A inteira, sem repetir B");
  assert.equal(pageAtt2.body.hasMore, false);
  assert.deepEqual([...attNames(pageAtt1.body), ...attNames(pageAtt2.body)],
    attNames(allAtts.body), "cadeia por cursor = lista completa, sem repetir/saltar");

  // Mensagem a seguir que excede o resto da página fica para a página seguinte.
  const pageAtt4 = await getAtts("?limit=4");
  assert.deepEqual(attNames(pageAtt4.body), ["b1.mp4", "b2.pdf"],
    "A (3) excederia limit=4 depois de B (2) → fica de fora, inteira");
  assert.equal(pageAtt4.body.nextCursor, attB.id);
  const pageAtt4b = await getAtts(`?limit=4&before=${encodeURIComponent(attB.id)}`);
  assert.deepEqual(attNames(pageAtt4b.body), ["a1.png", "a2.png", "a3.ogg"]);
  assert.equal(pageAtt4b.body.hasMore, false);

  // Filtro kind por categoria de apresentação.
  assert.deepEqual(attNames((await getAtts("?kind=image")).body), ["a1.png", "a2.png"]);
  assert.deepEqual(attNames((await getAtts("?kind=audio")).body), ["a3.ogg"]);
  assert.deepEqual(attNames((await getAtts("?kind=video")).body), ["b1.mp4"]);
  assert.deepEqual(attNames((await getAtts("?kind=file")).body), ["b2.pdf"]);

  // Erros: kind/limit inválidos → 400, cursor inexistente → 410.
  const kindBogus = await getAtts("?kind=bogus");
  assert.equal(kindBogus.status, 400, "kind inválido devolve 400");
  assert.match(kindBogus.body.error ?? "", /kind/);
  const limitZero = await getAtts("?limit=0");
  assert.equal(limitZero.status, 400, "limit=0 devolve 400");
  const limitAbc = await getAtts("?limit=abc");
  assert.equal(limitAbc.status, 400, "limit=abc devolve 400");
  const cursorBogus = await getAtts("?before=nao-existe");
  assert.equal(cursorBogus.status, 410, "cursor inexistente devolve 410");
  assert.match(cursorBogus.body.error ?? "", /cursor inválido/);

  // Apagar B (tombstone): os anexos saem da página, como no endpoint de mensagens.
  const delAttB = await postJson("/messages/delete", {
    conversationId: "+351910000002", messageId: attB.id,
  });
  assert.equal(delAttB.status, 200, "apagar msg B devolve 200");
  const afterDelAtts = await getAtts("?limit=200");
  assert.deepEqual(attNames(afterDelAtts.body), ["a1.png", "a2.png", "a3.ogg"],
    "mensagem apagada fica de fora dos anexos");
  assert.equal(afterDelAtts.body.total, 3);

  // Sticker + campos sujos: só alcançável via store semeada (o send do mjs
  // não produz kind sticker). Reinicia a bridge sobre a store editada.
  // Espera pelo debounce de save (250 ms) antes de parar: o kill pode não
  // dar tempo ao shutdown de gravar A/B em disco.
  await new Promise((r) => setTimeout(r, 600));
  await stopServer();
  const attStorePath = join(sessionDir, "bridge-store.json");
  const attStore = JSON.parse(readFileSync(attStorePath, "utf8"));
  const brunoList = attStore.messagesByConv?.["+351910000002"] ?? [];
  brunoList.push({
    id: "+351910000002:1790000099001", conversationId: "com.strawberry.signal:+351910000002",
    side: "in", authorName: "Bruno Profile", text: "texto que não pode sair",
    ts: 1790000099001, atLabel: "21:00", status: "received", edited: true,
    editHistory: [{ text: "antes", at: 1790000099000 }],
    attachments: [
      {
        name: "stk.webp", kind: "sticker", mimeType: "image/webp", url: "/media/stk",
        sizeBytes: 99, meta: "WEBP", waveform: [0.5], durationMs: 77,
        id: "stk-id", width: 10, text: "não pode sair", dataBase64: "AAAA",
        editHistory: [{ text: "x", at: 1 }],
      },
      {
        name: "img-depois.png", kind: "image", mimeType: "image/png", url: "/media/imgx",
        sizeBytes: 10, meta: "PNG", id: "imgx-id", dataBase64: "BBBB",
      },
    ],
  });
  brunoList.push({
    id: "+351910000002:1790000099002", conversationId: "com.strawberry.signal:+351910000002",
    side: "in", authorName: "Bruno Profile", text: "[mensagem apagada]",
    ts: 1790000099002, atLabel: "21:00", status: "received", deleted: true,
    attachments: [{
      name: "apagado.png", kind: "image", mimeType: "image/png", url: "/media/apagado",
    }],
  });
  attStore.messagesByConv = { ...(attStore.messagesByConv ?? {}), "+351910000002": brunoList };
  writeFileSync(attStorePath, JSON.stringify(attStore));
  startServer();
  await waitFor(async () => {
    const r = await fetch(`${BASE}/health`);
    return r.ok ? true : null;
  });
  await waitFor(async () => {
    const a = await getJson("/auth/status");
    return a.state === "logged_in" ? a : null;
  });
  await waitFor(async () => {
    const list = await getJson(`/conversations/${encodeURIComponent("+351910000002")}/messages`);
    return list.some((m) => m.id === "+351910000002:1790000099001") ? list : null;
  });
  const capsAtt2 = await getJson("/capabilities");
  assert.ok(capsAtt2.features?.includes("attachments.page"), "feature mantida após restart");

  const stickerAtts = await getAtts("?kind=sticker");
  assert.deepEqual(attNames(stickerAtts.body), ["stk.webp"],
    "precedência sticker: webp sticker não conta como image");
  const stkAtt = stickerAtts.body.entries[0]?.attachment;
  assert.deepEqual(stkAtt?.waveform, [0.5], "waveform da allowlist preservado");
  assert.equal(stkAtt?.durationMs, 77);
  for (const k of Object.keys(stkAtt ?? {})) {
    assert.ok(ATT_ALLOWLIST.has(k), `allowlist sticker: campo ${k} fora dos 8`);
  }
  assert.ok(!("text" in (stkAtt ?? {})) && !("editHistory" in (stkAtt ?? {})) &&
    !("dataBase64" in (stkAtt ?? {})) && !("id" in (stkAtt ?? {})) && !("width" in (stkAtt ?? {})),
    "allowlist sticker: sem text/editHistory/dataBase64/id/width");
  assert.ok(!("text" in (stickerAtts.body.entries[0] ?? {})) &&
    !("editHistory" in (stickerAtts.body.entries[0] ?? {})),
    "entrada sticker sem text/editHistory da mensagem");

  const imagesAtts = await getAtts("?kind=image");
  assert.ok(attNames(imagesAtts.body).includes("img-depois.png"), "kind=image inclui a imagem pós-sticker");
  assert.ok(!attNames(imagesAtts.body).includes("stk.webp"), "kind=image exclui o sticker");
  assert.ok(!attNames(imagesAtts.body).includes("apagado.png"), "apagada semeada excluída");

  const firstManual = await getAtts("?limit=1");
  assert.deepEqual(attNames(firstManual.body), ["stk.webp", "img-depois.png"],
    "msg manual inteira (2) excede limit=1 sem cortar");
  assert.equal(firstManual.body.nextCursor, "+351910000002:1790000099001");
  const restManual = await getAtts(`?limit=200&before=${encodeURIComponent("+351910000002:1790000099001")}`);
  assert.deepEqual(attNames(restManual.body), ["a1.png", "a2.png", "a3.ogg"],
    "continuação após a manual: só A (B apagada), sem repetir a manual");
  assert.equal(restManual.body.hasMore, false);
  assert.equal(restManual.body.total, 5, "total pós-filtro = manual(2) + A(3)");

  await stopServer();

  // ---- Instância 2: sem conta — fluxo de QR completo ----
  writeState({ linked: false });
  startServer();
  await waitFor(async () => {
    const r = await fetch(`${BASE}/health`);
    return r.ok ? await r.json() : null;
  });

  const loggedOut = await getJson("/auth/status");
  assert.equal(loggedOut.state, "logged_out", `sem conta devolve logged_out limpo: ${JSON.stringify(loggedOut)}`);
  const pidsAtStatus = spawnPids().length;
  assert.ok(pidsAtStatus >= 1, "sonda de auth/status arrancou o signal-cli uma vez");

  // Sem conta o processo é suspenso logo após listAccounts, e /auth/status
  // repetido não volta a arrancar a JVM (antes ficava vivo e/ou relançava).
  const loggedOut2 = await getJson("/auth/status");
  assert.equal(loggedOut2.state, "logged_out");
  await new Promise((r) => setTimeout(r, 400));
  assert.equal(spawnPids().length, pidsAtStatus, "/auth/status repetido sem conta não relança a JVM");

  const qr1 = (await getJson("/auth/qr")).qr;
  assert.ok(typeof qr1 === "string" && qr1.startsWith("sgnl://linkdevice?"), `QR é o URI de aprovisionamento: ${qr1}`);
  assert.equal(spawnPids().length, pidsAtStatus + 1, "pedir QR relança o signal-cli suspenso");
  const qr2 = (await getJson("/auth/qr")).qr;
  assert.equal(qr2, qr1, "segundo pedido de QR devolve o MESMO URI enquanto finishLink espera");

  const during = await getJson("/auth/status");
  assert.equal(during.state, "waiting_qr", `durante o link, status é waiting_qr sem sondar: ${JSON.stringify(during)}`);

  const loggedIn = await waitFor(async () => {
    const a = await getJson("/auth/status");
    return a.state === "logged_in" ? a : null;
  }, 15000);
  assert.match(loggedIn.detail, /signal-cli/);
  assert.ok(existsSync(logPath) && readFileSync(logPath, "utf8").includes("finishLink"), "finishLink foi chamado uma vez");
  await stopServer();

  // ===== Bridge v1.5: setup de dependências (signal-cli + Java 25) =====
  const setup = await createSetupFixture();
  setupRoot = setup.root;
  setupDownloadServer = setup.downloadServer;
  const isWin = process.platform === "win32";
  const javaName = isWin ? "java.exe" : "java";
  const cliBinName = isWin ? "signal-cli.bat" : "signal-cli";
  const waitHealth = () =>
    waitFor(async () => {
      const r = await fetch(`${BASE}/health`);
      return r.ok ? true : null;
    });

  // ---- A: em falta → cartão de permissão (sem downloads) → instalar → pronto ----
  const toolsA = join(setup.root, "tools-a");
  const catalogA = setup.writeCatalog("a");
  startServer(setup.serverEnv("a", toolsA, catalogA));
  await waitHealth();

  const needed = await getJson("/auth/status");
  assert.equal(needed.state, "error", `sem ferramentas o estado é error: ${JSON.stringify(needed)}`);
  assert.equal(needed.setup?.status, "needed", `setup needed com artefactos: ${JSON.stringify(needed.setup)}`);
  assert.equal(needed.setup.canInstall, true);
  assert.deepEqual(needed.setup.artifacts.map((a) => a.id), ["signal-cli", "jre"]);
  const cliArt = needed.setup.artifacts[0];
  const jreArt = needed.setup.artifacts[1];
  assert.equal(cliArt.destination, join(toolsA, "signal-cli-0.14.11"));
  assert.equal(cliArt.license, "GPL-3.0");
  assert.equal(cliArt.downloadBytes, setup.signalArchive.length);
  assert.ok(cliArt.sourceUrl.startsWith(setup.downloadBase), `origem visível no cartão: ${cliArt.sourceUrl}`);
  assert.equal(jreArt.destination, join(toolsA, "jre25-25.0.5.1+2"));
  assert.equal(jreArt.license, "GPL-2.0+CE");
  assert.equal(jreArt.downloadBytes, setup.jreServed.length);
  assert.equal(setup.downloadLog.length, 0, "sondar /auth/status NÃO descarrega nada");
  assert.equal((await getJson("/auth/qr")).qr, null, "com setup pendente não há QR");
  assert.equal(setup.downloadLog.length, 0, "e /auth/qr também não descarrega nada");

  const installStart = await postJson("/setup/install");
  assert.equal(installStart.status, 200);
  assert.ok(
    ["downloading", "extracting"].includes(installStart.body?.status),
    `install arranca download assíncrono: ${JSON.stringify(installStart.body)}`,
  );
  const installed = await waitFor(async () => {
    const s = await getJson("/auth/status");
    return s.setup == null ? s : null;
  }, 20000);
  assert.ok(!Object.hasOwn(installed, "setup"), "depois de instalar, /auth/status já não traz setup");
  assert.ok(existsSync(join(toolsA, "signal-cli-0.14.11", "bin", cliBinName)), "signal-cli extraído no destino");
  assert.ok(
    existsSync(join(toolsA, "signal-cli-0.14.11", "lib", "signal-cli-0.14.11.jar")),
    "lib do signal-cli extraída",
  );
  assert.ok(
    existsSync(join(toolsA, "jre25-25.0.5.1+2", "bin", javaName)),
    "JRE extraído (conteúdo do arquivo na raiz do destino)",
  );
  assert.ok(existsSync(join(setup.root, "session-a")), "sessão isolada usada");
  assert.ok(!existsSync(join(toolsA, ".tmp")), ".tmp limpo depois de instalar");
  assert.ok(
    setup.downloadLog.includes("/signal-cli.tar.gz") && setup.downloadLog.includes(setup.jreRoute),
    `ambos os arquivos foram descarregados: ${JSON.stringify(setup.downloadLog)}`,
  );
  const downloadsAfterInstall = setup.downloadLog.length;
  const cancelIdle = await postJson("/setup/cancel");
  assert.equal(cancelIdle.status, 200, "cancel sem instalação em curso é inofensivo");
  await stopServer();

  // Processo novo sobre a mesma pasta: deteta as ferramentas e não volta a pedir setup.
  startServer(setup.serverEnv("a2", toolsA, catalogA));
  await waitHealth();
  const afterRestart = await getJson("/auth/status");
  assert.ok(
    !Object.hasOwn(afterRestart, "setup"),
    `ferramentas instaladas são detetadas num processo novo: ${JSON.stringify(afterRestart)}`,
  );
  assert.equal(setup.downloadLog.length, downloadsAfterInstall, "deteção não descarrega nada");
  await stopServer();

  // ---- B: cancelar a meio do download limpa .tmp e volta a pedir permissão ----
  const toolsB = join(setup.root, "tools-b");
  const catalogB = setup.writeCatalog("b", {
    signal: {
      url: `${setup.downloadBase}/slow-signal.tar.gz`,
      downloadBytes: setup.slowArchive.length,
    },
  });
  startServer(setup.serverEnv("b", toolsB, catalogB));
  await waitHealth();
  assert.equal((await getJson("/auth/status")).setup?.status, "needed");
  await postJson("/setup/install");
  const downloading = await waitFor(async () => {
    const s = await getJson("/auth/status");
    return s.setup?.status === "downloading" && (s.setup.progress?.downloadedBytes ?? 0) > 0 ? s : null;
  }, 10000);
  assert.ok(downloading.setup.progress.percent > 0, `progresso percentual visível: ${JSON.stringify(downloading.setup.progress)}`);
  const cancelMid = await postJson("/setup/cancel");
  assert.equal(cancelMid.status, 200);
  const afterCancel = await getJson("/auth/status");
  assert.equal(
    afterCancel.setup?.status,
    "needed",
    `depois de cancelar volta a needed (não fica erro): ${JSON.stringify(afterCancel.setup)}`,
  );
  assert.equal(afterCancel.setup.canInstall, true);
  assert.ok(!existsSync(join(toolsB, ".tmp")), "cancelar remove .tmp");
  assert.ok(!existsSync(join(toolsB, "signal-cli-0.14.11")), "cancelar não deixa instalação a meio");
  await stopServer();

  // ---- C: SHA-256 errado → erro honesto, nada extraído, .tmp limpo ----
  const toolsC = join(setup.root, "tools-c");
  const catalogC = setup.writeCatalog("c", { signal: { sha256: "0".repeat(64) } });
  startServer(setup.serverEnv("c", toolsC, catalogC));
  await waitHealth();
  assert.equal((await getJson("/auth/status")).setup?.status, "needed");
  await postJson("/setup/install");
  const failed = await waitFor(async () => {
    const s = await getJson("/auth/status");
    return s.setup?.status === "error" ? s : null;
  }, 15000);
  assert.match(failed.setup.detail ?? "", /SHA-256/, `detalhe explica o checksum: ${failed.setup.detail}`);
  assert.equal(failed.setup.canInstall, true, "pode tentar novamente");
  assert.equal(failed.setup.artifacts.length, 2, "artefactos continuam listados para retry");
  assert.ok(!existsSync(join(toolsC, "signal-cli-0.14.11")), "checksum errado não instala signal-cli");
  assert.ok(!existsSync(join(toolsC, "jre25-25.0.5.1+2")), "checksum errado não instala JRE");
  assert.ok(!existsSync(join(toolsC, ".tmp")), "checksum errado limpa .tmp");
  await stopServer();

  console.log("signal bridge: OK (daemon falso; sem conta real)");
} catch (err) {
  console.error("signal bridge: FALHOU\n", err, "\nstderr:", stderr.slice(-2000));
  process.exitCode = 1;
} finally {
  await stopServer();
  if (setupDownloadServer) {
    setupDownloadServer.closeAllConnections?.();
    await new Promise((resolve) => setupDownloadServer.close(() => resolve()));
  }
  if (setupRoot) {
    try {
      rmSync(setupRoot, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
    } catch {
      /* pasta temporária do teste */
    }
  }
}
