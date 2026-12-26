// Strawberry — tradução da formatação Signal <-> marcadores declarados.
//
// O contrato bridge transporta `text` como string simples COM os marcadores
// do manifesto (bold `**`, italic `*`, strikethrough `~~`, code `` ` ``), mas
// o protocolo Signal não conhece sintaxe: os estilos viajam como METADADOS
// (BodyRange: start/length em UTF-16 code units + style). É esta bridge que
// traduz nos dois sentidos:
//   saída: marcadores -> texto simples + `textStyle` ["start:length:STYLE"]
//   entrada: `textStyles` [{style,start,length}] (JsonDataMessage) -> marcadores
// O parser espelha as regras da app (src/lib/formatting.ts no repositório
// Strawberry): por linha, runs decompostos do marcador mais longo para o mais
// curto ("***texto***" = bold + italic), abertura só com próximo char
// não-espaço e fecho só com char anterior não-espaço. Estilos sem equivalente
// nos formatos core (SPOILER) perdem-se na entrada e ficam texto simples.
// Offsets em UTF-16 code units = índices/length de string JS — alinham direto.

const MARKERS = { BOLD: "**", ITALIC: "*", STRIKETHROUGH: "~~", MONOSPACE: "`" };
/** Escape declarado no manifesto: `\*` produz um asterisco literal. */
const ESCAPE = "\\";
const ESCAPABLE = new Set(["*", "~", "`"]);
/** Escapa marcadores literais para que a app os mostre como texto simples. */
const escapePlain = (text) => text.replace(/[*~`]/g, (ch) => ESCAPE + ch);
/** Ordem canónica de abertura; o fecho usa a inversa (aninhamento correto). */
const ORDER = ["BOLD", "ITALIC", "STRIKETHROUGH", "MONOSPACE"];
/** Runs simétricos por caractere, do mais longo para o mais curto. */
const RUNS = {
  "*": [
    { style: "BOLD", length: 2 },
    { style: "ITALIC", length: 1 },
  ],
  "~": [{ style: "STRIKETHROUGH", length: 2 }],
  "`": [{ style: "MONOSPACE", length: 1 }],
};

const isWs = (ch) => ch !== undefined && /\s/.test(ch);

function countRun(text, pos, end, ch) {
  let i = pos;
  while (i < end && text[i] === ch) i++;
  return i - pos;
}

// ---------------------------------------------------------------------------
// Saída: marcadores -> { texto simples, textStyles }
// ---------------------------------------------------------------------------

function parseLine(line) {
  const root = { format: null, children: [], hasContent: false, lastVisible: "" };
  const stack = [root];
  const top = () => stack[stack.length - 1];

  const update = (frame, text) => {
    for (const ch of text) {
      if (!isWs(ch)) {
        frame.hasContent = true;
        frame.lastVisible = ch;
      }
    }
  };
  const pushText = (frame, text) => {
    if (!text) return;
    const last = frame.children[frame.children.length - 1];
    if (last?.kind === "text") last.text += text;
    else frame.children.push({ kind: "text", text });
    update(frame, text);
  };
  const pushNode = (frame, node) => {
    if (node.kind === "text") return pushText(frame, node.text);
    frame.children.push(node);
    frame.hasContent = true;
    frame.lastVisible = node.lastVisible;
  };
  const closeTop = () => {
    const frame = stack.pop();
    pushNode(top(), {
      kind: "format",
      style: frame.format,
      children: frame.children,
      lastVisible: frame.lastVisible,
    });
  };

  let pos = 0;
  while (pos < line.length) {
    const frame = top();

    // 0) Escape declarado: `\*`, `\~` ou `` \` `` produzem o marcador literal.
    if (line[pos] === ESCAPE && pos + 1 < line.length && ESCAPABLE.has(line[pos + 1])) {
      pushText(top(), line[pos + 1]);
      pos += 2;
      continue;
    }

    // 1) Fecho do formato aberto no topo.
    if (frame.format) {
      const ch = line[pos];
      const runLength = ch === frame.char ? countRun(line, pos, line.length, ch) : 0;
      if (
        runLength >= frame.markerLength &&
        !isWs(line[pos - 1]) &&
        frame.hasContent &&
        !isWs(frame.lastVisible)
      ) {
        closeTop();
        pos += frame.markerLength;
        continue;
      }
      // Dentro de código não se interpreta mais nada: só o fecho acima conta.
      if (frame.format === "MONOSPACE") {
        pushText(frame, ch);
        pos++;
        continue;
      }
    }

    // 2) Abertura: run simétrico decomposto do marcador mais longo.
    const ch = line[pos];
    const entries = RUNS[ch];
    if (entries) {
      const runLength = countRun(line, pos, line.length, ch);
      const next = line[pos + runLength];
      if (next !== undefined && !isWs(next)) {
        let remaining = runLength;
        let consumed = 0;
        while (remaining > 0) {
          const fit = entries.find((e) => e.length <= remaining);
          if (!fit) break;
          stack.push({
            format: fit.style,
            char: ch,
            markerLength: fit.length,
            marker: MARKERS[fit.style],
            children: [],
            hasContent: false,
            lastVisible: "",
          });
          remaining -= fit.length;
          consumed += fit.length;
        }
        if (consumed > 0) {
          pos += consumed;
          continue;
        }
      }
    }

    // 3) Texto literal.
    pushText(top(), ch);
    pos++;
  }

  // Fechos em falta: os marcadores de abertura ficam literais (o par saiu como
  // texto simples, logo o utilizador Signal vê os asteriscos tal como a app
  // os mostraria sem formatação reconhecida).
  while (stack.length > 1) {
    const frame = stack.pop();
    pushText(top(), frame.marker);
    for (const child of frame.children) pushNode(top(), child);
  }
  return root.children;
}

/**
 * Converte o texto com marcadores do manifesto para o envio Signal:
 * `{ text, textStyles }` com textStyles no formato `"start:length:STYLE"`
 * (start/length em UTF-16 code units sobre o texto simples devolvido).
 */
export function markersToSignalStyles(input) {
  const source = typeof input === "string" ? input : "";
  let plain = "";
  const ranges = [];
  const emit = (nodes) => {
    for (const node of nodes) {
      if (node.kind === "text") {
        plain += node.text;
        continue;
      }
      const start = plain.length;
      emit(node.children);
      const length = plain.length - start;
      if (length > 0) ranges.push({ style: node.style, start, length });
    }
  };

  const lines = source.split("\n");
  lines.forEach((line, index) => {
    if (index > 0) plain += "\n";
    emit(parseLine(line));
  });

  // Fundir ranges sobrepostos/adjacentes do mesmo estilo (ex.: ****texto****).
  ranges.sort((a, b) => a.start - b.start || (a.style < b.style ? -1 : a.style > b.style ? 1 : 0));
  const merged = [];
  for (const range of ranges) {
    const last = merged[merged.length - 1];
    if (last && last.style === range.style && range.start <= last.start + last.length) {
      last.length = Math.max(last.start + last.length, range.start + range.length) - last.start;
    } else {
      merged.push({ ...range });
    }
  }
  return { text: plain, textStyles: merged.map((r) => `${r.start}:${r.length}:${r.style}`) };
}

// ---------------------------------------------------------------------------
// Entrada: textStyles do signal-cli -> marcadores do manifesto
// ---------------------------------------------------------------------------

function normalizeStyles(styles) {
  const out = [];
  for (const entry of styles ?? []) {
    let style, start, length;
    if (typeof entry === "string") {
      const match = /^(\d+):(\d+):(.+)$/.exec(entry);
      if (!match) continue;
      start = Number(match[1]);
      length = Number(match[2]);
      style = match[3];
    } else if (entry && typeof entry === "object") {
      start = Number(entry.start);
      length = Number(entry.length);
      style = entry.style;
    } else {
      continue;
    }
    style = typeof style === "string" ? style.toUpperCase() : "";
    if (!(style in MARKERS) || !Number.isFinite(start) || !Number.isFinite(length) || length <= 0) continue;
    out.push({ style, start, end: start + length });
  }
  return out;
}

/** Insere os marcadores de `styles` (já recortados a [0, line.length)) numa linha. */
function applyToLine(line, styles) {
  // Recortar espaços das bordas: a app só abre/fecha marcadores com char
  // não-espaço adjacente — formatar o espaço em si é invisível, perdê-lo não.
  const ranges = [];
  for (const s of styles) {
    let start = Math.max(0, s.start);
    let end = Math.min(line.length, s.end);
    while (start < end && isWs(line[start])) start++;
    while (end > start && isWs(line[end - 1])) end--;
    if (start < end) ranges.push({ style: s.style, start, end });
  }
  if (!ranges.length) return escapePlain(line);

  const boundaries = [...new Set([0, line.length, ...ranges.flatMap((r) => [r.start, r.end])])].sort(
    (a, b) => a - b,
  );
  let out = "";
  let previous = [];
  for (let i = 0; i + 1 < boundaries.length; i++) {
    const start = boundaries[i];
    const end = boundaries[i + 1];
    const active = ORDER.filter((style) => ranges.some((r) => r.style === style && r.start <= start && r.end >= end));
    // Fechar tudo e reabrir por segmento: ranges sobrepostos sem aninhamento
    // perfeito (bold [0,5) + italic [3,8)) viram segmentos aninhados válidos.
    for (const style of [...previous].reverse()) out += MARKERS[style];
    for (const style of active) out += MARKERS[style];
    out += escapePlain(line.slice(start, end));
    previous = active;
  }
  for (const style of [...previous].reverse()) out += MARKERS[style];
  return out;
}

/**
 * Converte os estilos recebidos do signal-cli (`textStyles`/
 * `bodyRanges`: [{style,start,length}] ou "start:length:STYLE", em UTF-16
 * code units) para texto com os marcadores do manifesto. Ranges que cruzam
 * quebras de linha são aplicados linha a linha (o parser da app é por linha).
 */
export function signalStylesToMarkers(text, styles) {
  if (typeof text !== "string" || !text) return text ?? "";
  const normalized = normalizeStyles(styles);
  let offset = 0;
  return text
    .split("\n")
    .map((line) => {
      const lineStart = offset;
      offset += line.length + 1;
      const local = normalized
        .filter((s) => s.end > lineStart && s.start < lineStart + line.length)
        .map((s) => ({ style: s.style, start: s.start - lineStart, end: s.end - lineStart }));
      return applyToLine(line, local);
    })
    .join("\n");
}
