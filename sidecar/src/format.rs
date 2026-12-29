//! Port of `format.mjs`: translation between the bridge manifest markers
//! (`**bold**`, `*italic*`, `~~strike~~`, `` `code` ``) and Signal native
//! styles (`textStyle`/`textStyles`/`bodyRanges` in UTF-16 code units).
//!
//! Rules mirror the JS parser exactly:
//! - per-line parsing, longest marker run decomposed first (`***x***` = bold+italic);
//! - opening only when the next char is non-whitespace, closing only when the
//!   previous visible char is non-whitespace;
//! - monospace content is opaque (nothing is interpreted inside);
//! - unclosed markers fall back to literal text;
//! - `\*`, `\~`, `` \` `` escapes produce the literal marker char;
//! - outgoing ranges are `"start:length:STYLE"` in UTF-16 code units (an
//!   astral emoji counts as 2), overlapping/adjacent same-style ranges merged;
//! - incoming ranges have edge whitespace trimmed per line, unknown styles
//!   (e.g. SPOILER) are dropped, literal markers in plain text are escaped.

use serde_json::Value;

const MARKERS_BOLD: &str = "**";
const MARKERS_ITALIC: &str = "*";
const MARKERS_STRIKETHROUGH: &str = "~~";
const MARKERS_MONOSPACE: &str = "`";

const ORDER: [&str; 4] = ["BOLD", "ITALIC", "STRIKETHROUGH", "MONOSPACE"];

#[derive(Debug, Clone, PartialEq)]
pub struct SignalStyles {
    pub text: String,
    pub text_styles: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
struct StyleRange {
    style: String,
    start: i64,
    end: i64,
}

fn marker_for(style: &str) -> &'static str {
    match style {
        "BOLD" => MARKERS_BOLD,
        "ITALIC" => MARKERS_ITALIC,
        "STRIKETHROUGH" => MARKERS_STRIKETHROUGH,
        "MONOSPACE" => MARKERS_MONOSPACE,
        _ => "",
    }
}

fn is_ws(ch: char) -> bool {
    // JS `\s` covers ASCII whitespace plus Unicode space separators and
    // U+FEFF; `char::is_whitespace` is the same set minus U+FEFF.
    ch.is_whitespace() || ch == '\u{FEFF}'
}

fn utf16_len(s: &str) -> usize {
    s.encode_utf16().count()
}

/// Escapes literal marker chars so the app shows them as plain text.
fn escape_plain(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if matches!(ch, '*' | '~' | '`') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

#[derive(Debug, Clone)]
enum Node {
    Text(String),
    Format {
        style: String,
        children: Vec<Node>,
        last_visible: String,
    },
}

#[derive(Debug, Clone)]
struct Frame {
    format: Option<String>,
    ch: char,
    marker_length: usize,
    marker: String,
    children: Vec<Node>,
    has_content: bool,
    last_visible: String,
}

impl Frame {
    fn root() -> Self {
        Self {
            format: None,
            ch: '\0',
            marker_length: 0,
            marker: String::new(),
            children: Vec::new(),
            has_content: false,
            last_visible: String::new(),
        }
    }
    fn update(&mut self, text: &str) {
        for ch in text.chars() {
            if !is_ws(ch) {
                self.has_content = true;
                self.last_visible.clear();
                self.last_visible.push(ch);
            }
        }
    }
    fn push_text(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        match self.children.last_mut() {
            Some(Node::Text(existing)) => existing.push_str(text),
            _ => self.children.push(Node::Text(text.to_string())),
        }
        self.update(text);
    }
    fn push_node(&mut self, node: Node) {
        match node {
            Node::Text(t) => self.push_text(&t),
            Node::Format {
                style,
                children,
                last_visible,
            } => {
                self.has_content = true;
                self.last_visible = last_visible.clone();
                self.children.push(Node::Format {
                    style,
                    children,
                    last_visible,
                });
            }
        }
    }
}

fn runs_for(ch: char) -> &'static [(&'static str, usize)] {
    match ch {
        '*' => &[("BOLD", 2), ("ITALIC", 1)],
        '~' => &[("STRIKETHROUGH", 2)],
        '`' => &[("MONOSPACE", 1)],
        _ => &[],
    }
}

fn count_run(chars: &[char], pos: usize, ch: char) -> usize {
    let mut i = pos;
    while i < chars.len() && chars[i] == ch {
        i += 1;
    }
    i - pos
}

fn parse_line(line: &str) -> Vec<Node> {
    let chars: Vec<char> = line.chars().collect();
    let mut stack: Vec<Frame> = vec![Frame::root()];
    let mut pos = 0usize;

    while pos < chars.len() {
        // 0) Declared escape: \*, \~ or \` produce the literal marker.
        if chars[pos] == '\\' && pos + 1 < chars.len() && matches!(chars[pos + 1], '*' | '~' | '`')
        {
            let literal = chars[pos + 1].to_string();
            stack.last_mut().expect("root frame").push_text(&literal);
            pos += 2;
            continue;
        }

        // 1) Close the format open on top of the stack.
        let frame_format = stack.last().expect("frame").format.clone();
        if let Some(fmt) = frame_format {
            let ch = chars[pos];
            let (fch, mlen, has_content, last_visible) = {
                let f = stack.last().expect("frame");
                (f.ch, f.marker_length, f.has_content, f.last_visible.clone())
            };
            let run_length = if ch == fch {
                count_run(&chars, pos, ch)
            } else {
                0
            };
            let prev_is_ws = pos > 0 && is_ws(chars[pos - 1]);
            let last_is_ws = last_visible.chars().next().is_some_and(is_ws);
            if run_length >= mlen && !prev_is_ws && has_content && !last_is_ws {
                let frame = stack.pop().expect("frame to close");
                let node = Node::Format {
                    style: frame.format.unwrap_or_default(),
                    children: frame.children,
                    last_visible: frame.last_visible,
                };
                stack.last_mut().expect("parent frame").push_node(node);
                pos += mlen;
                continue;
            }
            // Inside monospace nothing else is interpreted: only the close above.
            if fmt == "MONOSPACE" {
                let s = ch.to_string();
                stack.last_mut().expect("frame").push_text(&s);
                pos += 1;
                continue;
            }
        }

        // 2) Opening: symmetric run decomposed longest-first.
        let ch = chars[pos];
        let entries = runs_for(ch);
        if !entries.is_empty() {
            let run_length = count_run(&chars, pos, ch);
            let next = chars.get(pos + run_length);
            if let Some(&next_ch) = next {
                if !is_ws(next_ch) {
                    let mut remaining = run_length;
                    let mut consumed = 0usize;
                    while remaining > 0 {
                        let Some(&(style, len)) = entries.iter().find(|e| e.1 <= remaining) else {
                            break;
                        };
                        stack.push(Frame {
                            format: Some(style.to_string()),
                            ch,
                            marker_length: len,
                            marker: marker_for(style).to_string(),
                            children: Vec::new(),
                            has_content: false,
                            last_visible: String::new(),
                        });
                        remaining -= len;
                        consumed += len;
                    }
                    if consumed > 0 {
                        pos += consumed;
                        continue;
                    }
                }
            }
        }

        // 3) Literal text.
        let s = ch.to_string();
        stack.last_mut().expect("frame").push_text(&s);
        pos += 1;
    }

    // Missing closes: opening markers become literal text.
    while stack.len() > 1 {
        let frame = stack.pop().expect("unclosed frame");
        let marker = frame.marker.clone();
        let top = stack.last_mut().expect("parent frame");
        top.push_text(&marker);
        for child in frame.children {
            top.push_node(child);
        }
    }
    stack.pop().expect("root").children
}

/// Converts manifest-marker text into `{ text, textStyles }` for sending.
pub fn markers_to_signal_styles(input: &str) -> SignalStyles {
    let mut plain = String::new();
    let mut ranges: Vec<(String, usize, usize)> = Vec::new();

    fn emit(nodes: &[Node], plain: &mut String, ranges: &mut Vec<(String, usize, usize)>) {
        for node in nodes {
            match node {
                Node::Text(t) => plain.push_str(t),
                Node::Format {
                    style, children, ..
                } => {
                    let start = utf16_len(plain);
                    emit(children, plain, ranges);
                    let length = utf16_len(plain) - start;
                    if length > 0 {
                        ranges.push((style.clone(), start, length));
                    }
                }
            }
        }
    }

    for (index, line) in input.split('\n').enumerate() {
        if index > 0 {
            plain.push('\n');
        }
        emit(&parse_line(line), &mut plain, &mut ranges);
    }

    // Merge overlapping/adjacent ranges of the same style (e.g. ****text****).
    ranges.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    let mut merged: Vec<(String, usize, usize)> = Vec::new();
    for (style, start, length) in ranges {
        if let Some(last) = merged.last_mut() {
            if last.0 == style && start <= last.1 + last.2 {
                last.2 = (last.1 + last.2).max(start + length) - last.1;
                continue;
            }
        }
        merged.push((style, start, length));
    }

    SignalStyles {
        text: plain,
        text_styles: merged
            .iter()
            .map(|(s, start, len)| format!("{start}:{len}:{s}"))
            .collect(),
    }
}

fn normalize_styles(styles: &Value) -> Vec<StyleRange> {
    let mut out = Vec::new();
    let Some(list) = styles.as_array() else {
        return out;
    };
    for entry in list {
        let (style_raw, start, length) = if let Some(s) = entry.as_str() {
            // "start:length:STYLE"
            let mut parts = s.splitn(3, ':');
            let (a, b, c) = (parts.next(), parts.next(), parts.next());
            match (a, b, c) {
                (Some(a), Some(b), Some(c))
                    if !a.is_empty()
                        && a.chars().all(|c| c.is_ascii_digit())
                        && !b.is_empty()
                        && b.chars().all(|c| c.is_ascii_digit())
                        && !c.is_empty() =>
                {
                    (
                        c.to_string(),
                        a.parse::<f64>().unwrap_or(f64::NAN),
                        b.parse::<f64>().unwrap_or(f64::NAN),
                    )
                }
                _ => continue,
            }
        } else if let Some(obj) = entry.as_object() {
            let start = obj.get("start").and_then(number_as_f64);
            let length = obj.get("length").and_then(number_as_f64);
            let style = obj
                .get("style")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            (style, start.unwrap_or(f64::NAN), length.unwrap_or(f64::NAN))
        } else {
            continue;
        };
        let style = style_raw.to_uppercase();
        if !ORDER.contains(&style.as_str())
            || !start.is_finite()
            || !length.is_finite()
            || length <= 0.0
        {
            continue;
        }
        let start_i = start as i64;
        out.push(StyleRange {
            style,
            start: start_i,
            end: start_i.saturating_add(length as i64),
        });
    }
    out
}

fn number_as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

/// Converts one line's UTF-16 offsets to char indices. Offsets that fall in
/// the middle of a surrogate pair (invalid input) snap to that char.
fn utf16_to_char_index(chars: &[char], utf16_pos: i64) -> usize {
    if utf16_pos <= 0 {
        return 0;
    }
    let target = utf16_pos as usize;
    let mut acc = 0usize;
    for (i, ch) in chars.iter().enumerate() {
        let w = ch.len_utf16();
        if acc + w > target {
            return i;
        }
        acc += w;
        if acc == target {
            return i + 1;
        }
    }
    chars.len()
}

fn apply_to_line(line: &str, styles: &[StyleRange]) -> String {
    let chars: Vec<char> = line.chars().collect();
    // Trim edge whitespace per range: the app only opens/closes markers next
    // to a non-whitespace char, so formatting the space itself is invisible
    // but losing the marker would not be.
    let mut ranges: Vec<(String, usize, usize)> = Vec::new(); // style, start char idx, end char idx
    for s in styles {
        let mut start = utf16_to_char_index(&chars, s.start.max(0));
        let mut end = utf16_to_char_index(&chars, s.end.min(utf16_len(line) as i64));
        while start < end && is_ws(chars[start]) {
            start += 1;
        }
        while end > start && is_ws(chars[end - 1]) {
            end -= 1;
        }
        if start < end {
            ranges.push((s.style.clone(), start, end));
        }
    }
    if ranges.is_empty() {
        return escape_plain(line);
    }

    let mut boundaries: Vec<usize> = vec![0, chars.len()];
    for (_, a, b) in &ranges {
        boundaries.push(*a);
        boundaries.push(*b);
    }
    boundaries.sort_unstable();
    boundaries.dedup();

    let mut out = String::new();
    let mut previous: Vec<&str> = Vec::new();
    for w in boundaries.windows(2) {
        let (start, end) = (w[0], w[1]);
        let active: Vec<&str> = ORDER
            .iter()
            .copied()
            .filter(|style| {
                ranges
                    .iter()
                    .any(|(rs, a, b)| rs == style && *a <= start && *b >= end)
            })
            .collect();
        // Close everything and reopen per segment: overlapping ranges
        // without perfect nesting become valid nested segments.
        for style in previous.iter().rev() {
            out.push_str(marker_for(style));
        }
        for style in &active {
            out.push_str(marker_for(style));
        }
        let segment: String = chars[start..end].iter().collect();
        out.push_str(&escape_plain(&segment));
        previous = active;
    }
    for style in previous.iter().rev() {
        out.push_str(marker_for(style));
    }
    out
}

/// Converts incoming signal-cli styles (`[{style,start,length}]` objects or
/// `"start:length:STYLE"` strings, UTF-16 units) to manifest markers.
/// Ranges crossing newlines are applied line by line.
pub fn signal_styles_to_markers(text: &str, styles: &Value) -> String {
    if text.is_empty() {
        return text.to_string();
    }
    let normalized = normalize_styles(styles);
    let mut offset: i64 = 0;
    let mut out_lines: Vec<String> = Vec::new();
    for line in text.split('\n') {
        let line_start = offset;
        offset += utf16_len(line) as i64 + 1;
        let line_len = utf16_len(line) as i64;
        let local: Vec<StyleRange> = normalized
            .iter()
            .filter(|s| s.end > line_start && s.start < line_start + line_len)
            .map(|s| StyleRange {
                style: s.style.clone(),
                start: s.start - line_start,
                end: s.end - line_start,
            })
            .collect();
        out_lines.push(apply_to_line(line, &local));
    }
    out_lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn golden_outgoing_all_styles_emoji_utf16() {
        // Golden case from test.mjs (festive send): 🎉 is 2 UTF-16 units,
        // hence BOLD 0:8, and ***ambos*** yields both styles at 40:5.
        let r = markers_to_signal_styles(
            "**🎉 festa** e *itálico* e `código` e ~~riscado~~ e ***ambos***",
        );
        assert_eq!(r.text, "🎉 festa e itálico e código e riscado e ambos");
        assert_eq!(
            r.text_styles,
            vec![
                "0:8:BOLD",
                "11:7:ITALIC",
                "21:6:MONOSPACE",
                "30:7:STRIKETHROUGH",
                "40:5:BOLD",
                "40:5:ITALIC"
            ]
        );
    }

    #[test]
    fn escapes_are_literal_and_do_not_shift_offsets() {
        let r = markers_to_signal_styles("\\*literal\\* e **negrito**");
        assert_eq!(r.text, "*literal* e negrito");
        assert_eq!(r.text_styles, vec!["12:7:BOLD"]);
    }

    #[test]
    fn unclosed_markers_fall_back_to_literal() {
        let r = markers_to_signal_styles("**abc e *def");
        assert_eq!(r.text, "**abc e *def");
        assert!(r.text_styles.is_empty());
        let r2 = markers_to_signal_styles("~~riscado");
        assert_eq!(r2.text, "~~riscado");
        assert!(r2.text_styles.is_empty());
    }

    #[test]
    fn triple_run_is_bold_plus_italic() {
        let r = markers_to_signal_styles("***texto***");
        assert_eq!(r.text, "texto");
        assert_eq!(r.text_styles, vec!["0:5:BOLD", "0:5:ITALIC"]);
    }

    #[test]
    fn monospace_is_opaque() {
        let r = markers_to_signal_styles("`**not bold**`");
        assert_eq!(r.text, "**not bold**");
        assert_eq!(r.text_styles, vec!["0:12:MONOSPACE"]);
    }

    #[test]
    fn quadruple_run_merges_into_one_range() {
        let r = markers_to_signal_styles("****texto****");
        assert_eq!(r.text, "texto");
        assert_eq!(r.text_styles, vec!["0:5:BOLD"]);
    }

    #[test]
    fn multiline_offsets_include_newline() {
        let r = markers_to_signal_styles("**a**\n*b*");
        assert_eq!(r.text, "a\nb");
        assert_eq!(r.text_styles, vec!["0:1:BOLD", "2:1:ITALIC"]);
    }

    #[test]
    fn open_requires_non_ws_next_close_requires_non_ws_prev() {
        // "** x**" cannot open (space next); "**x **" cannot close (space prev).
        let r = markers_to_signal_styles("** x** e **y **");
        assert_eq!(r.text, "** x** e **y **");
        assert!(r.text_styles.is_empty());
    }

    #[test]
    fn incoming_plain_markers_are_escaped() {
        assert_eq!(
            signal_styles_to_markers("a * b ~ c ` d", &json!([])),
            "a \\* b \\~ c \\` d"
        );
    }

    #[test]
    fn incoming_bold_with_literal_outside() {
        assert_eq!(
            signal_styles_to_markers("negrito e *literal*", &json!(["0:7:BOLD"])),
            "**negrito** e \\*literal\\*"
        );
    }

    #[test]
    fn incoming_all_styles_objects() {
        let styles = json!([
            {"style":"BOLD","start":0,"length":7},
            {"style":"ITALIC","start":0,"length":7},
            {"style":"ITALIC","start":8,"length":7},
            {"style":"MONOSPACE","start":16,"length":4},
            {"style":"STRIKETHROUGH","start":21,"length":7},
        ]);
        assert_eq!(
            signal_styles_to_markers("negrito itálico mono riscado", &styles),
            "***negrito*** *itálico* `mono` ~~riscado~~"
        );
    }

    #[test]
    fn incoming_spoiler_is_dropped() {
        let styles = json!([
            {"style":"BOLD","start":0,"length":7},
            {"style":"SPOILER","start":8,"length":4},
        ]);
        assert_eq!(
            signal_styles_to_markers("editado aqui", &styles),
            "**editado** aqui"
        );
    }

    #[test]
    fn incoming_multiline_range_splits_per_line() {
        let styles = json!([{"style":"BOLD","start":0,"length":5}]);
        assert_eq!(
            signal_styles_to_markers("ab\ncd", &styles),
            "**ab**\n**cd**"
        );
    }

    #[test]
    fn incoming_edge_whitespace_is_trimmed_out_of_markers() {
        let styles = json!([{"style":"BOLD","start":0,"length":5}]);
        assert_eq!(signal_styles_to_markers(" abc ", &styles), " **abc** ");
    }

    #[test]
    fn incoming_emoji_offsets_are_utf16() {
        // "🎉 festa" is 8 UTF-16 units even though it is 7 chars.
        let styles = json!([{"style":"BOLD","start":0,"length":8}]);
        assert_eq!(
            signal_styles_to_markers("🎉 festa!", &styles),
            "**🎉 festa**!"
        );
    }
}
