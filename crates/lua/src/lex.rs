//! Lexer.

use crate::num::str2d;
use crate::value::{Heap, StrRef};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Tok {
    Eof,
    Name,
    Str,
    Num,
    Concat,
    Dots,
    Eq,
    Ge,
    Le,
    Ne,
    Ch(u8),
    /// A reserved word, as an index into `WORDS`.
    Kw(Kw),
}

macro_rules! words { ($($v:ident $s:literal),*) => {
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub(crate) enum Kw { $($v),* }
    const WORDS: &[(&str, Kw)] = &[$(($s, Kw::$v)),*];
} }
words!(And "and", Break "break", Do "do", Else "else", Elseif "elseif", End "end", False "false", For "for",
    Function "function", If "if", In "in", Local "local", Nil "nil", Not "not", Or "or", Repeat "repeat",
    Return "return", Then "then", True "true", Until "until", While "while");

#[derive(Clone, Copy)]
pub(crate) struct Lexeme {
    pub tok: Tok,
    pub num: f64,
    pub s: StrRef,
}

pub(crate) struct Lexer<'a> {
    src: &'a [u8],
    pos: usize,
    pub line: u32,
    pub chunk: Vec<u8>,
    /// Text of the current token, for error messages.
    buf: Vec<u8>,
}

/// `luaO_chunkid`: how a chunk is named in messages.
pub(crate) fn chunk_id(name: &[u8]) -> Vec<u8> {
    const MAX: usize = 60;
    match name.first() {
        Some(b'=') => name[1..].iter().copied().take(MAX - 1).collect(),
        Some(b'@') => {
            let n = &name[1..];
            let room = MAX - 8;
            if n.len() > room { [b"...", &n[n.len() - room..]].concat() } else { n.to_vec() }
        }
        _ => {
            let room = MAX - 17;
            let line = name.iter().position(|c| matches!(c, b'\n' | b'\r')).unwrap_or(name.len());
            let cut = line.min(room);
            let dots: &[u8] = if cut < name.len() { b"..." } else { b"" };
            [b"[string \"", &name[..cut], dots, b"\"]"].concat()
        }
    }
}

type Res<T> = Result<T, Vec<u8>>;

impl<'a> Lexer<'a> {
    pub fn new(chunk: Vec<u8>, src: &'a [u8]) -> Self {
        let pos =
            if src.first() == Some(&b'#') { src.iter().position(|c| *c == b'\n').unwrap_or(src.len()) } else { 0 };
        Lexer { src, pos, line: 1, chunk, buf: Vec::new() }
    }
    fn cur(&self) -> Option<u8> {
        self.src.get(self.pos).copied()
    }
    pub fn message(&self, msg: &str) -> Vec<u8> {
        [&self.chunk, format!(":{}: {}", self.line, msg).as_bytes()].concat()
    }
    pub fn error_near(&self, msg: &str, tok: Tok) -> Vec<u8> {
        let near: Vec<u8> = match tok {
            Tok::Name | Tok::Str | Tok::Num => self.buf.split(|c| *c == 0).next().unwrap_or_default().to_vec(),
            _ => tok_text(tok).into_bytes(),
        };
        [&self.message(msg), &b" near '"[..], &near, b"'"].concat()
    }
    fn save(&mut self) {
        self.buf.extend(self.cur());
        self.pos += 1;
    }
    fn newline(&mut self) {
        let c = self.cur();
        self.pos += 1;
        if matches!(self.cur(), Some(b'\n' | b'\r')) && self.cur() != c {
            self.pos += 1;
        }
        self.line += 1;
    }
    /// Length of `[==[`, or `None`; the position stays on the first bracket.
    fn long_open(&self, bracket: u8) -> (usize, bool) {
        let eqs = self.src[self.pos + 1..].iter().take_while(|c| **c == b'=').count();
        (eqs, self.src.get(self.pos + 1 + eqs) == Some(&bracket))
    }
    fn long_text(&mut self, eqs: usize, what: &str) -> Res<()> {
        self.buf.extend_from_slice(&self.src[self.pos..self.pos + eqs + 2]);
        self.pos += eqs + 2;
        if matches!(self.cur(), Some(b'\n' | b'\r')) {
            self.newline();
        }
        loop {
            match self.cur() {
                None => return Err(self.error_near(&format!("unfinished long {what}"), Tok::Eof)),
                Some(b']') if self.long_open(b']') == (eqs, true) => {
                    self.buf.extend_from_slice(&self.src[self.pos..self.pos + eqs + 2]);
                    self.pos += eqs + 2;
                    return Ok(());
                }
                Some(b'[') if eqs == 0 && self.long_open(b'[') == (0, true) => {
                    return Err(self.error_near("nesting of [[...]] is deprecated", Tok::Ch(b'[')));
                }
                Some(b'\n' | b'\r') => {
                    self.buf.push(b'\n');
                    self.newline();
                }
                _ => self.save(),
            }
        }
    }
    fn short_string(&mut self, q: u8) -> Res<()> {
        self.save();
        loop {
            match self.cur() {
                None => return Err(self.error_near("unfinished string", Tok::Eof)),
                Some(b'\n' | b'\r') => return Err(self.error_near("unfinished string", Tok::Str)),
                Some(b'\\') => {
                    self.pos += 1;
                    let c = match self.cur() {
                        None => continue,
                        Some(b'\n' | b'\r') => {
                            self.buf.push(b'\n');
                            self.newline();
                            continue;
                        }
                        Some(c @ b'0'..=b'9') => {
                            let mut v = u32::from(c - b'0');
                            self.pos += 1;
                            for _ in 0..2 {
                                let Some(d @ b'0'..=b'9') = self.cur() else { break };
                                v = v * 10 + u32::from(d - b'0');
                                self.pos += 1;
                            }
                            if v > 255 {
                                return Err(self.error_near("escape sequence too large", Tok::Str));
                            }
                            self.buf.push(v as u8);
                            continue;
                        }
                        Some(c) => c,
                    };
                    self.buf.push(match c {
                        b'a' => 7,
                        b'b' => 8,
                        b'f' => 12,
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'v' => 11,
                        c => c,
                    });
                    self.pos += 1;
                }
                Some(c) => {
                    self.save();
                    if c == q {
                        return Ok(());
                    }
                }
            }
        }
    }
    pub fn next(&mut self, heap: &mut Heap) -> Res<Lexeme> {
        self.buf.clear();
        let mut out = Lexeme { tok: Tok::Eof, num: 0.0, s: heap.str(b"") };
        out.tok = loop {
            let Some(c) = self.cur() else { break Tok::Eof };
            let peek = self.src.get(self.pos + 1).copied();
            match c {
                b'\n' | b'\r' => self.newline(),
                c if crate::num::is_space(c) => self.pos += 1,
                b'-' if peek == Some(b'-') => {
                    self.pos += 2;
                    if self.cur() == Some(b'[')
                        && let (eqs, true) = self.long_open(b'[')
                    {
                        self.long_text(eqs, "comment")?;
                        self.buf.clear();
                        continue;
                    }
                    while !matches!(self.cur(), None | Some(b'\n' | b'\r')) {
                        self.pos += 1;
                    }
                }
                b'[' => {
                    let (eqs, open) = self.long_open(b'[');
                    if open {
                        self.long_text(eqs, "string")?;
                        out.s = heap.str(&self.buf[eqs + 2..self.buf.len() - eqs - 2]);
                        break Tok::Str;
                    }
                    if eqs > 0 {
                        self.buf.extend_from_slice(&self.src[self.pos..self.pos + 1 + eqs]);
                        return Err(self.error_near("invalid long string delimiter", Tok::Str));
                    }
                    self.pos += 1;
                    break Tok::Ch(b'[');
                }
                b'"' | b'\'' => {
                    self.short_string(c)?;
                    out.s = heap.str(&self.buf[1..self.buf.len() - 1]);
                    break Tok::Str;
                }
                b'=' | b'<' | b'>' | b'~' if peek == Some(b'=') => {
                    self.pos += 2;
                    break match c {
                        b'=' => Tok::Eq,
                        b'<' => Tok::Le,
                        b'>' => Tok::Ge,
                        _ => Tok::Ne,
                    };
                }
                b'.' if peek == Some(b'.') => {
                    self.pos += 2;
                    if self.cur() == Some(b'.') {
                        self.pos += 1;
                        break Tok::Dots;
                    }
                    break Tok::Concat;
                }
                c if c.is_ascii_digit() || c == b'.' && peek.is_some_and(|p| p.is_ascii_digit()) => {
                    while matches!(self.cur(), Some(b'0'..=b'9' | b'.')) {
                        self.save();
                    }
                    if matches!(self.cur(), Some(b'e' | b'E')) {
                        self.save();
                        if matches!(self.cur(), Some(b'+' | b'-')) {
                            self.save();
                        }
                    }
                    while matches!(self.cur(), Some(c) if c.is_ascii_alphanumeric() || c == b'_') {
                        self.save();
                    }
                    let Some(n) = str2d(&self.buf) else { return Err(self.error_near("malformed number", Tok::Num)) };
                    out.num = n;
                    break Tok::Num;
                }
                c if c.is_ascii_alphabetic() || c == b'_' => {
                    while matches!(self.cur(), Some(c) if c.is_ascii_alphanumeric() || c == b'_') {
                        self.save();
                    }
                    if let Some((_, k)) = WORDS.iter().find(|(w, _)| w.as_bytes() == self.buf) {
                        break Tok::Kw(*k);
                    }
                    out.s = heap.str(&self.buf);
                    break Tok::Name;
                }
                c => {
                    self.pos += 1;
                    break Tok::Ch(c);
                }
            }
        };
        out.s = heap.intern_long(out.s);
        Ok(out)
    }
}

pub(crate) fn tok_text(t: Tok) -> String {
    match t {
        Tok::Eof => "<eof>".into(),
        Tok::Name => "<name>".into(),
        Tok::Str => "<string>".into(),
        Tok::Num => "<number>".into(),
        Tok::Concat => "..".into(),
        Tok::Dots => "...".into(),
        Tok::Eq => "==".into(),
        Tok::Ge => ">=".into(),
        Tok::Le => "<=".into(),
        Tok::Ne => "~=".into(),
        Tok::Ch(c) if c.is_ascii_control() => format!("char({c})"),
        Tok::Ch(c) => (c as char).to_string(),
        Tok::Kw(k) => WORDS.iter().find(|w| w.1 == k).map_or("", |w| w.0).into(),
    }
}
