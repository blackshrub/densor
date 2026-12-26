//! Just enough JSON to read the command table that is part of the program.
#[derive(Debug, Clone, PartialEq)]
pub enum Json {
    Null,
    Num(i64),
    Text(String),
    List(Vec<Json>),
    Map(Vec<(String, Json)>),
}
static NULL: Json = Json::Null;
impl Json {
    pub fn get(&self, k: &str) -> &Json {
        match self {
            Json::Map(m) => m.iter().find(|x| x.0 == k).map_or(&NULL, |x| &x.1),
            _ => &NULL,
        }
    }
    pub fn text(&self) -> &str {
        if let Json::Text(s) = self { s } else { "" }
    }
    pub fn num(&self) -> i64 {
        if let Json::Num(n) = self { *n } else { 0 }
    }
    pub fn list(&self) -> &[Json] {
        if let Json::List(v) = self { v } else { &[] }
    }
    pub fn is_null(&self) -> bool {
        *self == Json::Null
    }
    /// Reads trusted text. Anything unexpected is a mistake in the table.
    pub fn read(s: &str) -> Json {
        let b = s.as_bytes();
        let mut at = 0;
        let v = value(b, &mut at);
        assert!(at == b.len(), "text behind the value: {s}");
        v
    }
}
fn value(b: &[u8], at: &mut usize) -> Json {
    match b[*at] {
        b'{' => {
            let mut m = vec![];
            *at += 1;
            while b[*at] != b'}' {
                let Json::Text(k) = value(b, at) else { panic!("a name is no text") };
                assert!(b[*at] == b':');
                *at += 1;
                m.push((k, value(b, at)));
                *at += (b[*at] == b',') as usize;
            }
            *at += 1;
            Json::Map(m)
        }
        b'[' => {
            let mut v = vec![];
            *at += 1;
            while b[*at] != b']' {
                v.push(value(b, at));
                *at += (b[*at] == b',') as usize;
            }
            *at += 1;
            Json::List(v)
        }
        b'"' => {
            let mut s = vec![];
            *at += 1;
            while b[*at] != b'"' {
                if b[*at] == b'\\' {
                    *at += 1;
                    s.push(match b[*at] {
                        b'n' => b'\n',
                        c @ (b'"' | b'\\' | b'/') => c,
                        c => panic!("unknown escape {c}"),
                    });
                } else {
                    s.push(b[*at]);
                }
                *at += 1;
            }
            *at += 1;
            Json::Text(String::from_utf8(s).unwrap())
        }
        b'n' => {
            *at += 4;
            Json::Null
        }
        _ => {
            let from = *at;
            while *at < b.len() && (b[*at] == b'-' || b[*at].is_ascii_digit()) {
                *at += 1;
            }
            Json::Num(std::str::from_utf8(&b[from..*at]).unwrap().parse().unwrap())
        }
    }
}
