//! Values in the hands of a command: taken out of a record, changed, and written back.
use crate::chunk::{ASKED, Chunk};
use crate::dict::{Dict, Keys, Pairs};
use crate::list::{List, ListRef};
use crate::map::{Hash, HashRef, Map, MapRef, Set, SetRef};
use crate::pack;
use crate::record::{Kind, PACKED, Rec};
use crate::seq::{Items, Seq};
use crate::stream::Stream;
use crate::zset::{Sorted, ZSet, ZSetRef};
use std::sync::Arc;

/// Strings above this size live outside the log and are changed in place.
pub const INLINE: usize = 16 << 10;

/// A string: bytes of a record, or a piece of its own.
pub enum Text {
    Small(Vec<u8>),
    Big(Chunk),
}
impl Default for Text {
    fn default() -> Self {
        Text::Small(vec![])
    }
}
impl Text {
    pub fn new(b: &[u8]) -> Text {
        if b.len() > INLINE { Text::Big(Chunk::new(b, 0)) } else { Text::Small(b.to_vec()) }
    }
    pub fn len(&self) -> usize {
        match self {
            Text::Small(b) => b.len(),
            Text::Big(c) => c.full_len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn with<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        match self {
            Text::Small(b) => f(b),
            Text::Big(c) => f(c.open(&mut vec![])),
        }
    }
    fn fit(&mut self, n: usize) {
        if let Text::Small(b) = self
            && n > INLINE
        {
            let mut c = Chunk::with_room(n);
            c.push(b);
            *self = Text::Big(c);
        }
    }
    pub fn push(&mut self, b: &[u8]) {
        self.fit(self.len() + b.len());
        match self {
            Text::Small(t) => t.extend_from_slice(b),
            Text::Big(c) => c.push(b),
        }
    }
    /// Writes `b` at `at`. Bytes in between become zero.
    pub fn write(&mut self, at: usize, b: &[u8]) {
        let n = self.len().max(at + b.len());
        self.fit(n);
        let t = match self {
            Text::Small(t) => {
                t.resize(n, 0);
                t.as_mut_slice()
            }
            Text::Big(c) => {
                c.grow_to(n);
                c.bytes_mut()
            }
        };
        t[at..at + b.len()].copy_from_slice(b);
    }
}

pub enum Value {
    Str(Text),
    List(List),
    Set(Set),
    ZSet(ZSet),
    Hash(Hash),
    Stream(Arc<Stream>),
}
#[derive(Clone, Copy)]
pub enum View<'a> {
    Str(&'a [u8]),
    List(ListRef<'a>),
    Set(SetRef<'a>),
    ZSet(ZSetRef<'a>),
    Hash(HashRef<'a>),
    Stream(&'a Stream),
}
impl View<'_> {
    pub fn kind(&self) -> Kind {
        match self {
            View::Str(_) => Kind::Str,
            View::List(_) => Kind::List,
            View::Set(_) => Kind::Set,
            View::ZSet(_) => Kind::ZSet,
            View::Hash(_) => Kind::Hash,
            View::Stream(_) => Kind::Stream,
        }
    }
    /// The earliest expiry of a hash field.
    pub fn min_exp(&self) -> u64 {
        if let View::Hash(h) = self { h.min_exp() } else { u64::MAX }
    }
    /// Both show the same large value, without a copy in between.
    pub fn is(&self, o: &View) -> bool {
        use std::ptr::eq;
        match (self, o) {
            (View::Str(a), View::Str(b)) => eq(*a, *b),
            (View::List(ListRef::Large(a)), View::List(ListRef::Large(b))) => eq(*a, *b),
            (View::Set(MapRef::Large(a)), View::Set(MapRef::Large(b))) => eq(*a, *b),
            (View::ZSet(ZSetRef::Large(a)), View::ZSet(ZSetRef::Large(b))) => eq(*a, *b),
            (View::Hash(MapRef::Large(a)), View::Hash(MapRef::Large(b))) => eq(*a, *b),
            _ => false,
        }
    }
}
impl Rec {
    /// The value of a record that is not large, unpacked into `tmp` when needed.
    pub fn small<'a>(&'a self, tmp: &'a mut Vec<u8>) -> View<'a> {
        if self.has(PACKED) {
            tmp.clear();
            pack::unpack(self.val(), tmp);
            View::small(self.kind(), tmp)
        } else {
            View::small(self.kind(), self.val())
        }
    }
}
impl<'a> View<'a> {
    /// A small value.
    pub fn small(kind: Kind, b: &'a [u8]) -> View<'a> {
        match kind {
            Kind::Str => View::Str(b),
            Kind::List => View::List(ListRef::Small(b)),
            Kind::Set => View::Set(MapRef::Small(b)),
            Kind::ZSet => View::ZSet(ZSetRef::Small(b)),
            Kind::Hash => View::Hash(MapRef::Small(b)),
            Kind::Stream => unreachable!("streams are always large"),
        }
    }
    /// # Safety
    /// `p` came from `Value::pointer` of the same kind, and stays alive and unchanged for `'a`.
    pub unsafe fn large(kind: Kind, p: u64, tmp: &'a mut Vec<u8>) -> View<'a> {
        unsafe {
            match kind {
                Kind::Str => {
                    let c = std::mem::ManuallyDrop::new(Chunk::from_raw(p));
                    // The piece outlives the handle, see above.
                    View::Str(std::mem::transmute::<&[u8], &'a [u8]>(c.open(tmp)))
                }
                Kind::List => View::List(ListRef::Large(&*(p as *const Seq<Items>))),
                Kind::Set => View::Set(MapRef::Large(&*(p as *const Dict<Keys>))),
                Kind::ZSet => View::ZSet(ZSetRef::Large(&*(p as *const Sorted))),
                Kind::Hash => View::Hash(MapRef::Large(&*(p as *const Dict<Pairs>))),
                Kind::Stream => View::Stream(&*(p as *const Stream)),
            }
        }
    }
}

/// What a record holds for a value.
pub enum Form<'a> {
    Small(&'a [u8]),
    Large(u64),
}
impl Value {
    pub fn kind(&self) -> Kind {
        self.view().kind()
    }
    pub fn view(&self) -> View<'_> {
        match self {
            Value::Str(Text::Small(b)) => View::Str(b),
            Value::Str(Text::Big(c)) => View::Str(c.raw()),
            Value::List(x) => View::List(x.view()),
            Value::Set(x) => View::Set(x.view()),
            Value::ZSet(x) => View::ZSet(x.view()),
            Value::Hash(x) => View::Hash(x.view()),
            Value::Stream(x) => View::Stream(x),
        }
    }
    pub fn small(kind: Kind, b: Vec<u8>) -> Value {
        match kind {
            Kind::Str => Value::Str(Text::Small(b)),
            Kind::List => Value::List(List::Small(b)),
            Kind::Set => Value::Set(Map::Small(b)),
            Kind::ZSet => Value::ZSet(ZSet::Small(b)),
            Kind::Hash => Value::Hash(Map::Small(b)),
            Kind::Stream => unreachable!("streams are always large"),
        }
    }
    /// # Safety
    /// `p` came from `into_form`, and the hold it stands for is taken over.
    pub unsafe fn large(kind: Kind, p: u64) -> Value {
        unsafe {
            match kind {
                Kind::Str => Value::Str(Text::Big(Chunk::from_raw(p))),
                Kind::List => Value::List(List::Large(Arc::from_raw(p as *const _))),
                Kind::Set => Value::Set(Map::Large(Arc::from_raw(p as *const _))),
                Kind::ZSet => Value::ZSet(ZSet::Large(Arc::from_raw(p as *const _))),
                Kind::Hash => Value::Hash(Map::Large(Arc::from_raw(p as *const _))),
                Kind::Stream => Value::Stream(Arc::from_raw(p as *const _)),
            }
        }
    }
    /// Calls `f` with what goes into the record. A large value then belongs to the record.
    pub fn into_form<R>(self, f: impl FnOnce(Form) -> R) -> R {
        let p = match self {
            Value::Str(Text::Small(b)) | Value::List(List::Small(b)) | Value::ZSet(ZSet::Small(b)) => {
                return f(Form::Small(&b));
            }
            Value::Set(Map::Small(b)) => return f(Form::Small(&b)),
            Value::Hash(Map::Small(b)) => return f(Form::Small(&b)),
            Value::Str(Text::Big(c)) => c.into_raw(),
            Value::List(List::Large(x)) => Arc::into_raw(x) as u64,
            Value::Set(Map::Large(x)) => Arc::into_raw(x) as u64,
            Value::ZSet(ZSet::Large(x)) => Arc::into_raw(x) as u64,
            Value::Hash(Map::Large(x)) => Arc::into_raw(x) as u64,
            Value::Stream(x) => Arc::into_raw(x) as u64,
        };
        f(Form::Large(p))
    }
    /// Hands the value to `f`, unpacked.
    pub fn with<R>(&self, f: impl FnOnce(View) -> R) -> R {
        match self {
            Value::Str(Text::Big(c)) => f(View::Str(c.open(&mut vec![]))),
            _ => f(self.view()),
        }
    }
    /// Notes whether the background pass was asked to look at a large value. True when that changed.
    pub fn ask(&mut self, on: bool) -> bool {
        fn set(on: bool, was: bool, f: impl FnOnce(bool)) -> bool {
            if was != on {
                f(on);
            }
            was != on
        }
        match self {
            Value::Str(Text::Big(c)) => set(on, c.has(ASKED), |v| c.mark(ASKED, v)),
            Value::List(List::Large(x)) => set(on, x.asked, |v| Arc::make_mut(x).asked = v),
            Value::Set(Map::Large(x)) => set(on, x.asked, |v| Arc::make_mut(x).asked = v),
            Value::ZSet(ZSet::Large(x)) => set(on, x.asked, |v| Arc::make_mut(x).asked = v),
            Value::Hash(Map::Large(x)) => set(on, x.asked, |v| Arc::make_mut(x).asked = v),
            Value::Stream(x) => set(on, x.asked, |v| Arc::make_mut(x).asked = v),
            _ => false,
        }
    }
    /// Another hold on a large value.
    pub fn hold(&self) -> Option<Value> {
        Some(match self {
            Value::Str(Text::Big(c)) => Value::Str(Text::Big(c.clone())),
            Value::List(List::Large(x)) => Value::List(List::Large(x.clone())),
            Value::Set(Map::Large(x)) => Value::Set(Map::Large(x.clone())),
            Value::ZSet(ZSet::Large(x)) => Value::ZSet(ZSet::Large(x.clone())),
            Value::Hash(Map::Large(x)) => Value::Hash(Map::Large(x.clone())),
            Value::Stream(x) => Value::Stream(x.clone()),
            _ => return None,
        })
    }
    /// Somebody else has a hold on it as well.
    pub fn is_shared(&self) -> bool {
        match self {
            Value::Str(Text::Big(c)) => c.is_shared(),
            Value::List(List::Large(x)) => Arc::strong_count(x) > 1,
            Value::Set(Map::Large(x)) => Arc::strong_count(x) > 1,
            Value::ZSet(ZSet::Large(x)) => Arc::strong_count(x) > 1,
            Value::Hash(Map::Large(x)) => Arc::strong_count(x) > 1,
            Value::Stream(x) => Arc::strong_count(x) > 1,
            _ => false,
        }
    }
    /// Collections do not exist without entries. A stream may be empty.
    pub fn is_gone(&self) -> bool {
        match self {
            Value::Str(_) | Value::Stream(_) => false,
            Value::List(x) => x.is_empty(),
            Value::Set(x) => x.is_empty(),
            Value::ZSet(x) => x.is_empty(),
            Value::Hash(x) => x.is_empty(),
        }
    }
    /// The earliest expiry of a hash field.
    pub fn min_exp(&self) -> u64 {
        self.view().min_exp()
    }
    pub fn footprint(&self) -> usize {
        match self {
            Value::Str(Text::Small(b)) => b.len(),
            Value::Str(Text::Big(c)) => c.footprint(),
            Value::List(x) => x.view().footprint(),
            Value::Set(x) => x.view().footprint(),
            Value::ZSet(x) => x.view().footprint(),
            Value::Hash(x) => x.view().footprint(),
            Value::Stream(x) => x.footprint(),
        }
    }
    /// Says how much work it is to free it, about the number of elements.
    pub fn pieces(&self) -> usize {
        match self {
            Value::List(List::Large(x)) => x.len(),
            Value::Set(Map::Large(x)) => x.len(),
            Value::ZSet(ZSet::Large(x)) => x.seq.len(),
            Value::Hash(Map::Large(x)) => x.len(),
            Value::Stream(x) => (x.len() as usize).max(x.groups.len() * 100),
            Value::Str(Text::Big(c)) => c.len() >> 11,
            _ => 0,
        }
    }
    /// Freeing it takes long enough to leave it to a background thread.
    pub fn is_slow(&self) -> bool {
        self.pieces() > 500
    }
}

/// Types a command asks for by name.
pub trait Typed: Default + Sized {
    const KIND: Kind;
    fn from(v: Value) -> Self;
    fn into(self) -> Value;
}
macro_rules! typed {
    ($t:ty, $k:ident) => {
        impl Typed for $t {
            const KIND: Kind = Kind::$k;
            fn from(v: Value) -> Self {
                if let Value::$k(x) = v { x } else { unreachable!("the kind was checked") }
            }
            fn into(self) -> Value {
                Value::$k(self)
            }
        }
    };
}
typed!(Text, Str);
typed!(List, List);
typed!(Set, Set);
typed!(ZSet, ZSet);
typed!(Hash, Hash);
typed!(Arc<Stream>, Stream);
