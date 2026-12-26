//! Lua 5.1 for scripts inside a server, in safe Rust and without dependencies.
//!
//! A [`Vm`] holds one state. Compile a chunk with [`Vm::compile`], run it with [`Vm::call`]. Plain
//! [`Value`]s stay valid until the next call; what the host keeps longer must be pinned.
#![forbid(unsafe_code)]

mod base;
mod binlib;
mod compile;
mod json;
mod lex;
mod msgpack;
mod num;
pub mod redis;
mod strlib;
mod value;
mod vm;

pub use value::{CoRef, FuncRef, NatRef, StrRef, TabRef, Value};
pub use vm::{Args, Func, Host, Limits, LuaError, NativeFn, NoHost, Res, Vm};
