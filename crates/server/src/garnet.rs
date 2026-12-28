//! What Garnet keeps in a way of its own: HyperLogLogs, whose elements it places by another hash, and positions, whose
//! map reaches from pole to pole. Both change their form when they come from there or go back.
use crate::cmd::{geo, hll};
use crate::server::srv;
use crate::text;
use densor_rdb::Value;
use densor_store::value::View;

pub const ASKS: &str = "its scores look like positions of GEOADD, which Garnet keeps in another way. Set garnet-geo-keys to \
                    patterns for the names of such keys, or to a name that does not exist if there are none";

/// Whether the settings say that this sorted set holds positions. None: they say nothing about any.
pub fn is_named(key: &[u8]) -> Option<bool> {
    let l = srv().config.text("garnet-geo-keys");
    (!l.is_empty()).then(|| l.split_whitespace().any(|p| text::glob(p.as_bytes(), key, false)))
}
/// Whether a sorted set with these scores holds positions. Nobody can tell when they only look like it.
fn is_geo(named: Option<bool>, scores: impl IntoIterator<Item = f64>) -> Result<bool, String> {
    match named {
        Some(x) => Ok(x),
        None if geo::look_like(scores) => Err(ASKS.into()),
        None => Ok(false),
    }
}
/// A value from there as it is kept here. True: it is not the same any more.
pub fn come(key: &[u8], v: &mut Value) -> Result<bool, String> {
    come_as(is_named(key), v)
}
/// The same without settings.
pub fn come_as(named: Option<bool>, v: &mut Value) -> Result<bool, String> {
    match v {
        Value::Str(b) => Ok(hll::from_garnet(b).map(|new| *b = new).is_some()),
        Value::ZSet(l) if is_geo(named, l.iter().map(|x| x.1))? => {
            for (m, s) in l.iter_mut() {
                let far = || format!("'{}' is nearer to a pole than positions can be here", text::lossy(m));
                *s = geo::from_garnet(*s).ok_or_else(far)?;
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}
/// What another server needs to know about a value from here.
#[derive(Default)]
pub struct Leaves {
    /// It gets this text instead.
    pub text: Option<Vec<u8>>,
    /// Its scores are places on the map of Garnet.
    pub geo: bool,
}
/// The other way, to a Garnet or to any other server. Err: why it cannot have the value.
pub fn leave(key: &[u8], v: &View, garnet: bool) -> Result<Leaves, String> {
    match v {
        View::Str(b) => Ok(Leaves { text: hll::leave(b, garnet)?, geo: false }),
        View::ZSet(z) if garnet => {
            let mut l = vec![];
            z.range(0, z.len(), |_, s| {
                l.push(s);
                s.fract() == 0.0
            });
            Ok(Leaves { text: None, geo: is_geo(is_named(key), l)? })
        }
        _ => Ok(Leaves::default()),
    }
}
