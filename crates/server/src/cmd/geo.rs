//! Places on the earth, kept as scores of a sorted set.
//!
//! A score holds 26 bits of latitude and 26 of longitude, mixed. Places close to each other share the first bits, so a
//! search looks at the cell of its centre and at the eight around it.
use super::zset::{Rules, add_all, store};
use super::{List, is};
use crate::exec::{Args, Ctx, NOT_FLOAT, NOT_INT, Res, SYNTAX};
use crate::resp::Out;
use crate::text;
use densor_store::bytes::Item;
use densor_store::epoch::worked;
use densor_store::record::Kind;
use densor_store::zset::{ZSet, ZSetRef};
use std::f64::consts::PI;

pub const LIST: List = &[
    ("geoadd", geoadd),
    ("geohash", |c, a| {
        c.zset(a[1], |o, z| {
            o.array(a.len() - 2);
            for m in &a[2..] {
                match z.and_then(|z| z.score(Item::new(m))) {
                    None => o.nil(),
                    Some(s) => {
                        let (lon, lat) = centre(s);
                        // The usual form of a geohash uses the whole range of latitudes.
                        let c = encode(lon, lat, 90.0, STEP);
                        let mut t = [b'0'; 11];
                        for (i, t) in t[..10].iter_mut().enumerate() {
                            *t = b"0123456789bcdefghjkmnpqrstuvwxyz"[(c.bits >> (47 - i * 5) & 31) as usize];
                        }
                        o.bulk(&t)
                    }
                }
            }
        })
    }),
    ("geopos", |c, a| {
        c.zset(a[1], |o, z| {
            o.array(a.len() - 2);
            for m in &a[2..] {
                match z.and_then(|z| z.score(Item::new(m))) {
                    None => o.nil_array(),
                    Some(s) => position(o, centre(s)),
                }
            }
        })
    }),
    ("geodist", |c, a| {
        let u = a.get(4).map_or(Ok(1.0), |b| unit(b))?;
        if a.len() > 5 {
            return Err(SYNTAX);
        }
        c.zset(a[1], |o, z| {
            let at = |m: &[u8]| z.and_then(|z| z.score(Item::new(m))).map(centre);
            match (at(a[2]), at(a[3])) {
                (Some(x), Some(y)) => metres(o, distance(x, y) / u),
                _ => o.nil(),
            }
        })
    }),
    ("georadius", |c, a| search(c, a, Way::Radius, true)),
    ("georadius_ro", |c, a| search(c, a, Way::Radius, false)),
    ("georadiusbymember", |c, a| search(c, a, Way::Member, true)),
    ("georadiusbymember_ro", |c, a| search(c, a, Way::Member, false)),
    ("geosearch", |c, a| search(c, a, Way::Search, false)),
    ("geosearchstore", |c, a| search(c, a, Way::Search, true)),
];

const STEP: u32 = 26;
/// The projection ends here.
const LAT: f64 = 85.05112878;
const LON: f64 = 180.0;
/// Radius of the earth in metres.
const EARTH: f64 = 6372797.560856;
type Point = (f64, f64);

/// A square of the map: the first `step` bits of longitude and latitude.
#[derive(Clone, Copy, PartialEq, Debug)]
struct Cell {
    bits: u64,
    step: u32,
}
struct Area {
    lon: (f64, f64),
    lat: (f64, f64),
}
/// Puts a zero in front of every bit.
fn spread(v: u32) -> u64 {
    let mut x = v as u64;
    for (s, m) in [
        (16, 0x0000_ffff_0000_ffff),
        (8, 0x00ff_00ff_00ff_00ff),
        (4, 0x0f0f_0f0f_0f0f_0f0f),
        (2, 0x3333_3333_3333_3333),
        (1, 0x5555_5555_5555_5555),
    ] {
        x = (x | x << s) & m;
    }
    x
}
fn gather(v: u64) -> u32 {
    let mut x = v & 0x5555_5555_5555_5555;
    for (s, m) in [
        (1, 0x3333_3333_3333_3333),
        (2, 0x0f0f_0f0f_0f0f_0f0f),
        (4, 0x00ff_00ff_00ff_00ff),
        (8, 0x0000_ffff_0000_ffff),
        (16, 0xffff_ffff),
    ] {
        x = (x | x >> s) & m;
    }
    x as u32
}
fn encode(lon: f64, lat: f64, top: f64, step: u32) -> Cell {
    let n = (1u64 << step) as f64;
    let (y, x) = ((lat + top) / (top + top) * n, (lon + LON) / (LON + LON) * n);
    Cell { bits: spread(y as u32) | spread(x as u32) << 1, step }
}
impl Cell {
    fn area(self) -> Area {
        let n = (1u64 << self.step) as f64;
        let side = |i: u32, top: f64| {
            let at = |i: f64| -top + i / n * (top + top);
            (at(i as f64), at(i as f64 + 1.0))
        };
        Area { lon: side(gather(self.bits >> 1), LON), lat: side(gather(self.bits), LAT) }
    }
    /// The cell next to it. At the edge of the map it goes on at the other side.
    fn beside(self, x: i32, y: i32) -> Cell {
        let all = |mask: u64| mask >> (64 - self.step * 2);
        let (even, odd) = (0x5555_5555_5555_5555u64, 0xaaaa_aaaa_aaaa_aaaau64);
        let go = |v: u64, d: i32, mine: u64, other: u64| match d {
            0 => v,
            d if d > 0 => (v + all(other) + 1) & all(mine),
            _ => (v | all(other)).wrapping_sub(all(other) + 1) & all(mine),
        };
        let lon = go(self.bits & odd, x, odd, even);
        let lat = go(self.bits & even, y, even, odd);
        Cell { bits: lon | lat, ..self }
    }
    /// Scores of all places in it: from, and up to but not including.
    fn scores(self) -> (f64, f64) {
        let s = 52 - self.step * 2;
        ((self.bits << s) as f64, ((self.bits + 1) << s) as f64)
    }
}
/// The place that a score stands for.
fn centre(score: f64) -> Point {
    let a = Cell { bits: score as u64, step: STEP }.area();
    (((a.lon.0 + a.lon.1) / 2.0).clamp(-LON, LON), ((a.lat.0 + a.lat.1) / 2.0).clamp(-LAT, LAT))
}
/// Whether these may be the scores of positions. Small ones lie at the South Pole, and few have nothing else.
pub fn look_like(scores: impl IntoIterator<Item = f64>) -> bool {
    let mut most = 0.0;
    let all = scores.into_iter().all(|s| {
        most = s.max(most);
        s.fract() == 0.0 && (0.0..2f64.powi(52)).contains(&s)
    });
    all && most >= 2f64.powi(44)
}
/// The latitudes of Garnet's map.
const POLES: f64 = 90.0;
/// The score of the same position there. None: the map here ends before it.
pub fn from_garnet(score: f64) -> Option<f64> {
    let (bits, n) = (score as u64, (1u64 << STEP) as f64);
    let at = |i: u32, top: f64| -top + (i as f64 + 0.5) / n * (top + top);
    let (lon, lat) = (at(gather(bits >> 1), LON), at(gather(bits), POLES));
    (lat.abs() <= LAT).then(|| encode(lon, lat, LAT, STEP).bits as f64)
}
/// The other way. Its cells are the larger ones, so a position that came from there gets its old score.
pub fn to_garnet(score: f64) -> f64 {
    let (lon, lat) = centre(score);
    encode(lon, lat, POLES, STEP).bits as f64
}
fn rad(d: f64) -> f64 {
    d * (PI / 180.0)
}
fn deg(r: f64) -> f64 {
    r / (PI / 180.0)
}
fn lat_distance(a: f64, b: f64) -> f64 {
    EARTH * rad(b - a).abs()
}
/// Metres between two places.
fn distance(a: Point, b: Point) -> f64 {
    let v = ((rad(b.0) - rad(a.0)) / 2.0).sin();
    if v.abs() <= 1e-15 {
        return lat_distance(a.1, b.1);
    }
    let (la, lb) = (rad(a.1), rad(b.1));
    let u = ((lb - la) / 2.0).sin();
    2.0 * EARTH * (u * u + la.cos() * lb.cos() * v * v).sqrt().asin()
}

enum Shape {
    None,
    Circle(f64),
    /// Width and height.
    Rect(f64, f64),
    Polygon(Vec<Point>),
}
struct Find {
    at: Point,
    shape: Shape,
    /// Metres in the unit of the request.
    unit: f64,
}
impl Find {
    /// The distance of a place that belongs to the result.
    fn hit(&self, p: Point) -> Option<f64> {
        match &self.shape {
            Shape::None => None,
            Shape::Circle(r) => Some(distance(self.at, p)).filter(|d| *d <= r * self.unit),
            Shape::Rect(w, h) => {
                let inside = lat_distance(p.1, self.at.1) <= h * self.unit / 2.0
                    && distance(p, (self.at.0, p.1)) <= w * self.unit / 2.0;
                inside.then(|| distance(self.at, p))
            }
            Shape::Polygon(v) => {
                let mut inside = false;
                let mut b = v[v.len() - 1];
                for &a in v {
                    if (a.1 > p.1) != (b.1 > p.1) && p.0 < (b.0 - a.0) * (p.1 - a.1) / (b.1 - a.1) + a.0 {
                        inside = !inside;
                    }
                    b = a;
                }
                inside.then(|| distance(self.at, p))
            }
        }
    }
    /// The smallest map that holds the shape: west, south, east, north. A polygon also gets its centre.
    fn bounds(&mut self) -> (Point, Point) {
        let (w, h) = match &self.shape {
            Shape::None => (0.0, 0.0),
            Shape::Circle(r) => (self.unit * r, self.unit * r),
            Shape::Rect(w, h) => (self.unit * w / 2.0, self.unit * h / 2.0),
            Shape::Polygon(v) => {
                let (mut lo, mut hi, mut s) = ((LON, LAT), (-LON, -LAT), (0.0, 0.0, 0.0));
                for p in v {
                    lo = (lo.0.min(p.0), lo.1.min(p.1));
                    hi = (hi.0.max(p.0), hi.1.max(p.1));
                    let (x, y) = (rad(p.0), rad(p.1));
                    s = (s.0 + y.cos() * x.cos(), s.1 + y.cos() * x.sin(), s.2 + y.sin());
                }
                self.at = (deg(s.1.atan2(s.0)), deg(s.2.atan2((s.0 * s.0 + s.1 * s.1).sqrt())));
                if self.at.1.abs() > LAT {
                    self.at = ((lo.0 + hi.0) / 2.0, (lo.1 + hi.1) / 2.0);
                }
                return (lo, hi);
            }
        };
        let up = deg(h / EARTH);
        // The side closer to the pole is the wider one in degrees.
        let far = if self.at.1 < 0.0 { self.at.1 - up } else { self.at.1 + up };
        let side = deg(w / EARTH / rad(far).cos());
        ((self.at.0 - side, self.at.1 - up), (self.at.0 + side, self.at.1 + up))
    }
    /// The cells that hold the whole shape.
    fn cells(&mut self) -> Vec<Cell> {
        let (lo, hi) = self.bounds();
        let (lon, lat) = self.at;
        let far = match &self.shape {
            Shape::None => 0.0,
            Shape::Circle(r) => *r,
            Shape::Rect(w, h) => ((w / 2.0) * (w / 2.0) + (h / 2.0) * (h / 2.0)).sqrt(),
            Shape::Polygon(_) => {
                [(lo.0, hi.1), hi, lo, (hi.0, lo.1)].into_iter().fold(0.0, |m, p| distance(self.at, p).max(m))
            }
        } * self.unit;
        let mut step = if far == 0.0 {
            STEP as i32
        } else {
            let (mut r, mut n) = (far, 1);
            while r < 20037726.37 {
                r *= 2.0;
                n += 1;
            }
            let pole = (lat.abs() > 66.0) as i32 + (lat.abs() > 80.0) as i32;
            (n - 2 - pole).clamp(1, STEP as i32)
        } as u32;
        let mut mid = encode(lon, lat, LAT, step);
        let short = mid.beside(0, 1).area().lat.1 < hi.1
            || mid.beside(0, -1).area().lat.0 > lo.1
            || mid.beside(1, 0).area().lon.1 < hi.0
            || mid.beside(-1, 0).area().lon.0 > lo.0;
        if step > 1 && short {
            step -= 1;
            mid = encode(lon, lat, LAT, step);
        }
        let a = mid.area();
        // Sides that the shape does not reach.
        let skip = |x: i32, y: i32| {
            step >= 2
                && ((y < 0 && a.lat.0 < lo.1)
                    || (y > 0 && a.lat.1 > hi.1)
                    || (x < 0 && a.lon.0 < lo.0)
                    || (x > 0 && a.lon.1 > hi.0))
        };
        let around = [(0, 0), (0, 1), (0, -1), (1, 0), (-1, 0), (1, 1), (-1, 1), (1, -1), (-1, -1)];
        let mut v: Vec<Cell> = vec![];
        for (x, y) in around {
            let c = mid.beside(x, y);
            // With very large cells the neighbour on both sides is the same one.
            if !skip(x, y) && !v.contains(&c) {
                v.push(c);
            }
        }
        v
    }
}

struct Hit {
    far: f64,
    score: f64,
    at: Point,
    name: Vec<u8>,
}
/// Finds all places, or the first `most` ones.
fn collect(z: ZSetRef, f: &mut Find, most: usize) -> Vec<Hit> {
    let mut v = vec![];
    for c in f.cells() {
        let (lo, hi) = c.scores();
        let (from, to) = (z.below(lo, false), z.below(hi, false));
        z.range(from, to - from, |m, score| {
            let at = centre(score);
            if let Some(far) = f.hit(at) {
                v.push(Hit { far, score, at, name: m.to_vec() });
            }
            v.len() < most
        });
        if v.len() >= most {
            break;
        }
    }
    v
}

fn geoadd(c: &mut Ctx, a: Args) -> Res {
    let (mut r, mut i) = (Rules::default(), 2);
    while i < a.len() && (is(a[i], "nx") || is(a[i], "xx") || is(a[i], "ch")) && r.read(a[i]) {
        i += 1;
    }
    if (a.len() - i) % 3 != 0 || (r.xx && r.nx) {
        return Err(SYNTAX);
    }
    let mut list = vec![];
    for p in a[i..].chunks(3) {
        let (lon, lat) = point(p)?;
        list.push((encode(lon, lat, LAT, STEP).bits as f64, p[2]));
    }
    add_all(c, a[1], &list, r)
}
fn point(a: &[&[u8]]) -> Res<Point> {
    let p = (text::float(a[0]).ok_or(NOT_FLOAT)?, text::float(a[1]).ok_or(NOT_FLOAT)?);
    if p.0.abs() > LON || p.1.abs() > LAT {
        return Err(format!("ERR invalid longitude,latitude pair {:.6},{:.6}", p.0, p.1).into());
    }
    Ok(p)
}
fn unit(b: &[u8]) -> Res<f64> {
    Ok(match () {
        _ if is(b, "m") => 1.0,
        _ if is(b, "km") => 1000.0,
        _ if is(b, "ft") => 0.3048,
        _ if is(b, "mi") => 1609.34,
        _ => return Err("ERR unsupported unit provided. please use M, KM, FT, MI".into()),
    })
}
fn radius(a: &[&[u8]]) -> Res<(Shape, f64)> {
    let r = text::float(a[0]).ok_or("ERR need numeric radius")?;
    if r < 0.0 {
        return Err("ERR radius cannot be negative".into());
    }
    Ok((Shape::Circle(r), unit(a[1])?))
}
fn position(o: &mut Out, p: Point) {
    o.array(2);
    [p.0, p.1].iter().for_each(|v| o.precise(&text::human(*v)));
}
/// A distance with four digits behind the point.
fn metres(o: &mut Out, d: f64) {
    let n = (d * 10000.0).round_ties_even();
    if n < 1e18 {
        o.text(&format!("{}.{:04}", n as u64 / 10000, n as u64 % 10000));
    } else {
        o.text(&format!("{d:.4}"));
    }
}
#[derive(PartialEq, Clone, Copy)]
enum Way {
    Radius,
    Member,
    Search,
}
fn search(c: &mut Ctx, a: Args, kind: Way, may_store: bool) -> Res {
    let is_search = kind == Way::Search;
    let (key, base) = match kind {
        Way::Radius => (a[1], 6),
        Way::Member => (a[1], 5),
        Way::Search if may_store => (a[2], 3),
        Way::Search => (a[1], 2),
    };
    let mut into = (is_search && may_store).then(|| a[1]);
    let there = c.check_kind(key, Kind::ZSet)?;
    let mut f = Find { at: (0.0, 0.0), shape: Shape::None, unit: 1.0 };
    let mut member = |m: &[u8]| -> Res<Point> {
        if !there {
            return Ok((0.0, 0.0));
        }
        let s = c.zset(key, |_, z| z.and_then(|z| z.score(Item::new(m))))?;
        s.map(centre).ok_or_else(|| "ERR could not decode requested zset member".into())
    };
    match kind {
        Way::Radius => {
            f.at = point(&a[2..])?;
            (f.shape, f.unit) = radius(&a[4..])?;
        }
        Way::Member if there => {
            f.at = member(a[2])?;
            (f.shape, f.unit) = radius(&a[3..])?;
        }
        _ => {}
    }
    let (mut dist, mut hash, mut coord, mut any, mut by_dist) = (false, false, false, false, false);
    let (mut sort, mut count, mut from) = (None, 0usize, false);
    let mut i = base;
    while i < a.len() {
        let (w, left) = (a[i], a.len() - i - 1);
        let polygon = matches!(f.shape, Shape::Polygon(_));
        let no_shape = matches!(f.shape, Shape::None);
        match () {
            _ if is(w, "withdist") => dist = true,
            _ if is(w, "withhash") => hash = true,
            _ if is(w, "withcoord") => coord = true,
            _ if is(w, "any") => any = true,
            _ if is(w, "asc") => sort = Some(false),
            _ if is(w, "desc") => sort = Some(true),
            _ if is(w, "count") && left >= 1 => {
                let n = text::int(a[i + 1]).ok_or(NOT_INT)?;
                if n <= 0 {
                    return Err("ERR COUNT must be > 0".into());
                }
                count = n as usize;
                i += 1;
            }
            _ if (is(w, "store") || is(w, "storedist")) && left >= 1 && may_store && !is_search => {
                into = Some(a[i + 1]);
                by_dist = is(w, "storedist");
                i += 1;
            }
            _ if is(w, "storedist") && is_search && may_store => by_dist = true,
            _ if is(w, "frommember") && left >= 1 && is_search && !from && !polygon => {
                f.at = member(a[i + 1])?;
                from = true;
                i += 1;
            }
            _ if is(w, "fromlonlat") && left >= 2 && is_search && !from && !polygon => {
                f.at = point(&a[i + 1..])?;
                from = true;
                i += 2;
            }
            _ if is(w, "byradius") && left >= 2 && is_search && (no_shape || matches!(f.shape, Shape::Circle(_))) => {
                (f.shape, f.unit) = radius(&a[i + 1..])?;
                i += 2;
            }
            _ if is(w, "bybox") && left >= 3 && is_search && (no_shape || matches!(f.shape, Shape::Rect(..))) => {
                let w = text::float(a[i + 1]).ok_or("ERR need numeric width")?;
                let h = text::float(a[i + 2]).ok_or("ERR need numeric height")?;
                if w < 0.0 || h < 0.0 {
                    return Err("ERR height or width cannot be negative".into());
                }
                (f.shape, f.unit) = (Shape::Rect(w, h), unit(a[i + 3])?);
                i += 3;
            }
            _ if is(w, "bypolygon") && left >= 2 && is_search && no_shape && !from => {
                let n = text::int(a[i + 1]).ok_or("ERR invalid number of vertices")?;
                if n < 3 || n as usize > (left - 1) / 2 {
                    return Err("ERR GEOSEARCH BYPOLYGON must have at least 3 vertices".into());
                }
                let n = n as usize;
                let v: Res<Vec<Point>> = a[i + 2..i + 2 + n * 2].chunks(2).map(point).collect();
                f.shape = Shape::Polygon(v?);
                i += 1 + n * 2;
            }
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    let name = text::lossy(a[0]);
    if into.is_some() && (dist || hash || coord) {
        let what = if is_search { "GEOSEARCHSTORE" } else { "STORE option in GEORADIUS" };
        return Err(format!("ERR {what} is not compatible with WITHDIST, WITHHASH and WITHCOORD options").into());
    }
    if is_search && !from && !matches!(f.shape, Shape::Polygon(_)) {
        return Err(format!("ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for {name}").into());
    }
    if is_search && matches!(f.shape, Shape::None) {
        return Err(format!("ERR exactly one of BYRADIUS, BYBOX and BYPOLYGON can be specified for {name}").into());
    }
    if any && count == 0 {
        return Err("ERR the ANY argument requires COUNT argument".into());
    }
    if !there {
        match into {
            Some(to) => store(c, to, ZSet::default()),
            None => c.out.array(0),
        }
        return Ok(());
    }
    if count > 0 && !any {
        sort = sort.or(Some(false));
    }
    let mut v = c.zset(key, |_, z| z.map_or(vec![], |z| collect(z, &mut f, if any { count } else { usize::MAX })))?;
    let n = if count == 0 { v.len() } else { v.len().min(count) };
    if let Some(down) = sort {
        let by = |x: &Hit, y: &Hit| {
            worked(1);
            if down { y.far.total_cmp(&x.far) } else { x.far.total_cmp(&y.far) }
        };
        if n < v.len() / 4 && n > 0 {
            v.select_nth_unstable_by(n - 1, by);
            v.truncate(n);
        }
        v.sort_by(by);
    }
    v.truncate(n);
    if let Some(to) = into {
        let mut z = ZSet::default();
        for h in &v {
            super::zset::add(&mut z, &h.name, if by_dist { h.far / f.unit } else { h.score });
        }
        store(c, to, z);
        return Ok(());
    }
    let o = &mut c.out;
    o.array(n);
    let more = dist as usize + hash as usize + coord as usize;
    for h in &v {
        if more > 0 {
            o.array(more + 1);
        }
        o.bulk(&h.name);
        if dist {
            metres(o, h.far / f.unit);
        }
        if hash {
            o.int(h.score as i64);
        }
        if coord {
            position(o, h.at);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use densor_store::bytes::Rng;

    /// Scores that Garnet 2.2.15 and Redis have after the same GEOADD.
    #[test]
    fn positions_of_garnet() {
        let (there, here) = (3_476_004_292_229_755.0, 3_479_099_956_230_698.0);
        assert_eq!((from_garnet(there), to_garnet(here)), (Some(here), there));
        assert!(look_like([there, 5.0]) && !look_like([there, 0.5]) && !look_like([1_790_000_000_000.0]));
        assert_eq!(from_garnet(encode(0.0, 89.0, 90.0, STEP).bits as f64), None);
    }
    #[test]
    fn a_search_finds_what_a_look_at_every_place_finds() {
        let mut r = Rng::new(8);
        let unit = |r: &mut Rng| (r.below(1 << 40) as f64) / (1u64 << 40) as f64;
        for round in 0..400 {
            let near = [0.01, 1.0, 20.0, 180.0][round % 4];
            let mid = ((unit(&mut r) * 2.0 - 1.0) * LON, (unit(&mut r) * 2.0 - 1.0) * 84.0);
            let mut z = ZSet::default();
            let mut all = vec![];
            for i in 0..150 {
                let lon = (mid.0 + (unit(&mut r) - 0.5) * near).clamp(-LON, LON);
                let lat = (mid.1 + (unit(&mut r) - 0.5) * near).clamp(-LAT, LAT);
                let s = encode(lon, lat, LAT, STEP).bits as f64;
                z.set(Item::new(format!("m{i}").as_bytes()), s);
                all.push((format!("m{i}").into_bytes(), s));
            }
            let far = near * 111_000.0 * unit(&mut r) / 2.0;
            let shape = match round / 4 % 3 {
                0 => Shape::Circle(far),
                1 => Shape::Rect(far * 2.0, far),
                _ => {
                    let p = |x: f64, y: f64| {
                        ((mid.0 + x * near / 3.0).clamp(-LON, LON), (mid.1 + y * near / 3.0).clamp(-LAT, LAT))
                    };
                    Shape::Polygon(vec![p(-1.0, -1.0), p(1.0, -0.5), p(0.2, 0.1), p(0.5, 1.0)])
                }
            };
            let mut f = Find { at: mid, shape, unit: 1.0 };
            let mut got: Vec<_> = collect(z.view(), &mut f, usize::MAX).into_iter().map(|h| h.name).collect();
            // A search does not go over the edge of the map, and neither does this one.
            let mut want: Vec<_> = all.iter().filter(|m| f.hit(centre(m.1)).is_some()).map(|m| m.0.clone()).collect();
            got.sort();
            want.sort();
            if mid.0.abs() + near < LON && mid.1.abs() + near < LAT {
                assert_eq!(got, want, "round {round}");
            }
        }
    }
    #[test]
    fn cells_and_places_match_the_known_ones() {
        let s = encode(13.361389, 38.115556, LAT, STEP).bits;
        assert_eq!(s, 3479099956230698);
        let (lon, lat) = centre(s as f64);
        assert_eq!(text::human(lon), b"13.36138933897018433");
        assert_eq!(text::human(lat), b"38.11555639549629859");
        let d = distance((lon, lat), centre(3479447370796909.0));
        assert_eq!((d * 10000.0).round(), 1662741516.0);
    }
}
