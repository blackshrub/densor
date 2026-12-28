#!/usr/bin/env python3
"""draw.py RESULTS: draws the pictures of the README from the raw data of a run, for light and dark pages and for
phones. RESULTS is a folder that bench/all.sh has filled. Text becomes outlines, so that it looks the same everywhere.
Needs fonttools, brotli and uharfbuzz."""
import io
import json
import math
import pathlib
import random
import statistics
import subprocess
import sys

import uharfbuzz as hb
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.ttLib import TTFont

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent.parent
# The tests of Valkey 7.2.17 that pass and fail, see docs/SCOREBOARD.md.
PASS, FAIL = 3310, 68
# Records in the first picture, and the most that Redis allows for one process in its own cluster product:
# https://redis.io/blog/redis-architecture-13-years-later/
RECORDS, PROCESS = 500e6, 25e9
GIB = 2**30
BACK = "#ff6a13"
THEMES = {
    "light": dict(ground="#f3f6f8", edge="#d5dce2", ink="#0e151c", soft="#4a5763", dim="#a9b4be", faint="#dde3e8", on="#0e151c"),
    "dark": dict(ground="#10171e", edge="#26313c", ink="#f4f7f9", soft="#a3b0bc", dim="#4d5b69", faint="#1e2832", on="#0e151c"),
}


class Face:
    def __init__(self, name):
        f, b = TTFont(ROOT / "site/public/fonts" / name), io.BytesIO()
        f.flavor = None
        f.save(b)
        self.face, self.fonts = hb.Face(b.getvalue()), {}

    def font(self, weight, width):
        if (weight, width) not in self.fonts:
            f = hb.Font(self.face)
            f.set_variations({"wght": weight, "wdth": width})
            self.fonts[weight, width] = f
        return self.fonts[weight, width]

    def shape(self, text, weight, width):
        b = hb.Buffer()
        b.add_str(text)
        b.guess_segment_properties()
        f = self.font(weight, width)
        hb.shape(f, b)
        x, out = 0, []
        for i, p in zip(b.glyph_infos, b.glyph_positions):
            out.append((i.codepoint, x + p.x_offset))
            x += p.x_advance
        return out, x

    def outline(self, glyph, weight, width):
        pen = SVGPathPen(None, ntos=lambda v: str(round(v)))
        self.font(weight, width).draw_glyph_with_pen(glyph, pen)
        return pen.getCommands()


TEXT, CODE = Face("archivo.woff2"), Face("chivo-mono.woff2")


class Picture:
    def __init__(self, width, height, theme, label, style=""):
        self.w, self.h, self.c, self.label, self.style = width, height, THEMES[theme], label, style
        self.glyphs, self.parts = {}, []

    def add(self, x):
        self.parts.append(x)

    def rect(self, x, y, w, h, fill, r=0, more=""):
        self.add(f'<rect x="{x:.1f}" y="{y:.1f}" width="{max(w, 0):.1f}" height="{h:.1f}"{f" rx={chr(34)}{r}{chr(34)}" if r else ""} fill="{fill}"{more}/>')

    def panel(self):
        self.rect(0.5, 0.5, self.w - 1, self.h - 1, self.c["ground"], 14, f' stroke="{self.c["edge"]}"')

    def width(self, s, size, weight=440, width=100, face=TEXT):
        return face.shape(s, weight, width)[1] * size / face.face.upem

    def text(self, x, y, s, size, fill=None, weight=440, width=100, at="start", face=TEXT, more=""):
        run, total = face.shape(s, weight, width)
        k = size / face.face.upem
        x -= {"start": 0, "middle": total * k / 2, "end": total * k}[at]
        uses = []
        for g, dx in run:
            key = (id(face), weight, width, g)
            if key not in self.glyphs:
                self.glyphs[key] = (f"g{len(self.glyphs):x}", face.outline(g, weight, width))
            name, d = self.glyphs[key]
            if d:
                uses.append(f'<use href="#{name}"{f" x={chr(34)}{dx}{chr(34)}" if dx else ""}/>')
        self.add(f'<g transform="matrix({k:.5f} 0 0 {-k:.5f} {x:.1f} {y:.1f})" fill="{fill or self.c["ink"]}"{more}>{"".join(uses)}</g>')
        return total * k

    def lines(self, x, y, text, size, most, step, even=False, **how):
        """Text over several lines, none wider than `most`, or all about as long. Returns the place of the last one."""

        def broken(most):
            lines = [""]
            for word in text.split():
                longer = f"{lines[-1]} {word}".strip()
                if lines[-1] and self.width(longer, size, how.get("weight", 440)) > most:
                    lines.append(word)
                else:
                    lines[-1] = longer
            return lines

        lines = broken(most)
        while even and most > 0 and len(broken(most - 4)) == len(lines):
            most -= 4
            lines = broken(most)
        for n, line in enumerate(lines):
            self.text(x, y + n * step, line, size, **how)
        return y + (len(lines) - 1) * step

    def logo(self, x, y, height, fill):
        k = height / 100
        d = "".join(f'<path d="{p}" transform="translate({dx} 0)"/>' for dx, p in LOGO)
        self.add(f'<g transform="matrix({k} 0 0 {k} {x} {y})" fill="{fill}" fill-rule="evenodd">{d}</g>')

    def save(self, name):
        defs = "".join(f'<path id="{n}" d="{d}"/>' for n, d in self.glyphs.values() if d)
        style = f"<style>{self.style}</style>" if self.style else ""
        out = (
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {self.w} {self.h}" width="{self.w}" height="{self.h}" role="img" '
            f'aria-label="{self.label}"><title>{self.label}</title>{style}<defs>{defs}</defs>\n' + "\n".join(self.parts) + "\n</svg>\n"
        )
        (HERE / name).write_text(out)
        print(f"{name:28} {len(out) / 1024:6.0f} KB")


def short(n):
    """1.64, 9.8, 18.9 million."""
    return f"{n / 1e6:.2f}" if n < 2e6 else f"{n / 1e6:.1f}"


# ---------------------------------------------------------------- the first picture

MOTION = """
@keyframes in{from{opacity:0;transform:translateY(8px)}}
@keyframes open{from{transform:scaleX(0)}}
@keyframes show{from{opacity:0}}
.p{animation:in .5s cubic-bezier(.2,.8,.2,1) both}
.o{transform-box:fill-box;transform-origin:0 0;animation:open .9s 1.1s cubic-bezier(.6,0,.1,1) both}
.b{animation:show .4s 1.7s both}
@media (prefers-reduced-motion:reduce){.p,.o,.b{animation:none}}
"""


def pieces(d, phone):
    names, each = d["names"], d["value"]("JSON event of")
    order = ["redis", "valkey", "dragonfly", "densor"]
    size = {s: each[s] * RECORDS / GIB for s in order}
    count = {s: 1 if s == "densor" else 8 if s == "dragonfly" else math.ceil(each[s] * RECORDS / PROCESS) for s in order}
    what = {s: f"{count[s]} shards" if s == "dragonfly" else "one process" if s == "densor" else f"{count[s]} processes" for s in order}
    back = round(size["redis"]) - round(size["densor"])
    label = "Put your cluster back into one server. Memory for 500 million JSON events: " + ", ".join(f"{names[s]} {size[s]:.0f} GiB in {what[s]}" for s in order) + "."
    p = Picture(600, 1040, "dark", label, MOTION) if phone else Picture(1200, 704, "dark", label, MOTION)
    c = p.c
    p.panel()
    # The scale behind the rows: a line for every 50 GiB.
    left, wide, first, step, tall = (40, 520, 440, 118, 58) if phone else (270, 874, 330, 74, 54)
    k = wide / size["redis"]
    for g in range(0, 273, 50):
        p.rect(left + g * k, first - 8, 1, step * 3 + tall + 24, c["faint"])
    side = 40 if phone else 56
    p.logo(side, 48, 30 if phone else 32, c["ink"])
    if phone:
        for i, t in enumerate(["Put your", "cluster back into", "one server."]):
            p.text(side, 172 + i * 70, t, 66, weight=760)
    else:
        p.text(1144, 72, "Speaks the Redis protocol. Apache-2.0.", 20, c["soft"], at="end")
        for i, t in enumerate(["Put your cluster", "back into one server."]):
            p.text(side - 3, 178 + i * 84, t, 84, weight=760)
    n = 0
    for i, s in enumerate(order):
        y, w = first + i * step, size[s] * k
        ours = s == "densor"
        if phone:
            p.text(side, y - 12, names[s], 26, weight=660)
            p.text(560, y - 12, f"{what[s]}, {size[s]:.0f} GiB", 22, c["ink"] if ours else c["soft"], at="end")
        else:
            p.text(side, y + 23, names[s], 25, weight=660)
            p.text(side, y + 46, f"{what[s]}, {size[s]:.0f} GiB", 17.5, c["ink"] if ours else c["soft"])
        gap = 4 if phone else 6
        one = (w - gap * (count[s] - 1)) / count[s]
        for j in range(count[s]):
            x = left + j * (one + gap)
            p.add(f'<g class="p" style="animation-delay:{n * 22}ms">')
            p.rect(x, y, one, tall, c["ink"] if ours else "#33414e", 3)
            for t in range(8 if ours else 1):
                p.rect(x + 9 + t * 13, y + tall - 17, 8, 8, "#0e151c" if ours else c["soft"])
            p.add("</g>")
            n += 1
        if ours:
            x = left + w + gap
            p.add('<g class="o">')
            p.rect(x, y, left + wide - x, tall, BACK, 3)
            p.add('</g><g class="b">')
            p.text(left + wide - 18, y + tall / 2 + (12 if phone else 13), f"{back} GiB less", 34 if phone else 38, c["on"], weight=720, at="end")
            p.add("</g>")
    note = (
        "Memory for 500 million JSON events of about 480 bytes, measured with 1 million of them and multiplied. "
        "Redis and Valkey cut at 25 GB, the most that Redis allows for one process in its own product. Small squares: "
        "threads that may run commands on that piece."
    )
    y = first + 3 * step + tall + 46
    p.lines(side, y, note, 19 if phone else 17, p.w - 2 * side, 27 if phone else 25, fill=c["soft"])
    p.save(f"pieces{'-phone' if phone else ''}.svg")


# ---------------------------------------------------------------- everybody wants the same key

FLOW = """
@keyframes run{to{stroke-dashoffset:-88}}
.f{fill:none;stroke-width:5;stroke-linecap:round;stroke-dasharray:0 22;animation:run linear infinite}
@media (prefers-reduced-motion:reduce){.f{animation:none}}
"""


def one_key(d, phone, theme):
    names, rate = d["names"], d["value"]("16 at once, all read one key")
    cut = ["dragonfly", "valkey", "redis"]
    ours, best = rate["densor"], max(rate[s] for s in cut)
    label = f"Every client reads the same key. Densor: {short(ours)} million requests a second. " + ", ".join(f"{names[s]}: {short(rate[s])}" for s in cut) + "."
    p = Picture(600, 1034, theme, label, FLOW) if phone else Picture(1200, 510, theme, label, FLOW)
    c = p.c
    p.panel()
    wide = 520 if phone else 500
    for i in range(2):
        x0, y0 = (40, 30 + i * 505) if phone else (56 + i * 588, 30)
        mine = i == 1
        p.text(x0, y0 + 40, "In Densor every thread" if mine else "Elsewhere a key", 31, weight=700)
        p.text(x0, y0 + 76, "works on every key" if mine else "belongs to one thread", 31, weight=700)
        clients, n, gap = 16, 8, 0 if mine else 8
        top, box, tall = y0 + 122, y0 + 262, 84
        one = (wide - gap * (n - 1)) / n
        target = [x0 + one / 2 + j * (one + gap) for j in range(n)]
        # The dots move at the measured speed: 22 units are one step, and Densor makes a step in 0.3 seconds.
        seconds = 1.2 if mine else 1.2 * ours / best
        for j in range(clients):
            x = x0 + wide * (j + 0.5) / clients
            to = target[j // 2] if mine else target[2] + (j - 7.5) * 1.6
            colour = c["ink"] if mine else c["soft"]
            p.add(f'<path class="f" style="animation-duration:{seconds:.2f}s;animation-delay:{-j * seconds / 5.3:.2f}s" stroke="{colour}" d="M{x:.1f} {top + 14}C{x:.1f} {top + 74} {to:.1f} {top + 66} {to:.1f} {box - 6}"/>')
            p.add(f'<circle cx="{x:.1f}" cy="{top}" r="7" fill="{c["ground"]}" stroke="{c["soft"]}" stroke-width="2.5"/>')
        if mine:
            p.rect(x0, box, wide, tall, c["ink"], 4)
        for j, x in enumerate(target):
            busy = mine or j == 2
            if not mine:
                p.rect(x - one / 2, box, one, tall, c["dim"] if busy else c["faint"], 4)
            p.rect(x - 8, box + 16, 16, 16, BACK if mine else c["ink"] if busy else c["dim"])
        key = c["ground"] if mine else c["ink"]
        kx, ky = (x0 + wide / 2, box + 60) if mine else (target[2], box + 60)
        if mine:
            p.text(kx, ky + 6, "stock:17", 20, key, weight=500, at="middle", face=CODE)
        else:
            p.text(kx, ky + 5, "stock:17", 10.8, key, weight=600, at="middle", face=CODE)
        y = box + tall + 66
        if mine:
            w = p.text(x0, y, short(ours), 62, weight=760)
            p.text(x0 + w + 12, y, "million reads a second", 23, c["soft"])
            p.text(x0, y + 38, "Eight threads, one key.", 21, c["soft"])
        else:
            w = p.text(x0, y, short(best), 62, weight=760)
            p.text(x0 + w + 12, y, f"million with {names[cut[-1]]}", 23, c["soft"])
            p.text(x0, y + 38, " and ".join(f"{short(rate[s])} with {names[s]}" for s in reversed(cut[:-1])) + ".", 21, c["soft"])
    p.save(f"one-key{'-phone' if phone else ''}-{theme}.svg")


# ---------------------------------------------------------------- the names, each with the same two strips
#
# Above what the others do, below what Densor does. A strip is a list of shapes with a role instead of a colour, so the
# page draws the same ones: main() writes them to site/src/data/features.json.
W, H = 300, 44


def box(x, y, w, h, role):
    return dict(k="r", x=round(x, 1), y=round(y, 1), w=round(w, 1), h=round(h, 1), c=role)


def path(d, role):
    return dict(k="p", d=d, c=role)


def shards():
    one = (W - 7 * 6) / 8
    at = [i * (one + 6) for i in range(8)]
    marks = lambda role: [box(x + 7, 29, 8, 8, role) for x in at]
    return [box(x, 0, one, H, "them") for x in at] + marks("on-them"), [box(0, 0, W, H, "ours")] + marks("on-ours")


def record(part):
    """Dark is what only this record has. Below, nothing else is left."""
    r = random.Random(11)
    alone = [r.uniform(0.6, 1.6) for _ in range(12)]
    alone = [w * part * W / sum(alone) for w in alone]
    same = [r.uniform(0.5, 1.7) for _ in range(12)]
    same = [w * (1 - part) * W / sum(same) for w in same]
    above, below, x, to = [], [], 0, 0
    for s, a in zip(same, alone):
        above += [box(x, 0, s - 1, H, "them"), box(x + s, 0, a - 1, H, "deep")]
        below.append(box(to, 0, a - 0.8, H, "ours") | dict(m=round(x + s - to, 1)))
        x, to = x + s + a, to + a
    return above, below + [box(to + 1, 0, W - to - 1, H, "back")]


def hot():
    one, gap = (W - 7 * 6) / 8, 6
    at = [i * (one + gap) for i in range(8)]
    clients = [W * (i + 0.5) / 16 for i in range(16)]
    aim = at[2] + one / 2
    lines = lambda role, to: [path(f"M{x:.1f} 0C{x:.1f} 12 {to(i, x):.1f} 8 {to(i, x):.1f} 21", role) for i, x in enumerate(clients)]
    above = lines("line-them", lambda i, x: aim + (i - 7.5) * 1.1)
    above += [box(x, 23, one, 21, "deep" if i == 2 else "faint") for i, x in enumerate(at)] + [box(aim - 4, 30, 8, 8, "on-deep")]
    return above, lines("line-ours", lambda i, x: x) + [box(0, 23, W, 21, "ours"), box(W / 2 - 4, 30, 8, 8, "on-ours")]


def stall():
    beat = lambda role, xs: [box(x, 4, 2.4, 34, role) for x in xs] + [box(0, 38, W, 2, role)]
    every = [i * 7.6 for i in range(40)]
    return beat("them", [x for x in every if x < 62 or x > 252]), beat("ours", every)


def minutes(folder, server):
    """Five bad minutes, a block for each. Where answered numbers were gone afterwards, that part of it is missing. And the
    share that was gone in all of them."""
    out, given, lost, wide, gap = [], 0, 0, 4.6, 6
    for seed in range(1, 6):
        bins = {}
        for line in (folder / f"{server}-{seed}.tsv").read_text().splitlines()[1:]:
            what, start, _, answered, gone = line.split("\t")
            if what == "answers":
                b = bins.setdefault(min(int(start) // 5000, 11), [0, 0])
                b[0], b[1] = b[0] + int(answered), b[1] + int(gone)
        out.append([bins[i] for i in range(12)])
        given, lost = given + sum(b[0] for b in out[-1]), lost + sum(b[1] for b in out[-1])
    solid, shapes = "ours" if server == "densor" else "them", []
    for day, bars in enumerate(out):
        left = day * (12 * wide + gap)
        shapes.append(box(left, 0, 12 * wide, H, "faint"))
        edge = [(left + i * wide, gone / answered * H if answered else 0) for i, (answered, gone) in enumerate(bars)]
        d = f"M{left:.1f} {H}" + "".join(f"V{y:.1f}H{x + wide:.1f}" for x, y in edge) + f"V{H}Z"
        shapes.append(path(d, solid))
    return shapes, lost / given


def failures(folder, setups):
    """How often a server was killed, stopped or cut off in the five minutes. The same for each of these setups."""
    rows = [l.split("\t") for l in (folder.parent / "days.tsv").read_text().splitlines()]
    at = rows[0].index("faults")
    counts = {s: sum(int(r[at]) for r in rows[1:] if r[0] == s) for s in setups}
    assert len(set(counts.values())) == 1, counts
    return counts[setups[0]]


# Server, how it was set up, and the name of its files in bench/results/2026-12-28.
DAYS = [
    ("densor", "a group of three", "densor"),
    ("redis", "default settings, with Sentinels", "redis"),
    ("redis", "min-replicas-to-write 1", "redis-min"),
    ("redis", "the same, and WAIT 1 after each write", "redis-wait"),
    ("valkey", "default settings, with Sentinels", "valkey"),
    ("valkey", "min-replicas-to-write 1", "valkey-min"),
    ("valkey", "the same, and WAIT 1 after each write", "valkey-wait"),
]


def silence(folder, setup):
    """The longest time without an answer in such a minute, the middle of five."""
    rows = [l.split() for l in (folder.parent / "days.tsv").read_text().splitlines()]
    return statistics.median(int(dict(zip(rows[0], r))["longest_gap_ms"]) for r in rows[1:] if r[0] == setup)


def moves():
    def way(back):
        dots = [box(104 + i * 13, 18.5, 7, 7, "deep") for i in range(1 if back else 0, 7 if back else 6)]
        head = "M103 11V33L89 22Z" if back else "M197 11V33L211 22Z"
        return [box(0, 0, 82, H, "them"), box(218, 0, 82, H, "ours"), box(8, 29, 8, 8, "on-them")] + [box(226 + i * 12, 29, 8, 8, "on-ours") for i in range(6)] + dots + [path(head, "deep")]

    return way(False), way(True)


def letters():
    """Six letters: taken out of their envelopes, and sealed."""
    wide, gap = 44, 7.2
    above, below = [], []
    for i in range(6):
        x = round(i * (wide + gap), 1)
        mid, end = round(x + wide / 2, 1), round(x + wide, 1)
        above += [path(f"M{x} 19L{mid} 5L{end} 19Z", "faint"), box(x + 7, 0, 30, 32, "deep")]
        above += [box(x + 12, y, w, 2.4, "on-deep") for y, w in ((5, 20), (10, 20), (15, 12))]
        above.append(path(f"M{x} 19L{mid} 33L{end} 19V{H}H{x}Z", "them"))
        below += [box(x, 13, wide, H - 13, "ours"), path(f"M{x} 14L{mid} 30L{end} 14", "lock"), box(mid - 4.5, 24.5, 9, 9, "on-ours")]
    return above, below


def locks(built, more, total):
    one = (W - (total - 1) * 6) / total
    at = [i * (one + 6) for i in range(total)]
    mid = lambda x: x + one / 2
    shut = [path(f"M{mid(x) - 5:.1f} 21V17a5 5 0 0 1 10 0V21", "lock") for x in at] + [box(mid(x) - 6.5, 21, 13, 10, "on-them") for x in at]
    tick = lambda x: path(f"M{mid(x) - 5:.1f} 22.5l3.6 3.8 6.4 -8", "tick")
    open_ = [box(x, 0, one, H, "ours") for x in at[:built]] + [tick(x) for x in at[:built]]
    open_ += [box(x + 0.75, 0.75, one - 1.5, H - 1.5, "plan") for x in at[built:]] + [box(x, H / 2, one, H / 2, "ours") for x in at[built : built + more]]
    return [box(x, 0, one, H, "them") for x in at] + shut, open_


def names(d, cluster, days):
    def rate(server, test):
        rows = [l.split("\t") for l in cluster.read_text().splitlines()]
        return statistics.median(float(r[3]) for r in rows if r[1] == server and r[2] == test)

    mio = lambda v: f"{v / 1e6:.1f}M"
    event, key = d["value"]("JSON event", "Bytes"), d["value"]("16 at once, all read one key")
    wait = d["value"]("a Lua script that counts to 100 million")
    (theirs, share), (ours, none) = minutes(days, "redis"), minutes(days, "densor")
    faults = failures(days, ("redis", "densor"))
    assert none == 0
    # id, name, strips, what the others are called and reach, what Densor reaches, what was measured
    return [
        ("shardless", "Shardless", shards(), ("Redis, 8 shards", mio(rate("redis", "p16"))), mio(rate("densor", "p16")), "requests a second on 8 cores"),
        ("learned-compression", "Learned Compression", record(event["densor"] / event["redis"]), ("Redis", f"{event['redis']:.0f} bytes"), f"{event['densor']:.0f} bytes", "for the same JSON event"),
        ("hot-key-proof", "Hot-Key Proof", hot(), ("Redis", mio(key["redis"])), mio(key["densor"]), "reads a second of one key"),
        ("stall-free", "Stall-Free", stall(), ("Redis", f"{wait['redis']:,.0f} ms"), f"{wait['densor']:.1f} ms", "longest wait beside a slow script"),
        ("zero-loss-failover", "Zero-Loss Failover", (theirs, ours), ("Redis + Sentinel", f"{share * 100:.0f}%"), "0", f"acknowledged writes lost in {faults} failures"),
        ("reversible-migration", "Reversible Migration", moves(), ("There", "1 command"), "1 command", "420,321 writes meanwhile, 0 lost"),
        ("quantum-safe-tls", "Quantum-Safe TLS", letters(), ("Classic keys", "opened"), "closed", "when quantum computers arrive"),
        ("no-paywall", "No Paywall", locks(6, 0, 6), ("Elsewhere", "paid"), "$0", "6 things others charge for"),
    ]


def features(tiles, phone, theme):
    label = "What Densor does better. " + " ".join(f"{n}: {them[0]} {them[1]}, {'Back' if them[0] == 'There' else 'Densor'} {us}, {what}." for _, n, _, them, us, what in tiles)
    columns, wide = (2, 600) if phone else (4, 1200)
    side, gap = (24, 32) if phone else (34, 36)
    one = (wide - 2 * side - (columns - 1) * gap) / columns
    name, small, big, foot, step = (27, 21, 29, 20.5, 292) if phone else (26, 17, 27, 16.5, 250)
    p = Picture(wide, 24 + step * (len(tiles) // columns) + (6 if phone else 10), theme, label)
    c = p.c
    p.panel()
    paint = {"them": c["dim"], "deep": c["soft"], "faint": c["faint"], "ours": c["ink"], "on-them": c["ground"], "on-deep": c["ground"], "on-ours": c["ground"], "back": BACK}
    stroke = {"line-them": c["dim"], "line-ours": c["ink"], "hole": c["soft"], "plan": c["soft"], "lock": c["ground"], "tick": c["ground"]}
    k = one / W

    def strip(x, y, shapes):
        p.add(f'<g transform="translate({x:.1f} {y:.1f}) scale({k:.4f})">')
        for s in shapes:
            if s["k"] == "r":
                if s["c"] in stroke:
                    p.rect(s["x"], s["y"], s["w"], s["h"], "none", 0, f' stroke="{stroke[s["c"]]}" stroke-width="{1.5 if s["c"] == "plan" else 1}"{" stroke-dasharray=" + chr(34) + "3 3" + chr(34) if s["c"] == "plan" else ""}')
                else:
                    p.rect(s["x"], s["y"], s["w"], s["h"], paint[s["c"]])
            elif s["k"] == "p":
                if s["c"] in stroke:
                    p.add(f'<path d="{s["d"]}" fill="none" stroke="{stroke[s["c"]]}" stroke-width="{1.2 if s["c"].startswith("line") else 2.4}"/>')
                else:
                    p.add(f'<path d="{s["d"]}" fill="{paint[s["c"]]}"/>')
            else:
                p.text(s["x"], s["y"], s["t"], s["s"], paint[s["c"]], weight=600, face=CODE)
        p.add("</g>")

    for i, (_, title, (above, below), them, us, what) in enumerate(tiles):
        x, y = side + (i % columns) * (one + gap), 24 + (i // columns) * step
        p.text(x, y + 30, title, name, weight=720, width=88)
        y += 48
        strip(x, y, above)
        y += H * k + small + 4
        p.text(x, y, them[0], small, c["soft"])
        p.text(x + one, y, them[1], small, c["soft"], weight=600, at="end")
        y += 12
        strip(x, y, below)
        y += H * k + big
        p.text(x, y, "Back" if them[0] == "There" else "Densor", small, weight=640)
        p.text(x + one, y, us, big, weight=760, width=92, at="end")
        p.lines(x, y + foot + 8, what, foot, one, foot + 4, even=True, fill=c["soft"])
    p.save(f"features{'-phone' if phone else ''}-{theme}.svg")


# ---------------------------------------------------------------- memory for each kind of data

KINDS = [
    ("JSON event of", "JSON events"),
    ("JSON event in one long list", "JSON events in a list"),
    ("hash with 8 fields", "Hashes with 8 fields"),
    ("name in one large set", "Names in a set"),
    ("member of a sorted set", "Members of a sorted set"),
    ("random value of 64 bytes", "Random bytes"),
    ("JSON record of about 150", "Short JSON records"),
]


def memory(d, phone, theme):
    names = d["names"]
    share = lambda v, s: v[s] / v["redis"]
    # Those that save most come first.
    rows = sorted(((show, d["value"](what)) for what, show in KINDS), key=lambda x: share(x[1], "densor"))
    label = "Memory for each record, Redis is 100 percent. " + ", ".join(f"{t}: Densor {share(v, 'densor') * 100:.0f}" for t, v in rows) + "."
    step = 96 if phone else 58
    p = Picture(600, 176 + step * len(rows), theme, label) if phone else Picture(1200, 138 + step * len(rows), theme, label)
    c = p.c
    p.panel()
    left, wide, first = (40, 520, 150) if phone else (322, 560, 92)
    k = wide / 1.42
    top = first - (52 if phone else 26)
    bottom = first + step * len(rows) - (20 if phone else 6)
    p.text(left + k, top - 10, "Redis", 19 if phone else 18, weight=640, at="middle")
    p.text(left + k + 40, top - 10, "= 100%", 19 if phone else 18, c["soft"])
    if not phone:
        p.rect(left + k - 1, top, 2, bottom - top, c["ink"])
    tall = 30 if phone else 32
    for i, (t, v) in enumerate(rows):
        y = first + i * step
        if phone:
            p.rect(left + k - 1, y - 3, 2, tall + 6, c["ink"])
        d1 = share(v, "densor")
        if phone:
            p.text(left, y - 10, t, 22, weight=600)
            p.text(560, y - 10, f"{v['densor']:.0f} instead of {v['redis']:.0f} bytes", 19, c["soft"], at="end")
        else:
            p.text(56, y + 23, t, 21, weight=600)
            w = p.text(1144, y + 23, f"instead of {v['redis']:.0f} bytes", 19, c["soft"], at="end")
            p.text(1144 - w - 8, y + 23, f"{v['densor']:.0f}", 23, weight=720, at="end")
        p.rect(left, y, d1 * k, tall, c["ink"], 2)
        p.rect(left + d1 * k + 3, y, (1 - d1) * k - 4, tall, BACK, 2)
        text = f"{(1 - d1) * 100:.0f}% less"
        if (1 - d1) * k > p.width(text, 20, 700) + 24:
            p.text(left + k - 12, y + tall / 2 + 7, text, 20, c["on"], weight=700, at="end")
        else:
            p.text(left + d1 * k - 12, y + tall / 2 + 7, text, 20, c["ground"], weight=700, at="end")
        for s, up in (("valkey", True), ("dragonfly", False)):
            x = left + share(v, s) * k
            shape = f"M{x:.1f} {y + tall + 3}l6 9h-12z" if up else f"M{x:.1f} {y + tall + 3}l6 6l-6 6l-6 -6z"
            p.add(f'<path d="{shape}" fill="{c["soft"]}"/>')
    y = p.h - 20
    x = left
    for s, shape in (("valkey", "l6 9h-12z"), ("dragonfly", "l6 6l-6 6l-6 -6z")):
        p.add(f'<path d="M{x + 6} {y - 13}{shape}" fill="{c["soft"]}"/>')
        x += 20 + p.text(x + 20, y, names[s], 18, c["soft"]) + 24
    p.save(f"memory{'-phone' if phone else ''}-{theme}.svg")


# ---------------------------------------------------------------- requests per second

TESTS = [
    ("Requests per second, values of 100", "16 at once", "Reads and writes"),
    ("Requests per second, values of 100", "16 at once, only writes", "Only writes"),
    ("Requests per second, values of 100", "16 at once, some keys", "Some keys more often"),
    ("Requests per second, values of 100", "16 at once, all read", "All read one key"),
    ("Requests per second, values of 100", "16 at once, one key, half", "All change one key"),
    ("Requests per second, values are JSON", "16 at once", "JSON values"),
    ("Requests per second, values of 100", "one at a time", "One request at a time"),
    ("Requests per second, values are JSON", "one at a time", "JSON, one at a time"),
]


def speed(d, phone, theme):
    names = d["names"]
    rows = [(show, d["value"](what, group)) for group, what, show in TESTS]
    label = "Requests a second, the fastest server of each test is at the right edge. " + ", ".join(f"{t}: Densor {short(v['densor'])} million" for t, v in rows) + "."
    step = 88 if phone else 54
    p = Picture(600, 150 + step * len(rows), theme, label) if phone else Picture(1200, 132 + step * len(rows), theme, label)
    c = p.c
    p.panel()
    left, wide, first = (52, 496, 110) if phone else (330, 560, 82)
    for g in range(0, 5):
        x = left + wide * g / 4
        p.rect(x, first - 14, 1, step * len(rows) - (14 if phone else 10), c["edge"])
        p.text(x, first - 24, f"{g * 25}%" if g < 4 else "fastest", 17, c["soft"], at="middle")
    for i, (t, v) in enumerate(rows):
        y = first + i * step + (44 if phone else 16)
        most = max(v.values())
        others = sorted((n, s) for s, n in v.items() if s != "densor")
        next_, best = others[-1][1], others[-1][0]
        if phone:
            p.text(40, y - 20, t, 22, weight=600)
            p.text(560, y - 20, f"{short(v['densor'])} million", 21, weight=700, at="end")
        else:
            p.text(56, y + 7, t, 21, weight=600)
            w = p.text(1144, y + 7, "million", 18, c["soft"], at="end")
            p.text(1144 - w - 7, y + 7, short(v["densor"]), 23, weight=720, at="end")
        p.rect(left, y - 1, wide, 2, c["edge"])
        at = left + wide * v["densor"] / most
        if v["densor"] > best:
            x = left + wide * best / most
            p.rect(x, y - 3, at - x, 6, BACK)
        for n, s in others:
            p.add(f'<circle cx="{left + wide * n / most:.1f}" cy="{y}" r="6" fill="{c["dim"]}" stroke="{c["ground"]}" stroke-width="1.5"/>')
        x = left + wide * best / most
        p.rect(at - 5, y - 13, 10, 26, BACK if v["densor"] >= best * 0.95 else c["ink"], 2)
        if phone:
            t = names[next_] if v["densor"] > best * 1.05 else f"{names[next_]} {short(best)}"
            p.text(min(x + 40, left + wide), y + 28, t, 17, c["soft"], at="end")
        elif v["densor"] > best * 1.05:
            p.text(x, y - 13, names[next_], 16, c["soft"], at="middle")
        else:
            p.text(min(x, at) - 14, y - 13, f"{names[next_]} {short(best)}", 16, c["soft"], at="end")
    y = p.h - (18 if phone else 16)
    x = 40 if phone else left
    p.rect(x, y - 17, 8, 21, BACK, 2)
    x += 18 + p.text(x + 18, y, "Densor", 17, weight=640) + 26
    p.add(f'<circle cx="{x + 6}" cy="{y - 6}" r="6" fill="{c["dim"]}"/>')
    p.text(x + 20, y, "nine other servers" if phone else "the other nine: Redis, Valkey, Dragonfly, Garnet, Memcached and four others", 17, c["soft"])
    p.save(f"speed{'-phone' if phone else ''}-{theme}.svg")


# ---------------------------------------------------------------- the tests of Valkey

def tests(phone, theme):
    total = PASS + FAIL
    label = f"{PASS:,} of {total:,} tests from the suite of Valkey 7.2 pass on Densor."
    x0, y0, cell, most = (40, 196, 7, 560) if phone else (402, 46, 7, 1144)
    wide = (most - x0) // cell
    rows = math.ceil(total / wide)
    p = Picture(600 if phone else 1200, y0 + rows * cell + 54, theme, label)
    c = p.c
    p.panel()
    if phone:
        p.text(40, 96, f"{PASS:,}", 72, weight=760)
        p.text(40, 134, f"of {total:,} tests from the suite", 23, c["soft"])
        p.text(40, 164, "of Valkey 7.2 pass on Densor", 23, c["soft"])
    else:
        p.text(54, 124, f"{PASS:,}", 84, weight=760)
        p.text(56, 164, f"of {total:,} tests from the suite", 21, c["soft"])
        p.text(56, 192, "of Valkey 7.2 pass on Densor", 21, c["soft"])
    full, rest = divmod(PASS, wide)
    s = cell - 2
    p.add(f'<defs><pattern id="t" x="{x0}" y="{y0}" width="{cell}" height="{cell}" patternUnits="userSpaceOnUse"><rect width="{s}" height="{s}" fill="{c["ink"]}"/></pattern></defs>')
    p.rect(x0, y0, wide * cell, full * cell, "url(#t)")
    p.rect(x0, y0 + full * cell, rest * cell, cell, "url(#t)")
    d = "".join(f"M{x0 + n % wide * cell + 0.5} {y0 + n // wide * cell + 0.5}h{s - 1}v{s - 1}h-{s - 1}z" for n in range(PASS, total))
    p.add(f'<path d="{d}" fill="none" stroke="{c["soft"]}"/>')
    y = y0 + rows * cell + 30
    p.text(x0, y, f"The {FAIL} open squares fail. docs/COMPATIBILITY.md names them.", 17 if not phone else 15.5, c["soft"])
    p.save(f"tests{'-phone' if phone else ''}-{theme}.svg")


def read(folder):
    out = subprocess.run([sys.executable, "-I", ROOT / "bench/score.py", folder, "--json"], check=True, capture_output=True, text=True).stdout
    d = json.loads(out)

    def value(what, group=""):
        for g in d["groups"]:
            for l in g["lines"]:
                if g["title"].startswith(group) and (l["what"] == what or l["what"].startswith(what)):
                    if group and l["what"] != what and any(m["what"] == what for m in g["lines"]):
                        continue
                    return l["values"]
        raise SystemExit(f"no line {what!r}")

    return dict(names=d["names"], value=value)


LOGO = json.loads((HERE / "logo.json").read_text())
if __name__ == "__main__":
    data = read(sys.argv[1])
    results = ROOT / "bench/results"
    folder = results / "2026-12-28/days"
    tiles = names(data, results / "2026-12-27-2/cluster.tsv", folder)
    (ROOT / "site/src/data/features.json").write_text(
        json.dumps(
            dict(
                tiles=[dict(id=i, name=n, above=s[0], below=s[1], them=t, ours=o, what=w) for i, n, s, t, o, w in tiles],
                days=[
                    dict(server=s, setup=how, shapes=shapes, gone=round(share, 5), silence=silence(folder, file))
                    for s, how, file in DAYS
                    for shapes, share in [minutes(folder, file)]
                ],
            ),
            separators=(",", ":"),
        )
        + "\n"
    )
    for phone in (False, True):
        pieces(data, phone)
        for theme in THEMES:
            features(tiles, phone, theme)
            one_key(data, phone, theme)
            memory(data, phone, theme)
            speed(data, phone, theme)
            tests(phone, theme)
