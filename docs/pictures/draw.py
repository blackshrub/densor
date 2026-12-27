#!/usr/bin/env python3
"""draw.py RESULTS: draws the pictures of the README from the raw data of a run, for light and dark pages and for
phones. RESULTS is a folder that bench/all.sh has filled. Text becomes outlines, so that it looks the same everywhere.
Needs fonttools, brotli and uharfbuzz."""
import io
import json
import math
import pathlib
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

    def lines(self, x, y, text, size, most, step, **how):
        """Text over several lines, none wider than `most`. Returns the place of the last one."""
        line = ""
        for word in text.split():
            if line and self.width(f"{line} {word}", size, how.get("weight", 440)) > most:
                self.text(x, y, line, size, **how)
                y, line = y + step, word
            else:
                line = f"{line} {word}".strip()
        self.text(x, y, line, size, **how)
        return y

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
@keyframes close{from{transform:scaleX(var(--from))}}
@keyframes show{from{opacity:0}}
.p{animation:in .5s cubic-bezier(.2,.8,.2,1) both}
.d{transform-box:fill-box;transform-origin:0 0;animation:close 1.1s 1s cubic-bezier(.7,0,.2,1) both}
.b{animation:show .5s 1.7s both}
@media (prefers-reduced-motion:reduce){.p,.d,.b{animation:none}}
"""


def pieces(d, phone):
    names, each = d["names"], d["value"]("JSON event of")
    order = ["redis", "valkey", "dragonfly", "densor"]
    size = {s: each[s] * RECORDS / GIB for s in order}
    count = {s: 1 if s == "densor" else 8 if s == "dragonfly" else math.ceil(each[s] * RECORDS / PROCESS) for s in order}
    what = {s: f"{count[s]} pieces" if s == "dragonfly" else "one process" if s == "densor" else f"{count[s]} processes" for s in order}
    back = size["redis"] - size["densor"]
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
            if ours:
                p.add(f'<g class="d" style="--from:{size["redis"] / size[s]:.3f}">')
                p.rect(x, y, one, tall, c["ink"], 3)
                p.add("</g>")
            else:
                p.add(f'<g class="p" style="animation-delay:{n * 22}ms">')
                p.rect(x, y, one, tall, "#33414e", 3)
                p.rect(x + 9, y + tall - 17, 8, 8, c["soft"])
                p.add("</g>")
            n += 1
        if ours:
            p.add('<g class="b">')
            for j in range(8):
                p.rect(left + 11 + j * 13, y + tall - 19, 8, 8, "#0e151c")
            x = left + w + gap
            p.rect(x, y, left + wide - x, tall, BACK, 3)
            p.text(left + wide - 18, y + tall / 2 + (12 if phone else 13), f"{back:.0f} GiB back", 34 if phone else 38, c["on"], weight=720, at="end")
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
    for phone in (False, True):
        pieces(data, phone)
        for theme in THEMES:
            one_key(data, phone, theme)
            memory(data, phone, theme)
            speed(data, phone, theme)
            tests(phone, theme)
