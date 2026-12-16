#!/usr/bin/env python3
"""Compose a Zodiac HR Consultants LinkedIn job poster.

The image model makes the ARTWORK (no text). This script puts every word and the
mandatory Zodiac logo on top, so spelling, contact details and logo are always exact.

Usage:
  python scripts/compose_poster.py --spec spec.json --bg background.png --out poster.png

spec.json (only include facts the recruiter actually gave; never invent salary etc.):
{
  "layout": "giant" | "spec" | "vertical",
  "size": [1080, 1350],
  "palette": {"bg": "#0b0b0f", "ink": "#ffffff", "accent": "#ff2d3d"},
  "kicker": "WE ARE HIRING",
  "title": "JAVA DEVELOPER",
  "tagline": "Build systems that outlive the sprint.",
  "details": [["EXPERIENCE", "5+ YEARS"], ["LOCATION", "PUNE"], ["OPENINGS", "03"]],
  "apply": "Send your CV to hr@example.com",
  "header_right": "NO 01 / 2026",
  "logo_pos": "br" | "bl",
  "grain": 0.06
}
Writes <out> and <out>.report.json (logo box, font sizes, warnings). Exit code 2 if a
hard QA rule fails (text off-canvas, text over logo, logo missing/too small).
"""
import argparse
import json
import os
import sys

import numpy as np
from PIL import Image, ImageDraw, ImageFont

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
FONTS = os.path.join(ROOT, "assets", "fonts")
LOGO = os.path.join(ROOT, "assets", "zodiac-logo.png")
FONT_FILES = {
    "display": "Anton-Regular.ttf",
    "heavy": "ArchivoBlack-Regular.ttf",
    "mono": "SpaceMono-Regular.ttf",
    "monob": "SpaceMono-Bold.ttf",
    "serif": "DMSerifDisplay-Regular.ttf",
}


def font(key, size):
    return ImageFont.truetype(os.path.join(FONTS, FONT_FILES[key]), max(8, int(size)))


def hexrgb(h):
    h = h.lstrip("#")
    return tuple(int(h[i:i + 2], 16) for i in (0, 2, 4))


def tw(d, t, f):
    b = d.textbbox((0, 0), t, font=f)
    return b[2] - b[0]


def fit_size(d, text, key, max_w, max_h=None, lo=10, hi=900):
    """Largest font size whose rendered text fits max_w (and max_h)."""
    while lo < hi:
        mid = (lo + hi + 1) // 2
        b = d.textbbox((0, 0), text, font=font(key, mid))
        if (b[2] - b[0]) <= max_w and (max_h is None or (b[3] - b[1]) <= max_h):
            lo = mid
        else:
            hi = mid - 1
    return lo


def wrap(d, text, f, max_w):
    lines, cur = [], ""
    for w in text.split():
        t = (cur + " " + w).strip()
        if tw(d, t, f) <= max_w or not cur:
            cur = t
        else:
            lines.append(cur)
            cur = w
    if cur:
        lines.append(cur)
    return lines


def split_title(title, max_lines=3):
    words = title.upper().split()
    if len(words) <= max_lines:
        return words
    per = -(-len(words) // max_lines)
    return [" ".join(words[i:i + per]) for i in range(0, len(words), per)]


def cover(img, size):
    """Center-crop + resize to exactly `size` without stretching."""
    W, H = size
    r = max(W / img.width, H / img.height)
    img = img.resize((int(img.width * r) + 1, int(img.height * r) + 1), Image.LANCZOS)
    x, y = (img.width - W) // 2, (img.height - H) // 2
    return img.crop((x, y, x + W, y + H))


def add_grain(img, amount):
    if amount <= 0:
        return img
    a = np.asarray(img.convert("RGB")).astype(np.float32)
    n = np.random.default_rng(7).normal(0, 255 * amount, a.shape[:2])[..., None]
    return Image.fromarray(np.clip(a + n, 0, 255).astype(np.uint8))


def shade(img, rgb, y0, y1, strength=0.88, vertical=True, flip=False):
    """Darken (or tint) a band so text stays readable over busy art."""
    W, H = img.size
    n = H if vertical else W
    t = np.clip((np.arange(n) - y0) / max(1, (y1 - y0)), 0, 1) ** 1.4
    if flip:
        t = t[::-1]
    a = (t * strength * 255).astype(np.uint8)
    mask = Image.fromarray(np.tile(a[:, None] if vertical else a[None, :],
                                   (1, W) if vertical else (H, 1)))
    img.paste(Image.new("RGB", (W, H), rgb), (0, 0), mask)


class Canvas:
    """ImageDraw wrapper that records every text box for automatic QA."""

    def __init__(self, img):
        self.img, self.d, self.boxes = img, ImageDraw.Draw(img), []

    def text(self, xy, s, f, fill, anchor="la"):
        self.d.text(xy, s, font=f, fill=fill, anchor=anchor)
        self.boxes.append(self.d.textbbox(xy, s, font=f, anchor=anchor))

    def width(self, s, f):
        return tw(self.d, s, f)


def details_row(c, details, x0, x1, y, ink, accent, scale=1.0):
    """Label/value columns. Returns bottom y."""
    if not details:
        return y
    n = len(details)
    gap = 28
    colw = (x1 - x0 - gap * (n - 1)) // n
    fl, fv = font("mono", 21 * scale), font("monob", 30 * scale)
    bottom = y
    for i, (lab, val) in enumerate(details):
        x = x0 + i * (colw + gap)
        c.text((x, y), str(lab).upper(), fl, accent)
        yy = y + int(36 * scale)
        for ln in wrap(c.d, str(val).upper(), fv, colw):
            c.text((x, yy), ln, fv, ink)
            yy += int(38 * scale)
        bottom = max(bottom, yy)
    return bottom


def place_logo(img, pos, scale, warn):
    W, H = img.size
    M = int(W * 0.055)
    if pos not in ("br", "bl"):
        warn.append(f"logo_pos '{pos}' unsupported, using 'br'")
        pos = "br"
    L = int(W * scale)
    x = M if pos == "bl" else W - M - L
    y = H - M - L
    logo = Image.open(LOGO).convert("RGBA").resize((L, L), Image.LANCZOS)
    # soft drop shadow so the badge separates from any background
    sh = Image.new("RGBA", (L + 40, L + 40), (0, 0, 0, 0))
    ImageDraw.Draw(sh).ellipse((20, 26, L + 20, L + 26), fill=(0, 0, 0, 90))
    from PIL import ImageFilter
    sh = sh.filter(ImageFilter.GaussianBlur(9))
    img.paste(sh, (x - 20, y - 20), sh)
    img.paste(logo, (x, y), logo)
    return pos, (x, y, x + L, y + L)


def footer(c, spec, pal, logo_box, pos, W, M, ink, accent):
    """APPLY line opposite the logo, vertically centred on it."""
    apply_txt = spec.get("apply")
    if not apply_txt:
        return
    lx0, ly0, lx1, ly1 = logo_box
    maxw = W - 2 * M - (lx1 - lx0) - 36
    x = lx1 + 36 if pos == "bl" else M
    fl, fv = font("mono", 21), font("monob", 28)
    lines = wrap(c.d, apply_txt, fv, maxw)
    h = 34 + len(lines) * 36
    y = (ly0 + ly1) // 2 - h // 2
    c.text((x, y), "APPLY", fl, accent)
    for i, ln in enumerate(lines):
        c.text((x, y + 34 + i * 36), ln, fv, ink)


# ------------------------------------------------------------------ layouts
def layout_giant(img, spec, pal, logo_box, pos, rep):
    """Lucid Dreams / Undead: giant condensed title filling the width over dark art."""
    W, H = img.size
    M = int(W * 0.055)
    bg, ink, acc = hexrgb(pal["bg"]), hexrgb(pal["ink"]), hexrgb(pal["accent"])
    shade(img, bg, int(H * 0.30), int(H * 0.80), 0.9)
    shade(img, bg, 0, int(H * 0.12), 0.55, flip=True)
    c = Canvas(img)
    fm = font("monob", 22)
    if spec.get("kicker"):
        c.text((M, M), spec["kicker"].upper(), fm, ink)
    if spec.get("header_right"):
        c.text((W - M, M), spec["header_right"].upper(), fm, ink, "ra")
    lx0, ly0, lx1, ly1 = logo_box
    y = ly0 - 44                       # building upwards from the footer
    details = spec.get("details", [])
    if details:
        probe = Canvas(Image.new("RGB", (W, H)))
        h = details_row(probe, details, M, W - M, 0, ink, acc) 
        y -= h
        details_row(c, details, M, W - M, y, ink, acc)
        c.d.line((M, y - 18, W - M, y - 18), fill=acc, width=3)
        y -= 36
    if spec.get("tagline"):
        ft = font("mono", 27)
        lines = wrap(c.d, spec["tagline"], ft, W - 2 * M)
        y -= len(lines) * 36
        for i, ln in enumerate(lines):
            c.text((M, y + i * 36), ln, ft, ink)
        y -= 26
    lines = split_title(spec["title"])
    sizes = [fit_size(c.d, ln, "display", W - 2 * M) for ln in lines]
    cap = int(H * 0.44)
    tot = sum(int(s * 0.95) for s in sizes)
    if tot > cap:
        k = cap / tot
        sizes = [int(s * k) for s in sizes]
        rep["warnings"].append("title shrunk to keep art visible (long title)")
    rep["title_sizes"] = sizes
    for ln, s in reversed(list(zip(lines, sizes))):
        f = font("display", s)
        c.text((M, y), ln, f, ink, "ls")
        y -= int(s * 0.95)
    footer(c, spec, pal, logo_box, pos, W, M, ink, acc)
    return c


def layout_spec(img, spec, pal, logo_box, pos, rep):
    """Rage: white frame, art on top, heavy title, spec-sheet details underneath."""
    W, H = img.size
    paper, ink, acc = hexrgb(pal.get("paper", "#ffffff")), hexrgb(pal.get("ink_dark", "#0a0a0a")), hexrgb(pal["accent"])
    base = Image.new("RGB", (W, H), paper)
    fr = 38
    art_h = int(H * 0.42)
    base.paste(cover(img, (W - 2 * fr, art_h)), (fr, fr))
    img.paste(base, (0, 0))
    c = Canvas(img)
    M = fr + 6
    if spec.get("kicker"):
        s = spec["kicker"].upper()
        f = font("monob", 22)
        w = c.width(s, f)
        c.d.rectangle((fr + 18, fr + 18, fr + 18 + w + 28, fr + 18 + 40), fill=paper)
        c.text((fr + 32, fr + 24), s, f, ink)
    if spec.get("header_right"):
        s = spec["header_right"].upper()
        f = font("monob", 22)
        w = c.width(s, f)
        c.d.rectangle((W - fr - 18 - w - 28, fr + 18, W - fr - 18, fr + 58), fill=paper)
        c.text((W - fr - 32, fr + 24), s, f, ink, "ra")
    y = fr + art_h + 22
    lines = split_title(spec["title"], 2)
    sizes = [fit_size(c.d, ln, "heavy", W - 2 * fr) for ln in lines]
    cap = int(H * 0.22)
    if sum(int(s * 0.8) for s in sizes) > cap:
        k = cap / sum(int(s * 0.8) for s in sizes)
        sizes = [int(s * k) for s in sizes]
    rep["title_sizes"] = sizes
    for ln, s in zip(lines, sizes):
        f = font("heavy", s)
        c.text((fr, y), ln, f, ink)
        y += int(s * 0.80)
    y += 26
    if spec.get("tagline"):
        ft = font("heavy", 24)
        for ln in wrap(c.d, spec["tagline"].upper(), ft, W - 2 * fr):
            c.text((fr, y), ln, ft, ink)
            y += 32
        y += 20
    details_row(c, spec.get("details", []), fr, W - fr, y, ink, acc, 0.95)
    footer(c, spec, pal, logo_box, pos, W, M + 10, ink, acc)
    return c


def layout_vertical(img, spec, pal, logo_box, pos, rep):
    """Lucid Dreams editorial: giant title rotated, bleeding off the right edge."""
    W, H = img.size
    M = int(W * 0.055)
    bg, ink, acc = hexrgb(pal["bg"]), hexrgb(pal["ink"]), hexrgb(pal["accent"])
    shade(img, bg, int(W * 0.20), int(W * 0.85), 0.35, vertical=False, flip=True)
    c = Canvas(img)
    lines = split_title(spec["title"], 2)
    length = int(H * 1.03)
    sizes = [fit_size(c.d, ln, "display", length) for ln in lines]
    thick_cap = int(W * 0.52)
    if sum(sizes) > thick_cap:
        k = thick_cap / sum(sizes)
        sizes = [int(s * k) for s in sizes]
    rep["title_sizes"] = sizes
    x_right = W - int(W * 0.012)
    for ln, s in zip(lines, sizes):
        f = font("display", s)
        b = c.d.textbbox((0, 0), ln, font=f)
        tmp = Image.new("RGBA", (b[2] + 8, b[3] + 8), (0, 0, 0, 0))
        ImageDraw.Draw(tmp).text((0, 0), ln, font=f, fill=ink + (255,))
        tmp = tmp.crop((b[0], b[1], b[2], b[3])).rotate(-90, expand=True)   # reads top -> bottom
        img.paste(tmp, (x_right - tmp.width, -int(H * 0.015)), tmp)
        x_right -= tmp.width + int(W * 0.012)
    left_w = max(int(W * 0.30), x_right - M)
    left_w = min(left_w, int(W * 0.34))
    fm = font("monob", 22)
    if spec.get("kicker"):
        c.text((M, M), spec["kicker"].upper(), fm, ink)
    if spec.get("header_right"):
        c.text((M + left_w, M), spec["header_right"].upper(), fm, ink, "ra")
    y = int(H * 0.30)
    if spec.get("tagline"):
        ft = font("mono", 24)
        for ln in wrap(c.d, '"' + spec["tagline"].upper() + '"', ft, left_w):
            c.text((M, y), ln, ft, ink)
            y += 32
    # details stacked on the left, above the logo
    lx0, ly0, lx1, ly1 = logo_box
    details = spec.get("details", [])
    fl, fv = font("mono", 20), font("monob", 27)
    stack = []
    for lab, val in details:
        stack.append((str(lab).upper(), wrap(c.d, str(val).upper(), fv, left_w)))
    h = sum(26 + len(v) * 34 + 20 for _, v in stack)
    yy = ly0 - 50 - h
    for lab, vals in stack:
        c.text((M, yy), lab, fl, acc)
        yy += 26
        for v in vals:
            c.text((M, yy), v, fv, ink)
            yy += 34
        yy += 20
    # apply line to the right of the logo (bottom-left logo) inside the art column
    if spec.get("apply"):
        fa, fb = font("mono", 20), font("monob", 24)
        x = lx1 + 28 if pos == "bl" else M
        maxw = (x_right - 20 - x) if pos == "bl" else (lx0 - 28 - x)
        lines = wrap(c.d, spec["apply"], fb, max(maxw, 160))
        top = (ly0 + ly1) // 2 - (28 + len(lines) * 32) // 2
        c.text((x, top), "APPLY", fa, acc)
        for i, ln in enumerate(lines):
            c.text((x, top + 28 + i * 32), ln, fb, ink)
    return c


LAYOUTS = {"giant": layout_giant, "spec": layout_spec, "vertical": layout_vertical}
DEFAULT_POS = {"giant": "br", "spec": "br", "vertical": "bl"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--spec", required=True)
    ap.add_argument("--bg", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    spec = json.load(open(a.spec))
    layout = spec.get("layout", "giant")
    size = tuple(spec.get("size", [1080, 1350]))
    pal = {"bg": "#0b0b0f", "ink": "#ffffff", "accent": "#ff2d3d"}
    pal.update(spec.get("palette", {}))
    img = cover(Image.open(a.bg).convert("RGB"), size)
    rep = {"layout": layout, "warnings": [], "errors": []}

    pos, logo_box = place_logo_pre(size, spec, rep)
    c = LAYOUTS[layout](img, spec, pal, logo_box, pos, rep)
    img = add_grain(img, spec.get("grain", 0.05))
    # logo is pasted LAST so grain/shading never touch it
    pos, logo_box = place_logo(img, pos, spec.get("logo_scale", 0.15), rep["warnings"])
    rep["logo_box"] = logo_box

    W, H = size
    for (x0, y0, x1, y1) in c.boxes:
        if x0 < 0 or y0 < 0 or x1 > W or y1 > H:
            rep["errors"].append(f"text off-canvas: {(x0, y0, x1, y1)}")
        lx0, ly0, lx1, ly1 = logo_box
        if not (x1 < lx0 or x0 > lx1 or y1 < ly0 or y0 > ly1):
            rep["errors"].append(f"text overlaps logo: {(x0, y0, x1, y1)}")
    small = [b for b in c.boxes if (b[3] - b[1]) < 120]      # skip giant title lines
    for i in range(len(small)):
        for j in range(i + 1, len(small)):
            a_, b_ = small[i], small[j]
            if not (a_[2] <= b_[0] + 1 or b_[2] <= a_[0] + 1 or a_[3] <= b_[1] + 1 or b_[3] <= a_[1] + 1):
                rep["errors"].append(f"text overlaps text: {a_} vs {b_}")
    if (logo_box[2] - logo_box[0]) < W * 0.11:
        rep["errors"].append("logo too small (<11% of width)")
    img.save(a.out)
    json.dump(rep, open(a.out + ".report.json", "w"), indent=2)
    print(json.dumps(rep, indent=2))
    sys.exit(2 if rep["errors"] else 0)


def place_logo_pre(size, spec, rep):
    """Compute where the logo will go before layouts reserve space for it."""
    W, H = size
    pos = spec.get("logo_pos") or DEFAULT_POS[spec.get("layout", "giant")]
    if pos not in ("br", "bl"):
        rep["warnings"].append(f"logo_pos '{pos}' unsupported, using default")
        pos = DEFAULT_POS[spec.get("layout", "giant")]
    L = int(W * spec.get("logo_scale", 0.15))
    M = int(W * 0.055)
    x = M if pos == "bl" else W - M - L
    return pos, (x, H - M - L, x + L, H - M)


if __name__ == "__main__":
    main()
