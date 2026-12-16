#!/usr/bin/env python3
"""Make the text-free ARTWORK layer for a job poster.

Mode 1 (preferred): Gemini image model, using the free GEMINI_API_KEY.
  python scripts/generate_background.py --prompt "<full art prompt>" --out bg.png
  Env: GEMINI_API_KEY (required), GEMINI_IMAGE_MODEL (default below; check Google's
  current image-model name if the call returns "model not found").
  Needs: pip install google-genai pillow

Mode 2 (fallback, no network/API): procedural art.
  python scripts/generate_background.py --procedural smoke --bg-color "#12060a" \
      --accent "#ff2d3d" --out bg.png
  styles: smoke | halftone | flat

If Gemini fails (quota, safety block, bad model name) the script retries once, then
exits with code 3 so the agent can fall back to --procedural and still deliver a poster.
"""
import argparse
import io
import os
import sys

import numpy as np
from PIL import Image, ImageFilter

DEFAULT_MODEL = "gemini-2.5-flash-image"   # verify current name in Google AI Studio docs
SIZE = (1080, 1350)


def hexrgb(h):
    h = h.lstrip("#")
    return np.array([int(h[i:i + 2], 16) for i in (0, 2, 4)], dtype=np.float32)


def gemini(prompt, out, model):
    from google import genai
    from google.genai import types

    client = genai.Client(api_key=os.environ["GEMINI_API_KEY"])
    cfg = types.GenerateContentConfig(response_modalities=["IMAGE"])
    last = None
    for _ in range(2):
        try:
            r = client.models.generate_content(model=model, contents=[prompt], config=cfg)
            for part in r.candidates[0].content.parts:
                if getattr(part, "inline_data", None) and part.inline_data.data:
                    Image.open(io.BytesIO(part.inline_data.data)).convert("RGB").save(out)
                    return True
            last = "no image returned (possibly blocked by safety filter)"
        except Exception as e:  # noqa: BLE001
            last = repr(e)
    print("Gemini failed:", last, file=sys.stderr)
    return False


def fractal(w, h, seed, octaves=6):
    rng = np.random.default_rng(seed)
    acc = np.zeros((h, w), np.float32)
    amp, tot = 1.0, 0.0
    for o in range(octaves):
        s = 2 ** (o + 1)
        small = rng.random((max(2, h // (256 // s + 1)), max(2, w // (256 // s + 1)))).astype(np.float32)
        big = Image.fromarray((small * 255).astype(np.uint8)).resize((w, h), Image.BICUBIC)
        acc += amp * np.asarray(big, np.float32) / 255
        tot += amp
        amp *= 0.55
    return acc / tot


def procedural(style, bg_hex, acc_hex, out, seed=11):
    w, h = SIZE
    bg, ac = hexrgb(bg_hex), hexrgb(acc_hex)
    if style == "flat":
        arr = np.tile(ac, (h, w, 1))
    elif style == "smoke":
        n = fractal(w, h, seed)
        n = np.clip((n - 0.35) * 2.4, 0, 1)
        n = np.asarray(Image.fromarray((n * 255).astype(np.uint8)).filter(ImageFilter.GaussianBlur(6)), np.float32) / 255
        yy, xx = np.mgrid[0:h, 0:w]
        vig = 1 - 0.55 * (((xx - w / 2) / (w / 2)) ** 2 + ((yy - h / 2) / (h / 2)) ** 2) / 2
        t = np.clip(n * vig, 0, 1)[..., None]
        arr = bg * (1 - t) + ac * t
    else:  # halftone
        yy, xx = np.mgrid[0:h, 0:w]
        cell = 18
        gx, gy = (xx % cell) - cell / 2, (yy % cell) - cell / 2
        d = np.sqrt(gx ** 2 + gy ** 2)
        tone = np.clip(0.2 + 0.8 * (1 - yy / h) * fractal(w, h, seed), 0, 1)
        dots = (d < tone * cell * 0.62)[..., None]
        arr = np.where(dots, ac, bg)
    Image.fromarray(np.clip(arr, 0, 255).astype(np.uint8)).save(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--prompt")
    ap.add_argument("--procedural", choices=["smoke", "halftone", "flat"])
    ap.add_argument("--bg-color", default="#0b0b0f")
    ap.add_argument("--accent", default="#ff2d3d")
    ap.add_argument("--model", default=os.environ.get("GEMINI_IMAGE_MODEL", DEFAULT_MODEL))
    a = ap.parse_args()
    if a.procedural:
        procedural(a.procedural, a.bg_color, a.accent, a.out)
        return
    if not a.prompt:
        sys.exit("need --prompt or --procedural")
    if "GEMINI_API_KEY" not in os.environ:
        print("GEMINI_API_KEY not set", file=sys.stderr)
        sys.exit(3)
    sys.exit(0 if gemini(a.prompt, a.out, a.model) else 3)


if __name__ == "__main__":
    main()
