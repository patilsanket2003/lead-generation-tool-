"""Deterministic poster spec builder, archetype rotator, and compose_poster.py runner."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

SKILL_ROOT = Path(__file__).resolve().parent
COMPOSE_SCRIPT = SKILL_ROOT / "scripts" / "compose_poster.py"
GENERATE_BG_SCRIPT = SKILL_ROOT / "scripts" / "generate_background.py"

ARCHETYPES: dict[str, dict[str, Any]] = {
    "ink_smoke": {
        "name": "ink_smoke",
        "label": "Ink Smoke",
        "layout": "giant",
        "logo_pos": "br",
        "grain": 0.06,
        "text_zone": "lower 45%",
        "procedural_style": "smoke",
        "palette": {"bg": "#12060a", "ink": "#ffffff", "accent": "#ff4d5e"},
        "template": (
            "Monochrome crimson and near-black. A faceless anonymous profile silhouette of {role_idea} "
            "dissolving into swirling ink smoke and fluid, dramatic studio lighting, high contrast, deep "
            "blacks, subtle film grain, cinematic poster art, one colour only (crimson #ff2d3d on #12060a)."
        ),
    },
    "editorial_mono": {
        "name": "editorial_mono",
        "label": "Editorial Mono",
        "layout": "vertical",
        "logo_pos": "bl",
        "grain": 0.07,
        "text_zone": "right 40%",
        "procedural_style": "halftone",
        "palette": {"bg": "#ececec", "ink": "#0a0a0a", "accent": "#e11d2e"},
        "template": (
            "Swiss editorial poster photography, high-key light grey seamless background (#ececec), a "
            "grayscale figure in mid-motion with a long speed-blur trail, fashion-editorial styling, "
            "heavy film grain, black-and-white only, subject placed in the lower-left, {role_idea} hinted "
            "through clothing or props. Plenty of empty light-grey space on the right."
        ),
    },
    "duotone_night": {
        "name": "duotone_night",
        "label": "Duotone Night",
        "layout": "giant",
        "logo_pos": "br",
        "grain": 0.06,
        "text_zone": "lower 45%",
        "procedural_style": "smoke",
        "palette": {"bg": "#071a3d", "ink": "#e8f1ff", "accent": "#f5a623"},
        "template": (
            "Blue duotone (#071a3d to #4aa8ff) with one warm gold accent, a mysterious anonymous figure "
            "(helmet, mask or silhouette, no real face) connected to {role_idea}, sparkling light flares, "
            "four-point stars, halftone dot texture, heavy grain, midnight sky."
        ),
    },
    "spec_sheet": {
        "name": "spec_sheet",
        "label": "Spec Sheet",
        "layout": "spec",
        "logo_pos": "br",
        "grain": 0.04,
        "text_zone": "whole canvas (cropped to top 42%)",
        "procedural_style": "halftone",
        "palette": {
            "bg": "#ffffff",
            "paper": "#ffffff",
            "ink": "#0a0a0a",
            "ink_dark": "#0a0a0a",
            "accent": "#ff1f1f",
        },
        "template": (
            "Red halftone photograph (red #ff1f1f on white), tightly cropped expressive anonymous portrait "
            "or a symbolic object for {role_idea}, coarse halftone/scanline screen effect, high contrast, "
            "looks like a printed Swiss poster. Pure white margins."
        ),
    },
    "flat_poster": {
        "name": "flat_poster",
        "label": "Flat Poster",
        "layout": "giant",
        "logo_pos": "br",
        "grain": 0.05,
        "text_zone": "lower 45%",
        "procedural_style": "flat",
        "palette": {"bg": "#e11d2e", "ink": "#111111", "accent": "#111111"},
        "template": (
            "Single flat colour background (#e11d2e) with folded-paper crease lines and subtle paper "
            "texture. One bold black graphic silhouette object that symbolises {role_idea}, centred high "
            "in the frame, screen-print style, no gradients, no shadows beyond the paper folds."
        ),
    },
    "gig_poster": {
        "name": "gig_poster",
        "label": "Gig Poster",
        "layout": "giant",
        "logo_pos": "br",
        "grain": 0.05,
        "text_zone": "lower 45%",
        "procedural_style": "halftone",
        "palette": {"bg": "#f1ead7", "ink": "#111111", "accent": "#e8a93a"},
        "template": (
            "Maximalist hand-drawn screen-print illustration in exactly four inks (sage green #7aa874, "
            "pink #f19ad0, mustard #e8a93a, black) on cream paper, playful surreal scene built around "
            "{role_idea}, thick outlines, stipple shading, columns and stairs as a stage at the bottom. "
            "Keep the bottom 30% simple for the title."
        ),
    },
}

ROTATION_ORDER = [
    "ink_smoke",
    "duotone_night",
    "spec_sheet",
    "editorial_mono",
    "flat_poster",
    "gig_poster",
]

PROMPT_MANDATORY_SUFFIX = (
    "Portrait 4:5 poster artwork, 1080x1350. ABSOLUTELY NO text, letters, numbers, logos, "
    "watermarks or signatures anywhere; the image contains zero typography. Leave the "
    "{text_zone} calm and uncluttered (low detail) because a title will be placed there later. "
    "Professional, tasteful, no violence or gore."
)


def _trim_words(text: str, max_words: int) -> str:
    words = [w for w in str(text or "").strip().split() if w]
    return " ".join(words[:max_words])


def choose_next_archetype(
    preferred: Optional[str] = None,
    recent_archetypes: Optional[list[str]] = None,
) -> str:
    """Select an archetype while rotating away from the most recently used styles."""
    recent = [str(a).strip().lower() for a in (recent_archetypes or []) if a]
    pref = str(preferred or "").strip().lower()
    if pref in ARCHETYPES and pref not in recent[:2]:
        return pref
    for candidate in ROTATION_ORDER:
        if candidate not in recent[:3]:
            return candidate
    for candidate in ROTATION_ORDER:
        if candidate != (recent[0] if recent else ""):
            return candidate
    return ROTATION_ORDER[0]


def build_art_prompt(archetype_key: str, role_visual_idea: str) -> str:
    """Render a text-free art prompt from prompt-templates.md for the chosen archetype."""
    cfg = ARCHETYPES.get(archetype_key) or ARCHETYPES["ink_smoke"]
    idea = str(role_visual_idea or "").strip() or "a modern software engineer dissolving into glowing geometric light"
    body = cfg["template"].format(role_idea=idea)
    suffix = PROMPT_MANDATORY_SUFFIX.format(text_zone=cfg["text_zone"])
    return f"{body}\n\n{suffix}"


def _default_apply_line() -> str:
    configured = os.getenv("DEFAULT_JOB_APPLY_CTA", "").strip()
    return configured or "Comment or DM to apply"


def build_poster_spec(
    raw_spec: dict[str, Any],
    *,
    archetype_key: str,
    draft_id: Optional[int] = None,
) -> dict[str, Any]:
    """Normalize LLM-extracted JD fields into a compose_poster.py spec.json dict."""
    cfg = ARCHETYPES.get(archetype_key) or ARCHETYPES["ink_smoke"]

    title = _trim_words(str(raw_spec.get("title") or "WE ARE HIRING"), 4).upper()
    if not title:
        title = "WE ARE HIRING"

    kicker = _trim_words(str(raw_spec.get("kicker") or "WE ARE HIRING"), 5).upper()
    tagline = _trim_words(str(raw_spec.get("tagline") or ""), 9)

    clean_details: list[list[str]] = []
    for item in raw_spec.get("details") or []:
        if isinstance(item, (list, tuple)) and len(item) >= 2:
            lab = _trim_words(str(item[0]), 2).upper()
            val = _trim_words(str(item[1]), 3).upper()
            if lab and val:
                clean_details.append([lab, val])
        if len(clean_details) >= 4:
            break

    apply_line = str(raw_spec.get("apply") or "").strip()
    if not apply_line:
        apply_line = _default_apply_line()
    if len(apply_line) > 48:
        apply_line = apply_line[:45].rstrip() + "..."

    now = datetime.now(timezone.utc)
    header_right = f"REQ #{draft_id} / {now.year}" if draft_id else f"ZODIAC / {now.year}"

    return {
        "archetype": cfg["name"],
        "layout": cfg["layout"],
        "size": [1080, 1350],
        "palette": dict(cfg["palette"]),
        "kicker": kicker,
        "title": title,
        "tagline": tagline,
        "details": clean_details,
        "apply": apply_line,
        "header_right": header_right,
        "logo_pos": cfg["logo_pos"],
        "logo_scale": 0.15,
        "grain": cfg["grain"],
    }


def _run_compose(spec_path: Path, bg_path: Path, out_path: Path) -> tuple[int, dict[str, Any]]:
    proc = subprocess.run(
        [
            sys.executable,
            str(COMPOSE_SCRIPT),
            "--spec",
            str(spec_path),
            "--bg",
            str(bg_path),
            "--out",
            str(out_path),
        ],
        capture_output=True,
        text=True,
        timeout=45,
    )
    report_path = Path(str(out_path) + ".report.json")
    report: dict[str, Any] = {}
    if report_path.exists():
        try:
            report = json.loads(report_path.read_text(encoding="utf-8"))
        except Exception:
            report = {}
    if not report and proc.stdout.strip():
        try:
            report = json.loads(proc.stdout.strip())
        except Exception:
            report = {"raw_stdout": proc.stdout[:500], "raw_stderr": proc.stderr[:500]}
    return proc.returncode, report


def compose_poster_image(
    spec: dict[str, Any],
    bg_path: Path,
    out_path: Path,
    spec_out_path: Optional[Path] = None,
) -> tuple[bool, dict[str, Any]]:
    """Run compose_poster.py with automatic simplification retry on QA layout exit code 2."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    resolved_spec_path = spec_out_path or (out_path.parent / "spec.json")

    working_spec = json.loads(json.dumps(spec))
    resolved_spec_path.write_text(json.dumps(working_spec, indent=2), encoding="utf-8")

    code, report = _run_compose(resolved_spec_path, bg_path, out_path)
    if code == 0 and not (report.get("errors") or []):
        return True, report

    # Retry 1: trim tagline and cap details at 3 columns to eliminate overlaps/clipping
    working_spec["tagline"] = _trim_words(working_spec.get("tagline", ""), 6)
    working_spec["details"] = (working_spec.get("details") or [])[:3]
    resolved_spec_path.write_text(json.dumps(working_spec, indent=2), encoding="utf-8")
    code, report = _run_compose(resolved_spec_path, bg_path, out_path)
    if code == 0 and not (report.get("errors") or []):
        return True, report

    # Retry 2: drop tagline and shorten title to 3 words
    working_spec["tagline"] = ""
    working_spec["title"] = _trim_words(working_spec.get("title", "WE ARE HIRING"), 3)
    resolved_spec_path.write_text(json.dumps(working_spec, indent=2), encoding="utf-8")
    code, report = _run_compose(resolved_spec_path, bg_path, out_path)
    ok = code == 0 and not (report.get("errors") or [])
    return ok, report

