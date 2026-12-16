---
name: zodiac-linkedin-job-poster
description: Creates scroll-stopping, creative LinkedIn job-post poster images for Zodiac HR Consultants (a recruitment agency), always with the Zodiac logo placed on every poster. Use this skill whenever the agent must generate, redesign or approve an image for a job opening, "we are hiring" post, vacancy, requirement, walk-in drive, or any recruitment/LinkedIn post graphic - even if the user only says "make a post for X role" or gives a short hiring brief and does not mention images, posters, design or the logo.
---

# Zodiac LinkedIn Job Poster

Turn a short hiring brief into one bold, editorial-style poster (1080x1350, LinkedIn 4:5) that
looks like a designer's poster, not a template - and carries the Zodiac HR Consultants logo.

## Non-negotiable rules

1. **The Zodiac logo is on every poster.** `scripts/compose_poster.py` pastes
   `assets/zodiac-logo.png` last (never covered by grain/shading), bottom corner, >= 15% of width,
   with a drop shadow. Never ask an image model to draw the logo, never skip the script, never
   crop, recolour or stretch the logo.
2. **The image model never writes text.** AI models misspell. The model makes text-free artwork;
   the script adds every word (title, location, experience, contact). Always put
   "no text, no letters, no logos, no watermark" in the art prompt.
3. **Never invent facts.** Only show details the recruiter gave (title, location, experience,
   openings, how to apply). No made-up salary, company name, email, phone, or client names.
   If the apply method is missing, ask for it before generating, or use "DM us" only if told to.
4. **Human approval before posting.** Deliver the final image + a suggested post caption and wait
   for approval. Never post automatically.
5. **Inspiration, not copying.** `assets/references/` shows the taste level wanted. Borrow
   structure, palette logic and type behaviour - never reuse a reference's artwork, title,
   characters, celebrities or real people's likeness.

## Workflow

1. **Parse the brief** into: `title` (required), `location`, `experience`, `openings`,
   `type` (full-time/contract...), `apply` (required), optional `tagline`. Keep text short:
   title <= 4 words, each detail value <= 3 words, tagline <= 9 words.
2. **Look at 2 references** matching the chosen style (see below) in `assets/references/` and read
   `references/style-playbook.md` for the archetype, palette and layout.
3. **Pick one archetype** (table below). Rotate archetypes between posts so the LinkedIn feed
   never looks repetitive - check which one was used last if the agent keeps history.
4. **Write the art prompt** from `references/prompt-templates.md`. One strong visual idea tied to
   the role (see "Role -> visual idea"). Reserve empty space where the text will sit.
5. **Generate the background:**
   `python scripts/generate_background.py --prompt "<prompt>" --out /tmp/bg.png`
   Exit code 3 (no key, quota, safety block, wrong model name) -> retry once with a simpler
   prompt, then fall back to `--procedural smoke|halftone|flat` so a poster is still produced.
   Env: `GEMINI_API_KEY`; optional `GEMINI_IMAGE_MODEL` (check Google's current image-model name
   if you get "model not found").
6. **Compose:** write a `spec.json` (format in the script docstring) and run
   `python scripts/compose_poster.py --spec spec.json --bg /tmp/bg.png --out poster.png`.
   Exit code 2 means a hard QA failure (text off-canvas / overlapping / logo problem): shorten
   the text or change the layout, then re-run.
7. **Look at the result yourself** and run `references/qa-checklist.md`. Fix and re-run up to 2
   times; if still weak, try a different archetype.
8. **Deliver for approval:** poster + 1 suggested caption (hook line, 3-4 bullet details, apply
   line, 3-5 hashtags). Offer 2 alternates only if the user asks.

## Archetypes (layout + look)

| Archetype | `layout` | Look | Best for |
|---|---|---|---|
| **Ink Smoke** (Lucid Dreams red) | `giant` | monochrome crimson/black smoky art, giant condensed title, grain | senior / leadership / sales / "high-stakes" roles |
| **Editorial Mono** (Lucid Dreams B&W) | `vertical` | grey-white paper, grayscale subject in motion, giant rotated title bleeding off edge | design, marketing, content, creative roles |
| **Duotone Night** (Memories / Verdance) | `giant` | two-colour duotone + one gold/mint accent, subject overlapping letters | IT, data, AI, engineering roles |
| **Spec Sheet** (Rage) | `spec` | white frame, halftone photo, heavy title, label/value details grid | operations, finance, admin, bulk hiring, clean corporate |
| **Flat Poster** (Antrum) | `giant` | one flat colour + single black silhouette object, paper folds | walk-in drives, urgent hiring, blue-collar/field roles |
| **Gig Poster** (Primus) | `giant` | rich 4-colour illustration, hand-drawn energy | fresher/campus drives, culture-led, startup roles |

## Role -> visual idea (one idea only)

Make the *role* the surreal or symbolic subject, not a stock "person at laptop":
developer = hands/face dissolving into code-light or a glowing terminal; sales = a hand
closing around a rising arrow/bell; designer = a head made of paint/ink; HR = many silhouettes
and one lit doorway; finance = coins/ledger turned architectural; operations = gears/cranes in
monochrome; healthcare = calm hands + soft light. Faces, if any, must be generic/fictional,
anonymous (profile, silhouette, masked or abstracted) - never a real or famous person.

## Typography and layout rules (enforced by the script)

Anton (condensed, giant, fills the width) for titles; Archivo Black for the Spec layout;
Space Mono for labels/details (tech, "spec sheet" feel); DM Serif Display only as a rare accent.
Hierarchy: 1) title, 2) one-line hook, 3) 2-4 detail columns, 4) apply line + logo.
Margins 5.5% of width; logo bottom-right (or bottom-left for `vertical`) with the apply line
opposite it. Grain 0.04-0.07. Fewer than 40 words in total.

## Resources

- `references/style-playbook.md` - what each reference poster teaches, palettes, do/don't
- `references/prompt-templates.md` - ready art prompts per archetype
- `references/qa-checklist.md` - pass/fail checklist before sending for approval
- `scripts/generate_background.py`, `scripts/compose_poster.py` - generation and composition
- `assets/zodiac-logo.png`, `assets/fonts/` (open-licence fonts), `assets/references/`
