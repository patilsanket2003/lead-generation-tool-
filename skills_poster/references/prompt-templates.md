# Art prompt templates (text-free background layer)

Every prompt ends with this block, always:

> Portrait 4:5 poster artwork, 1080x1350. ABSOLUTELY NO text, letters, numbers, logos, watermarks
> or signatures anywhere. Leave the {text_zone} calm and uncluttered (dark, low detail) because
> a title will be placed there later. Professional, tasteful, no violence or gore.

Fill `{role_idea}` from the "Role -> visual idea" list in SKILL.md. `{text_zone}` is the lower 45%
for `giant`, the right 40% for `vertical`, the whole canvas for `spec` art (it is cropped to the
top 42%).

## 1. Ink Smoke (layout `giant`)
Monochrome crimson and near-black. A faceless anonymous profile silhouette of a {role_idea}
dissolving into swirling ink smoke and fluid, dramatic studio lighting, high contrast, deep
blacks, subtle film grain, cinematic poster art, one colour only (crimson #ff2d3d on #12060a).

## 2. Editorial Mono (layout `vertical`)
Swiss editorial poster photography, high-key light grey seamless background (#ececec), a
grayscale figure in mid-motion with a long speed-blur trail, fashion-editorial styling,
heavy film grain, black-and-white only, subject placed in the lower-left, {role_idea} hinted
through clothing or props. Plenty of empty light-grey space on the right.

## 3. Duotone Night (layout `giant`)
Blue duotone (#071a3d to #4aa8ff) with one warm gold accent, a mysterious anonymous figure
(helmet, mask or silhouette, no real face) connected to {role_idea}, sparkling light flares,
four-point stars, halftone dot texture, heavy grain, midnight sky.

## 4. Spec Sheet (layout `spec`)
Red halftone photograph (red #ff1f1f on white), tightly cropped expressive anonymous portrait
or a symbolic object for {role_idea}, coarse halftone/scanline screen effect, high contrast,
looks like a printed Swiss poster. Pure white margins.

## 5. Flat Poster (layout `giant`)
Single flat colour background (#e11d2e) with folded-paper crease lines and subtle paper
texture. One bold black graphic silhouette object that symbolises {role_idea}, centred high
in the frame, screen-print style, no gradients, no shadows beyond the paper folds.

## 6. Gig Poster (layout `giant`)
Maximalist hand-drawn screen-print illustration in exactly four inks (sage green #7aa874,
pink #f19ad0, mustard #e8a93a, black) on cream paper, playful surreal scene built around
{role_idea}, thick outlines, stipple shading, columns and stairs as a stage at the bottom.
Keep the bottom 30% simple for the title.

## Retry rules

- If Gemini returns text in the image anyway: add "the image contains zero typography" and
  regenerate once; the composer cannot remove baked-in text.
- If it refuses (safety): remove people entirely and use an object or abstract shape.
- If it fails twice: `generate_background.py --procedural smoke|halftone|flat` with the preset
  palette so the post still ships.
