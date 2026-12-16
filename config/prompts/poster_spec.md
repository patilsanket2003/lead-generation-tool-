You are extracting structured LinkedIn poster artwork & typography metadata for **Zodiac HR Consultants**.

Job / Post Brief:
{{user_prompt}}

Post Pillar: {{pillar}}
Chosen LinkedIn Post Caption (for context only — do NOT copy long prose into poster fields):
{{draft_text}}

Rules (STRICT):
1. NEVER invent facts not present in the Job/Post Brief (no made-up salary, company name, email, phone number, or opening count).
2. Keep text ultra-concise so the editorial poster looks bold and uncluttered:
   - "kicker": 2 to 4 words (e.g. "WE ARE HIRING", "URGENT REQUIREMENT", "CLIENT PLACEMENT")
   - "title": <= 4 words (role or headline, e.g. "JAVA DEVELOPER", "REACT ENGINEER", "VOICE PROCESS")
   - "tagline": <= 9 words (one punchy hook line, no quotation marks)
   - "details": 2 to 4 `[LABEL, VALUE]` pairs, each value <= 3 words (use only details explicitly in brief, e.g. `["EXPERIENCE", "4-7 YRS"]`, `["LOCATION", "PUNE"]`, `["OPENINGS", "03"]`, `["MODE", "HYBRID"]`).
   - "apply": short apply line ONLY if the brief gave a contact/CTA (e.g. "Send CV to hr@..." or "Comment JAVA or DM"). Leave empty string `""` if omitted.
3. "role_visual_idea": ONE concrete, surreal or symbolic visual subject tied to the role for a TEXT-FREE editorial poster (no stock people at laptops, no handshakes, no globes, no rockets, no real people/celebrities, no violence/gore). Examples:
   - developer -> anonymous silhouette hands dissolving into glowing geometric code light
   - sales -> a sculpted hand reaching toward a rising luminous signal arrow
   - designer -> an abstract head sculpture formed from swirling paint and ink
   - hr/recruitment -> dramatic lit doorway framed by quiet architectural silhouettes
   - finance -> monolithic geometric coins and ledger arches in dramatic chiaroscuro
   - operations/bpo -> interlocking brass gears and calm studio light beams
4. "preferred_archetype": choose the best fit from:
   "ink_smoke" | "editorial_mono" | "duotone_night" | "spec_sheet" | "flat_poster" | "gig_poster"

Return STRICT JSON ONLY:
{
  "kicker": "WE ARE HIRING",
  "title": "JAVA DEVELOPER",
  "tagline": "Build resilient systems that outlive the sprint.",
  "details": [
    ["EXPERIENCE", "4-7 YEARS"],
    ["LOCATION", "PUNE"],
    ["MODE", "HYBRID"]
  ],
  "apply": "",
  "role_visual_idea": "anonymous profile silhouette dissolving into glowing geometric code light",
  "preferred_archetype": "duotone_night"
}

