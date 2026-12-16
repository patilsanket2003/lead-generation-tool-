# QA checklist - run before sending for approval

Look at the actual PNG (not just the report). All must pass.

**Logo**
- [ ] Zodiac logo visible, undistorted, fully inside the canvas, clear of all text
- [ ] Logo sits in a bottom corner with comfortable margin; apply line is on the opposite side

**Text accuracy**
- [ ] Title, location, experience, openings, apply method exactly match the brief (spelling too)
- [ ] No invented salary/email/phone/company; nothing the recruiter did not provide
- [ ] No stray text baked into the art (garbled letters = regenerate)

**Legibility**
- [ ] Title readable at thumbnail size (shrink to 300 px wide and check)
- [ ] Details and apply line are readable on their background (contrast)
- [ ] Nothing cut off at the edges except intentional bleed in `vertical`

**Creativity**
- [ ] One clear visual idea tied to the role; not a stock-photo look
- [ ] <= 3 colours plus black/white; texture present (grain/halftone/folds)
- [ ] Differs from the last 3 posters in archetype or palette

**Safety / brand**
- [ ] No real person, celebrity, other brand's logo, or copied reference artwork
- [ ] Mood is professional and welcoming (no gore/occult/violence)
- [ ] `compose_poster.py` exit code 0 and report `errors` is empty

Fail any item -> fix and regenerate (max 2 retries), else switch archetype.
