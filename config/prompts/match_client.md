Given the extracted requirement and the list of past placements below, pick the single best match. Return STRICT JSON: {"client_id": <int|null>, "confidence": 0-1, "why": "<one sentence>"} Requirement: {{requirement_json}} Past placements: {{clients_json}} If no reasonable match exists, return {"client_id": null, "confidence": 0, "why": "No close match found"}.

