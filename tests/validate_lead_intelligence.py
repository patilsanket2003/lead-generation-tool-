"""Labelled validation suite for HR consultancy B2B buyer-intent classifier & deduplication."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass

from app.services.lead_scoring import (
    normalize_content_hash,
    score_post_preview,
    token_jaccard_similarity,
)


@dataclass
class SamplePost:
    label: str
    expected_bucket: str  # QUALIFIED (HOT/WARM) | REVIEW | REJECT
    author_name: str
    author_headline: str
    post_age: str
    post_text: str


DATASET: list[SamplePost] = [
    # --- Specification Positives (Expected: QUALIFIED -> HOT or WARM) ---
    SamplePost(
        label="spec_pos_empanelment",
        expected_bucket="QUALIFIED",
        author_name="Rohan Mehta",
        author_headline="Head of Talent Acquisition at FinEdge",
        post_age="2h",
        post_text="We are looking to empanel recruitment agencies for our upcoming bulk hiring requirements across India. Interested vendors can share their company profiles at talent@finedge.in.",
    ),
    SamplePost(
        label="spec_pos_payroll_compliance",
        expected_bucket="QUALIFIED",
        author_name="Neha Kapoor",
        author_headline="Founder at SaaSGrid",
        post_age="3h",
        post_text="Can anyone recommend a reliable third-party payroll and statutory compliance partner for our organization in India? Please DM or comment.",
    ),
    SamplePost(
        label="real_pos_paytm_firoz",
        expected_bucket="QUALIFIED",
        author_name="Firoz khan",
        author_headline="Talent Acquisition | PAYTM SERVICES PVT LTD",
        post_age="11m",
        post_text="We're Looking for Local Staffing Partners for Paytm Delhi NCR, Noida, Ghaziabad. If you're a staffing agency or vendor with the right capabilities and local presence, share your company profile at Firoz2.khan@paytmservices.com",
    ),
    SamplePost(
        label="real_pos_zakir_vendor_network",
        expected_bucket="QUALIFIED",
        author_name="Md Zakir Imtiyaz",
        author_headline="Project Operations & Logistics Specialist | Workforce Management",
        post_age="50m",
        post_text="Looking for Recruitment & Staffing Partners! We are expanding our vendor network and looking to collaborate with recruitment agencies and staffing partners to support our current hiring requirements. Please feel free to DM me.",
    ),
    SamplePost(
        label="pos_corporate_training_posh",
        expected_bucket="QUALIFIED",
        author_name="Kavita Nair",
        author_headline="CHRO at MedSupply India",
        post_age="4h",
        post_text="Looking for an external corporate training partner for mandatory POSH compliance and frontline manager workshops for 350 staff in Mumbai. Vendors can share proposals at hr@medsupply.in.",
    ),
    SamplePost(
        label="pos_hinglish_manpower",
        expected_bucket="QUALIFIED",
        author_name="Amit Deshmukh",
        author_headline="Plant Operations Manager",
        post_age="5h",
        post_text="Pune factory ke liye urgent blue-collar manpower supplier chahiye (50 helpers and operators). Staffing vendor agencies please DM or connect.",
    ),
    SamplePost(
        label="pos_eor_bgv_rfp",
        expected_bucket="QUALIFIED",
        author_name="Suresh Iyer",
        author_headline="VP Operations at CloudNova",
        post_age="1h",
        post_text="Inviting RFP proposals from Employer of Record (EOR) and background verification vendors to support our India hiring operations. Reach out at ops@cloudnova.io.",
    ),

    # --- Specification Negatives (Expected: REJECT) ---
    SamplePost(
        label="spec_neg_ordinary_vacancy",
        expected_bucket="REJECT",
        author_name="TechCorp HR",
        author_headline="Talent Partner at TechCorp",
        post_age="1h",
        post_text="We are hiring software developers (React, Node.js, 3+ yrs). Interested candidates can send their resumes to jobs@techcorp.com.",
    ),
    SamplePost(
        label="spec_neg_agency_self_promo",
        expected_bucket="REJECT",
        author_name="GrowthStaffing",
        author_headline="Business Development at GrowthStaffing",
        post_age="2h",
        post_text="We are a leading staffing company providing permanent and contract recruitment services across India. Contact us if your company needs hiring support.",
    ),
    SamplePost(
        label="real_neg_burgeon_job_ad",
        expected_bucket="REJECT",
        author_name="Burgeon IT Jobs",
        author_headline="Recruitment Team at BURGEON IT SERVICES",
        post_age="1m",
        post_text="We are looking for an experienced US IT Recruiter in Hyderabad. Work from office, immediate joiners. Interested candidates can share their updated resumes at masthan@burgeonits.com.",
    ),
    SamplePost(
        label="real_neg_acyra_seller",
        expected_bucket="REJECT",
        author_name="Punith P",
        author_headline="Business Development Executive @ACYRA Private Limited",
        post_age="4m",
        post_text="If your team is looking to outsource recruitment, we can take that load off your hands at ACYRA. We handle both IT and Non-IT hiring across industries. We're also open to Vendor and Sub-Vendor empanelment opportunities. Drop me a DM or email punithp@acyra.in.",
    ),
    SamplePost(
        label="real_neg_talentifyy_seller",
        expected_bucket="REJECT",
        author_name="Suchismita Bebarta",
        author_headline="Business Development Associate at Talentifyy",
        post_age="28m",
        post_text="Talentifyy Solutions | IT Recruitment & Staffing Partner. What we bring to the table: 9,000+ IT Candidate Profiles, 250+ IT Bench Resources. We welcome collaboration with Direct Clients and IT Staffing Companies.",
    ),
    SamplePost(
        label="real_neg_bluvin_seller",
        expected_bucket="REJECT",
        author_name="Anusha Rani",
        author_headline="Sales Manager at Bluvin Solutions Private Limited",
        post_age="1h",
        post_text="Is your organization currently hiring IT professionals or looking for a reliable staffing partner? Our Staffing Capabilities: C2C, C2H, FTE. If you are an HR Manager looking for staffing support, contact us.",
    ),
    SamplePost(
        label="neg_job_seeker_opentowork",
        expected_bucket="REJECT",
        author_name="Rahul Verma",
        author_headline="Senior Java Developer",
        post_age="10m",
        post_text="Hello connections! I am #OpenToWork with 6 years experience in Java and Spring Boot. Actively looking for new job opportunities in Pune.",
    ),
    SamplePost(
        label="neg_no_agencies_explicit",
        expected_bucket="REJECT",
        author_name="Priya Menon",
        author_headline="HR Manager at FinPay",
        post_age="30m",
        post_text="Urgent hiring for Senior Accountants in Mumbai. Strictly no agencies or third-party recruiters please. Direct candidates send CV to careers@finpay.in.",
    ),
    SamplePost(
        label="neg_motivational_hr_quote",
        expected_bucket="REJECT",
        author_name="Anil Gupta",
        author_headline="CHRO",
        post_age="2h",
        post_text="Great company culture is built on trust, transparency, and listening to employees every single day. Never compromise on values!",
    ),

    # --- Ambiguous (Expected: REVIEW or REJECT — must NOT inflate to HOT/WARM) ---
    SamplePost(
        label="spec_ambig_team_expansion_100",
        expected_bucket="REVIEW_OR_REJECT",
        author_name="Vikram Sethi",
        author_headline="Co-Founder at LogiScale",
        post_age="1h",
        post_text="We are expanding our team and planning to hire 100 employees across Mumbai and Bengaluru over the next two quarters.",
    ),
]


async def run_validation() -> dict:
    tp = fp = tn = fn = 0
    rows = []

    for item in DATASET:
        res = await score_post_preview(
            post_text=item.post_text,
            author_name=item.author_name,
            author_headline=item.author_headline,
            post_age=item.post_age,
            use_llm=True,
        )
        r = res["result"]
        prio = r["priority"]
        pred_pos = prio in {"HOT", "WARM"}

        if item.expected_bucket == "QUALIFIED":
            ok = pred_pos
            if ok:
                tp += 1
            else:
                fn += 1
        elif item.expected_bucket == "REJECT":
            ok = prio == "REJECT"
            if ok:
                tn += 1
            else:
                if pred_pos:
                    fp += 1
        else:  # REVIEW_OR_REJECT: must NOT inflate to HOT/WARM
            ok = prio in {"REVIEW", "REJECT"}
            if not ok and pred_pos:
                fp += 1
            else:
                tn += 1

        rows.append(
            {
                "label": item.label,
                "expected": item.expected_bucket,
                "actual_priority": prio,
                "score": r["lead_score"],
                "intent": r["buyer_intent"],
                "stage": res["stage"],
                "passed": ok,
                "reason": r["reason"],
            }
        )

    precision = (tp / (tp + fp)) if (tp + fp) else 0.0
    recall = (tp / (tp + fn)) if (tp + fn) else 0.0

    # Verify deduplication hashing & similarity
    p1 = "Looking for staffing partners for Paytm Delhi NCR, Noida, Ghaziabad! Share profile at firoz2.khan@paytmservices.com"
    p2 = "Looking for staffing partners for Paytm Delhi NCR, Noida & Ghaziabad! Share profile at firoz2.khan@paytmservices.com"
    sim = token_jaccard_similarity(p1, p2)
    h_same = normalize_content_hash(p1) == normalize_content_hash(p2)

    return {
        "total": len(DATASET),
        "tp": tp,
        "fp": fp,
        "tn": tn,
        "fn": fn,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "dedup_similarity_check": round(sim, 4),
        "dedup_normalized_hash_match": h_same,
        "results": rows,
    }


if __name__ == "__main__":
    out = asyncio.run(run_validation())
    print(json.dumps(out, indent=2))

