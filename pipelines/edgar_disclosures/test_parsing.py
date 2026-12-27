"""Unit tests for SEC EDGAR narrative disclosure parsers, boilerplate filters, and longitudinal diffs."""

from __future__ import annotations

from pipelines.commercial_dockets.parsing import classify_commercial_claims, split_case_caption
from pipelines.edgar_disclosures.parsing import (
    diff_regulatory_disclosures,
    extract_8k_governance_event,
    extract_legal_proceedings_paragraphs,
    extract_ma_friction_signals,
    has_affirmative_disagreement,
)


def test_negated_disagreement_boilerplate_does_not_false_positive() -> None:
    boilerplate = (
        "On December 10, 2026, Jane Doe resigned as Chief Financial Officer. "
        "Ms. Doe's resignation was not the result of any disagreement with the Company "
        "on any matter relating to the Company's operations, policies, or practices."
    )
    assert has_affirmative_disagreement(boilerplate) is False

    affirmative = (
        "On December 10, 2026, Jane Doe resigned as Chief Financial Officer following an "
        "unresolved disagreement with management regarding revenue recognition and an "
        "Audit Committee investigation."
    )
    assert has_affirmative_disagreement(affirmative) is True


def test_8k_governance_filters_non_departure_and_captures_cfo_exit() -> None:
    comp_only_html = "<p>Item 5.02. On December 12, 2026, the Board approved the 2027 Incentive Plan.</p>"
    assert extract_8k_governance_event(comp_only_html, ["5.02"]) is None

    cfo_exit_html = (
        "<p>Item 5.02 Departure of Directors or Certain Officers.</p>"
        "<p>On December 14, 2026, John Smith stepped down as Chief Financial Officer effective immediately.</p>"
    )
    ev = extract_8k_governance_event(cfo_exit_html, ["5.02"])
    assert ev is not None
    assert ev["has_target_exec_exit"] is True
    assert ev["departed_roles"] == "CFO"
    assert ev["is_abrupt_departure"] is True
    assert ev["has_affirmative_disagreement"] is False


def test_ma_friction_excludes_boilerplate_and_detects_real_disputes() -> None:
    boilerplate_html = (
        "<p>We test goodwill for impairment annually during the fourth quarter. "
        "No goodwill impairment was recorded during the year ended December 31, 2026.</p>"
        "<p>Section 8.04 Procedures for Indemnification Claims. Seller shall indemnify and hold harmless Buyer.</p>"
        "<p>Certain statements in this Form 8-K are forward-looking statements within the meaning of the "
        "Private Securities Litigation Reform Act of 1995 regarding the Merger Agreement and potential earnout.</p>"
    )
    assert extract_ma_friction_signals(boilerplate_html, "10-K") == []

    real_dispute_html = (
        "<p>In November 2026, the sellers delivered an objection notice initiating an arbitration "
        "dispute over the $14.5 million earnout milestone payment and post-closing working capital adjustment "
        "under the Stock Purchase Agreement.</p>"
    )
    sigs = extract_ma_friction_signals(real_dispute_html, "10-Q")
    subtypes = {s["friction_subtype"] for s in sigs}
    assert subtypes == {"earnout_dispute", "working_capital_dispute"}


def test_longitudinal_legal_proceedings_diff_isolates_first_time_subpoena() -> None:
    prior_q_html = (
        "<p>ITEM 1. LEGAL PROCEEDINGS</p>"
        "<p>From time to time, the Company is involved in routine commercial litigation.</p>"
    )
    curr_q_html = (
        "<p>ITEM 1. LEGAL PROCEEDINGS</p>"
        "<p>On November 18, 2026, the Company received a subpoena from the Securities and Exchange Commission "
        "requesting documents relating to certain customer contracts.</p>"
    )
    p_paras = extract_legal_proceedings_paragraphs(prior_q_html, "10-Q")
    c_paras = extract_legal_proceedings_paragraphs(curr_q_html, "10-Q")

    diff_first = diff_regulatory_disclosures(c_paras, [p_paras])
    assert diff_first is not None
    assert diff_first["is_first_time_regulatory_disclosure"] is True
    assert diff_first["newly_disclosed_agencies"] == "SEC"

    # Subsequent quarter carrying forward the same SEC subpoena must NOT flag as first-time
    next_q_html = (
        "<p>ITEM 1. LEGAL PROCEEDINGS</p>"
        "<p>As previously disclosed, in November 2026 the Company received a subpoena from the SEC "
        "and continues cooperating with the SEC inquiry.</p>"
    )
    n_paras = extract_legal_proceedings_paragraphs(next_q_html, "10-Q")
    diff_carry = diff_regulatory_disclosures(n_paras, [c_paras])
    assert diff_carry is not None
    assert diff_carry["is_first_time_regulatory_disclosure"] is False


def test_docket_caption_split_and_claim_classification() -> None:
    p, d = split_case_caption("1:26-cv-04832 Acme Therapeutics, Inc. v. Beta Holdings, LLC, et al.")
    assert p == "Acme Therapeutics, Inc."
    assert d == "Beta Holdings, LLC"
    claims = classify_commercial_claims("Verified Complaint for Breach of Merger Agreement Earnout and Fiduciary Duty")
    assert "ma_earnout_escrow" in claims
    assert "fiduciary_duty" in claims
