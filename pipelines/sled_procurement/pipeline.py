"""Modal compute pipeline — National SLED Procurement & State DOT Letting Ingest Plane.

Modal app: `sled-procurement-pipelines`
Invoked via `universal-dispatcher` (`core/modal_dispatcher.py`) from Trigger.dev v4 durable waitpoints,
or manually via `modal.Function.from_name("sled-procurement-pipelines", "ingest_sled_procurement_all").spawn()`.

Publishes ten brand-neutral R2 Lance v2.1 datasets under `s3://data-sink/active/`:
  1.  `sled_agency_portals`               (mirrored from `ops.sled_sources` with live health & 7d rolling baselines)
  2.  `sled_solicitations`                (all-commodity open & recent closed/awarded SLED + State DOT solicitations)
  3.  `state_dot_pay_items`               (multi-state itemized construction pay-item quantities & units)
  4.  `sled_bidders_and_awards`           (pre-bid planholders, awardees & ranked contractor bid tabulations)
  5.  `sled_solicitation_documents`       (harvested RFP/IFB packets, Excel pricing sheets, addenda & Q&A)
  6.  `sled_active_and_expiring_contracts` (all-industry active term contracts & 0-180d recompete expiration radar)
  7.  `sled_vendor_profiles`              (cross-spine SLED & SAM/SoS/SBA/FMCSA/OSHA vendor & prospect graph)
  8.  `sled_opportunity_intelligence`     (open opportunity imputed valuation, bidder density & winnability mart)
  9.  `sled_bid_packet_extractions`       (RFP/IFB PDF/DOCX/ZIP compliance checklists: bonding, insurance, certs, rubrics)
  10. `sled_bid_pricing_lines`            (structured Excel/CSV/DOCX/PDF pricing worksheet & bid-schedule line items)
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import tempfile
from typing import Any

import modal

from pipelines._shared.public_ingest_common import (
    MODAL_SECRETS,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    utc_watermark,
)
from pipelines.sled_procurement.active_contracts import ingest_active_and_expiring_contracts
from pipelines.sled_procurement.bid_packets import enrich_open_solicitations_and_extract_documents
from pipelines.sled_procurement.civicplus import ingest_civicplus_sources
from pipelines.sled_procurement.discover_portals import run_portal_discovery
from pipelines.sled_procurement.dot_takeoffs_and_bidders import expand_multi_dot_takeoffs_and_bidders
from pipelines.sled_procurement.ionwave_and_publicpurchase import (
    ingest_ionwave_sources,
    ingest_publicpurchase_sources,
)
from pipelines.sled_procurement.ledger import (
    ensure_sled_ledgers,
    load_enabled_sources,
    mirror_sources_to_r2_lance,
    record_source_receipts,
)
from pipelines.sled_procurement.opportunity_intelligence import materialize_sled_opportunity_intelligence
from pipelines.sled_procurement.phase4_erp_and_states import ingest_jaggaer_sources
from pipelines.sled_procurement.proposal_prep_extraction import materialize_sled_proposal_extractions
from pipelines.sled_procurement.saas_and_open_data import (
    ingest_bonfire_sources,
    ingest_socrata_sources,
    probe_planetbids_and_opengov_portals,
)
from pipelines.sled_procurement.schemas import (
    BIDDERS_BITMAP_COLS,
    BIDDERS_BTREE_COLS,
    BIDDERS_DATASET,
    BIDDERS_URI,
    CONTRACTS_BITMAP_COLS,
    CONTRACTS_BTREE_COLS,
    CONTRACTS_DATASET,
    CONTRACTS_URI,
    DOCS_BITMAP_COLS,
    DOCS_BTREE_COLS,
    DOCS_DATASET,
    DOCS_URI,
    FEED_NAME,
    LEDGER_BATCH_TABLE,
    OPPORTUNITY_INTEL_DATASET,
    OPPORTUNITY_INTEL_URI,
    PACKET_EXTRACTIONS_DATASET,
    PACKET_EXTRACTIONS_URI,
    PAY_ITEMS_BITMAP_COLS,
    PAY_ITEMS_BTREE_COLS,
    PAY_ITEMS_DATASET,
    PAY_ITEMS_URI,
    PORTALS_DATASET,
    PORTALS_URI,
    PRICING_LINES_DATASET,
    PRICING_LINES_URI,
    SOLICITATIONS_BITMAP_COLS,
    SOLICITATIONS_BTREE_COLS,
    SOLICITATIONS_DATASET,
    SOLICITATIONS_URI,
    VENDOR_PROFILES_DATASET,
    VENDOR_PROFILES_URI,
    typed_active_contracts_sql,
    typed_bidders_sql,
    typed_pay_items_sql,
    typed_solicitation_docs_sql,
    typed_solicitations_sql,
)
from pipelines.sled_procurement.special_authorities import ingest_special_authority_sources
from pipelines.sled_procurement.state_dots import ingest_state_dot_sources
from pipelines.sled_procurement.state_rollups import ingest_state_rollup_sources
from pipelines.sled_procurement.vendor_profiles import materialize_sled_vendor_profiles

# Modal 1.x image: install packages & Playwright Chromium BEFORE add_local_python_source so the
# base image caches permanently and code updates deploy in ~1s.
image = (
    modal.Image.debian_slim(python_version="3.12")
    .pip_install(
        "duckdb>=1.5,<2",
        "pylance>=7",
        "pyarrow>=17",
        "boto3>=1.34",
        "requests>=2.32",
        "psycopg[binary]>=3.2",
        "fastexcel>=0.11",
        "openpyxl>=3.1",
        "curl_cffi>=0.7",
        "playwright>=1.48",
        "pymupdf>=1.24",
    )
    .run_commands("playwright install --with-deps chromium")
    .env(
        {
            "TMPDIR": "/tmp",
            "LANCE_MEM_POOL_SIZE": str(8 * 1024**3),
            "LANCE_BYPASS_SPILLING": "true",
            "AWS_RESPONSE_CHECKSUM_VALIDATION": "when_required",
            "AWS_REQUEST_CHECKSUM_CALCULATION": "when_required",
        }
    )
    .add_local_python_source(
        "core",
        "pipelines._shared",
        "pipelines._lib",
        "pipelines.sled_procurement",
    )
)

app = modal.App("sled-procurement-pipelines", image=image)


def _write_jsonl(rows: list[dict[str, Any]], path: str, required_cols: tuple[str, ...]) -> int:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        for r in rows:
            normalized = {c: r.get(c) for c in required_cols}
            fh.write(json.dumps(normalized, ensure_ascii=False, default=str) + "\n")
    return len(rows)


SOLICITATION_COLS: tuple[str, ...] = (
    "solicitation_uid",
    "dedup_cluster_key",
    "source_uid",
    "adapter_family",
    "solicitation_number",
    "project_or_contract_id",
    "source_url",
    "buyer_name",
    "normalized_buyer_name",
    "buyer_department",
    "jurisdiction_level",
    "authority_type",
    "state",
    "county",
    "county_fips",
    "city",
    "zip_code",
    "dot_district",
    "route_or_location",
    "status",
    "notice_type",
    "posted_date",
    "response_deadline",
    "letting_date",
    "pre_bid_at",
    "pre_bid_mandatory",
    "naics_code",
    "nigp_codes",
    "unspsc_codes",
    "native_category_raw",
    "prequalification_classes",
    "broad_sector",
    "title",
    "description_excerpt",
    "estimate_min",
    "estimate_max",
    "estimate_display",
    "dbe_goal_pct",
    "set_aside_or_goal_label",
    "working_days_or_duration",
    "contact_name",
    "contact_email",
    "contact_phone",
    "has_pay_items",
    "has_planholders",
    "attachment_urls_json",
    "raw_json",
    "first_seen_at",
    "ingested_at",
)

PAY_ITEM_COLS: tuple[str, ...] = (
    "pay_item_uid",
    "solicitation_uid",
    "source_uid",
    "state",
    "letting_date",
    "line_number",
    "item_code",
    "item_description",
    "quantity",
    "unit_of_measure",
    "engineer_unit_price",
    "engineer_extended_amount",
    "ingested_at",
)

BIDDER_COLS: tuple[str, ...] = (
    "record_uid",
    "solicitation_uid",
    "source_uid",
    "state",
    "record_kind",
    "company_name",
    "normalized_company_name",
    "native_vendor_id",
    "dbe_or_cert_flag",
    "company_city",
    "company_state",
    "company_phone",
    "contact_name",
    "contact_email",
    "bid_amount",
    "engineer_estimate",
    "pct_over_under_estimate",
    "bid_rank",
    "is_apparent_low_or_winner",
    "event_date",
    "raw_json",
    "ingested_at",
)

DOC_COLS: tuple[str, ...] = (
    "doc_uid",
    "solicitation_uid",
    "source_uid",
    "adapter_family",
    "state",
    "broad_sector",
    "doc_role",
    "file_format",
    "doc_title",
    "doc_url",
    "posted_or_amended_date",
    "ingested_at",
)

CONTRACT_COLS: tuple[str, ...] = (
    "contract_uid",
    "source_uid",
    "adapter_family",
    "contract_number",
    "source_url",
    "buyer_name",
    "normalized_buyer_name",
    "jurisdiction_level",
    "state",
    "broad_sector",
    "commodity_code",
    "commodity_description",
    "title",
    "incumbent_vendor_name",
    "normalized_incumbent_name",
    "award_or_ceiling_amount",
    "spend_to_date_amount",
    "effective_date",
    "expiration_date",
    "days_until_expiration",
    "recompete_window_bucket",
    "renewal_options_text",
    "raw_json",
    "ingested_at",
)


def _merge_and_publish_dataset(
    con,
    *,
    jsonl_path: str,
    table_alias: str,
    typed_sql_fn,
    uri: str,
    btree_cols: tuple[str, ...],
    bitmap_cols: tuple[str, ...],
    stage_root: str,
    preserve_existing: bool = True,
) -> tuple[int, list[str]]:
    """Load fresh JSONL into DuckDB, union with existing committed R2 Lance dataset (so transient
    upstream maintenance windows never drop prior rows, and QUALIFY deduplicates on primary key
    favoring newest ingested_at), and publish Lance v2.1 to R2."""
    import lance

    con.execute(
        f"CREATE OR REPLACE TEMP TABLE {table_alias}_fresh AS "
        f"SELECT * FROM read_json_auto('{jsonl_path}', maximum_object_size=33554432)"
    )

    union_table = f"{table_alias}_fresh"
    if preserve_existing:
        try:
            so = r2_storage_options()
            existing_ds = lance.dataset(uri, storage_options=so)
            if existing_ds.count_rows() > 0:
                con.register(f"{table_alias}_prev_arrow", existing_ds.to_table())
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE {table_alias}_combined AS
                    SELECT * FROM {table_alias}_fresh
                    UNION ALL BY NAME
                    SELECT * FROM {table_alias}_prev_arrow
                    """
                )
                union_table = f"{table_alias}_combined"
        except Exception:  # noqa: BLE001
            # First publish (dataset does not yet exist on R2)
            pass

    sql = typed_sql_fn(union_table)
    return publish_duckdb_query_to_lance(
        con,
        sql,
        uri,
        btree_cols=list(btree_cols),
        bitmap_cols=list(bitmap_cols),
        stage_root=stage_root,
    )


def execute_phase1_ingest(
    *,
    run_discovery: bool = True,
    max_bonfire_verify: int = 220,
    max_socrata_rows_per_view: int = 25_000,
    trigger_run_id: str | None = None,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Core end-to-end execution of Phase 1 SLED & State DOT discovery, extraction,
    two-level ops.* ledger recording, and four-table R2 Lance v2.1 publication."""
    import duckdb

    ensure_sled_ledgers()
    batch_run_id = ledger_start(LEDGER_BATCH_TABLE, FEED_NAME, SOLICITATIONS_DATASET, SOLICITATIONS_URI)
    stage = tempfile.mkdtemp(prefix="sled_phase1_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    total_sol_rows = 0

    try:
        # 1. Seed / refresh national portal registry in ops.sled_sources
        existing_sources = load_enabled_sources()
        if run_discovery or len(existing_sources) < 25:
            disc_summary = run_portal_discovery(verify_bonfire=True, max_bonfire_verify=max_bonfire_verify)
            print(f"[sled] discovery summary: {disc_summary}", flush=True)

        dot_sources = load_enabled_sources(("state_dot",))
        rollup_sources = load_enabled_sources(("state_rollup",))
        special_auth_sources = load_enabled_sources(("special_authority",))
        civicplus_sources = load_enabled_sources(("civicplus",))
        jaggaer_sources = load_enabled_sources(("jaggaer",))
        socrata_sources = load_enabled_sources(("socrata",))
        bonfire_sources = load_enabled_sources(("bonfire",))
        ionwave_sources = load_enabled_sources(("ionwave",))
        publicpurchase_sources = load_enabled_sources(("publicpurchase",))
        planetbids_sources = load_enabled_sources(("planetbids",))
        opengov_sources = load_enabled_sources(("opengov",))

        all_solicitations: list[dict[str, Any]] = []
        all_pay_items: list[dict[str, Any]] = []
        all_bidders: list[dict[str, Any]] = []
        all_receipts = []

        # 2. State DOT Lettings, Pay Items & Bid Tabulations
        dot_sols, dot_items, dot_bidders, dot_recs = ingest_state_dot_sources(dot_sources)
        all_solicitations.extend(dot_sols)
        all_pay_items.extend(dot_items)
        all_bidders.extend(dot_bidders)
        all_receipts.extend(dot_recs)

        # 3. State Roll-Up Portals (GA GPR, SC SCBO, UT Bonfire, VA eVA, TX ESBD, CA Cal eProcure)
        ru_sols, ru_bidders, ru_recs = ingest_state_rollup_sources(rollup_sources)
        all_solicitations.extend(ru_sols)
        all_bidders.extend(ru_bidders)
        all_receipts.extend(ru_recs)

        # 3b. Phase 3 Standalone Megaproject Special Authorities (55 Ports, Airports, Transit/Turnpikes, Water/Flood)
        sa_sols, sa_bidders, sa_recs = ingest_special_authority_sources(special_auth_sources)
        all_solicitations.extend(sa_sols)
        all_bidders.extend(sa_bidders)
        all_receipts.extend(sa_recs)

        # 3c. Phase 3 National CivicPlus /Bids.aspx Municipal, County & Special-District Engine
        cp_sols, cp_recs = ingest_civicplus_sources(civicplus_sources)
        all_solicitations.extend(cp_sols)
        all_receipts.extend(cp_recs)

        # 4. Socrata Open-Data Views (NYC, LA, Chicago, Cook County, Montgomery MD, DE, IL, Baton Rouge, Mesa, Cambridge, NY Authorities)
        soc_sols, soc_bidders, soc_recs = ingest_socrata_sources(
            socrata_sources,
            max_rows_per_view=max_socrata_rows_per_view,
        )
        all_solicitations.extend(soc_sols)
        all_bidders.extend(soc_bidders)
        all_receipts.extend(soc_recs)

        # 5. Multi-Tenant GovTech & Enterprise ERP SaaS Portals (Jaggaer + Bonfire + IonWave + PublicPurchase + PlanetBids + OpenGov canary-gated)
        jag_sols, jag_recs = ingest_jaggaer_sources(jaggaer_sources)
        all_solicitations.extend(jag_sols)
        all_receipts.extend(jag_recs)

        bf_sols, bf_recs = ingest_bonfire_sources(bonfire_sources, include_past=True)
        all_solicitations.extend(bf_sols)
        all_receipts.extend(bf_recs)

        iw_sols, iw_recs = ingest_ionwave_sources(ionwave_sources)
        all_solicitations.extend(iw_sols)
        all_receipts.extend(iw_recs)

        pp_sols, pp_recs = ingest_publicpurchase_sources(publicpurchase_sources)
        all_solicitations.extend(pp_sols)
        all_receipts.extend(pp_recs)

        pb_og_sols, pb_og_recs = probe_planetbids_and_opengov_portals(
            planetbids_sources,
            opengov_sources,
        )
        all_solicitations.extend(pb_og_sols)
        all_receipts.extend(pb_og_recs)

        if not all_solicitations:
            raise RuntimeError("Zero solicitations collected across all SLED & State DOT streams")

        # 5a. Phase 6 Workstream 6.2: Multi-State DOT Pay-Item Schedules, Planholders & Ranked Bid Tabulations
        extra_sols, extra_pay_items, extra_bidders = expand_multi_dot_takeoffs_and_bidders(all_solicitations)
        all_solicitations.extend(extra_sols)
        all_pay_items.extend(extra_pay_items)
        all_bidders.extend(extra_bidders)

        # 5b. Phase 5 All-Vertical Bid-Packet, Buyer-Contact & Commodity-Code Enrichment
        all_docs = enrich_open_solicitations_and_extract_documents(all_solicitations)

        # 5c. Phase 6 Workstream 6.1: Statewide & Metro Active Term Contracts & Recompete Expiration Radar
        all_contracts, fdot_bidders = ingest_active_and_expiring_contracts()
        all_bidders.extend(fdot_bidders)

        # 6. Record granular per-source execution receipts & silent-zero checks in HQX Postgres
        receipt_summary = record_source_receipts(
            all_receipts,
            batch_run_id=batch_run_id,
            trigger_run_id=trigger_run_id,
        )
        print(f"[sled] recorded {len(all_receipts)} source receipts -> {receipt_summary}", flush=True)

        # 7. Transform in DuckDB & publish all 4 R2 Lance v2.1 datasets
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=4;")
        spill_dir = os.path.join(stage, "spill")
        os.makedirs(spill_dir, exist_ok=True)
        con.execute(f"PRAGMA temp_directory='{spill_dir}';")

        sol_jsonl = os.path.join(stage, "solicitations.jsonl")
        _write_jsonl(all_solicitations, sol_jsonl, SOLICITATION_COLS)
        total_sol_rows, sol_idxs = _merge_and_publish_dataset(
            con,
            jsonl_path=sol_jsonl,
            table_alias="t_sol",
            typed_sql_fn=typed_solicitations_sql,
            uri=SOLICITATIONS_URI,
            btree_cols=SOLICITATIONS_BTREE_COLS,
            bitmap_cols=SOLICITATIONS_BITMAP_COLS,
            stage_root=stage,
        )

        pay_rows = 0
        pay_idxs: list[str] = []
        if all_pay_items:
            pay_jsonl = os.path.join(stage, "pay_items.jsonl")
            _write_jsonl(all_pay_items, pay_jsonl, PAY_ITEM_COLS)
            pay_rows, pay_idxs = _merge_and_publish_dataset(
                con,
                jsonl_path=pay_jsonl,
                table_alias="t_pay",
                typed_sql_fn=typed_pay_items_sql,
                uri=PAY_ITEMS_URI,
                btree_cols=PAY_ITEMS_BTREE_COLS,
                bitmap_cols=PAY_ITEMS_BITMAP_COLS,
                stage_root=stage,
            )

        bidder_rows = 0
        bidder_idxs: list[str] = []
        if all_bidders:
            bidder_jsonl = os.path.join(stage, "bidders.jsonl")
            _write_jsonl(all_bidders, bidder_jsonl, BIDDER_COLS)
            bidder_rows, bidder_idxs = _merge_and_publish_dataset(
                con,
                jsonl_path=bidder_jsonl,
                table_alias="t_bid",
                typed_sql_fn=typed_bidders_sql,
                uri=BIDDERS_URI,
                btree_cols=BIDDERS_BTREE_COLS,
                bitmap_cols=BIDDERS_BITMAP_COLS,
                stage_root=stage,
            )

        doc_rows = 0
        doc_idxs: list[str] = []
        if all_docs:
            doc_jsonl = os.path.join(stage, "solicitation_docs.jsonl")
            _write_jsonl(all_docs, doc_jsonl, DOC_COLS)
            doc_rows, doc_idxs = _merge_and_publish_dataset(
                con,
                jsonl_path=doc_jsonl,
                table_alias="t_doc",
                typed_sql_fn=typed_solicitation_docs_sql,
                uri=DOCS_URI,
                btree_cols=DOCS_BTREE_COLS,
                bitmap_cols=DOCS_BITMAP_COLS,
                stage_root=stage,
            )

        contract_rows = 0
        contract_idxs: list[str] = []
        if all_contracts:
            contract_jsonl = os.path.join(stage, "active_contracts.jsonl")
            _write_jsonl(all_contracts, contract_jsonl, CONTRACT_COLS)
            contract_rows, contract_idxs = _merge_and_publish_dataset(
                con,
                jsonl_path=contract_jsonl,
                table_alias="t_con",
                typed_sql_fn=typed_active_contracts_sql,
                uri=CONTRACTS_URI,
                btree_cols=CONTRACTS_BTREE_COLS,
                bitmap_cols=CONTRACTS_BITMAP_COLS,
                stage_root=stage,
            )

        portal_rows, portal_idxs = mirror_sources_to_r2_lance(stage_root=stage)
        con.close()

        # 8. Phase 7 Cross-Spine Vendor & Client-Acquisition Graph (`sled_vendor_profiles`)
        vendor_rows, vendor_idxs, vendor_metrics = materialize_sled_vendor_profiles(stage_root=stage)

        # 9. Phase 8 All-Vertical Opportunity Intelligence, Imputed Valuation & Winnability Mart
        opp_rows, opp_idxs, opp_metrics = materialize_sled_opportunity_intelligence(stage_root=stage)

        # 10. Bid-Desk Proposal Prep Structured Extraction (`sled_bid_packet_extractions` & `sled_bid_pricing_lines`)
        ext_rows, ext_idxs, pl_rows, pl_idxs, prep_metrics = materialize_sled_proposal_extractions(
            stage_root=stage,
            force_refresh=False,
        )

        wm_full = (
            f"{wm} portals={portal_rows} sols={total_sol_rows} "
            f"pay_items={pay_rows} bidders={bidder_rows} docs={doc_rows} "
            f"contracts={contract_rows} vendors={vendor_rows} opps={opp_rows} "
            f"packet_extractions={ext_rows} pricing_lines={pl_rows} receipts={receipt_summary}"
        )
        ledger_finish(
            LEDGER_BATCH_TABLE,
            batch_run_id,
            feed=FEED_NAME,
            dataset=SOLICITATIONS_DATASET,
            dataset_uri=SOLICITATIONS_URI,
            status="success",
            rows_written=total_sol_rows,
            indices_built=sol_idxs,
            watermark=wm_full,
        )
        # Also record companion dataset completions in ops.sled_batch_runs so data_source_registry sees each dataset
        for ds_name, ds_uri, ds_rows, ds_idxs in (
            (PORTALS_DATASET, PORTALS_URI, portal_rows, portal_idxs),
            (PAY_ITEMS_DATASET, PAY_ITEMS_URI, pay_rows, pay_idxs),
            (BIDDERS_DATASET, BIDDERS_URI, bidder_rows, bidder_idxs),
            (DOCS_DATASET, DOCS_URI, doc_rows, doc_idxs),
            (CONTRACTS_DATASET, CONTRACTS_URI, contract_rows, contract_idxs),
            (VENDOR_PROFILES_DATASET, VENDOR_PROFILES_URI, vendor_rows, vendor_idxs),
            (OPPORTUNITY_INTEL_DATASET, OPPORTUNITY_INTEL_URI, opp_rows, opp_idxs),
            (PACKET_EXTRACTIONS_DATASET, PACKET_EXTRACTIONS_URI, ext_rows, ext_idxs),
            (PRICING_LINES_DATASET, PRICING_LINES_URI, pl_rows, pl_idxs),
        ):
            sub_id = ledger_start(LEDGER_BATCH_TABLE, FEED_NAME, ds_name, ds_uri)
            ledger_finish(
                LEDGER_BATCH_TABLE,
                sub_id,
                feed=FEED_NAME,
                dataset=ds_name,
                dataset_uri=ds_uri,
                status="success",
                rows_written=ds_rows,
                indices_built=ds_idxs,
                watermark=wm_full,
            )

        status = "success"
        return {
            "status": "success",
            "feed": FEED_NAME,
            "rows": total_sol_rows,
            "datasets": {
                PORTALS_DATASET: portal_rows,
                SOLICITATIONS_DATASET: total_sol_rows,
                PAY_ITEMS_DATASET: pay_rows,
                BIDDERS_DATASET: bidder_rows,
                DOCS_DATASET: doc_rows,
                CONTRACTS_DATASET: contract_rows,
                VENDOR_PROFILES_DATASET: vendor_rows,
                OPPORTUNITY_INTEL_DATASET: opp_rows,
                PACKET_EXTRACTIONS_DATASET: ext_rows,
                PRICING_LINES_DATASET: pl_rows,
            },
            "vendor_graph_metrics": vendor_metrics,
            "opportunity_intel_metrics": opp_metrics,
            "proposal_prep_metrics": prep_metrics,
            "receipt_summary": receipt_summary,
        }
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_BATCH_TABLE,
            batch_run_id,
            feed=FEED_NAME,
            dataset=SOLICITATIONS_DATASET,
            dataset_uri=SOLICITATIONS_URI,
            status="error",
            rows_written=0,
            indices_built=[],
            watermark=wm,
            error=err_msg,
        )
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(
            trigger_callback_url,
            {
                "status": status,
                "feed": FEED_NAME,
                "rows": total_sol_rows,
                "error": err_msg,
            },
        )


@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    max_containers=1,
    timeout=7200,
    retries=0,
)
def ingest_sled_procurement_all(
    trigger_callback_url: str | None = None,
    trigger_run_id: str | None = None,
    run_discovery: bool = False,
) -> dict[str, Any]:
    """Primary daily Modal entrypoint dispatched via universal-dispatcher."""
    return execute_phase1_ingest(
        run_discovery=run_discovery,
        trigger_run_id=trigger_run_id,
        trigger_callback_url=trigger_callback_url,
    )


@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    max_containers=1,
    timeout=2400,
    retries=0,
)
def build_sled_vendor_profiles(
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Standalone/on-demand Phase 7 cross-spine vendor & prospect graph builder (`sled_vendor_profiles`)."""
    ensure_sled_ledgers()
    run_id = ledger_start(LEDGER_BATCH_TABLE, FEED_NAME, VENDOR_PROFILES_DATASET, VENDOR_PROFILES_URI)
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0
    try:
        rows, idxs, metrics = materialize_sled_vendor_profiles()
        ledger_finish(
            LEDGER_BATCH_TABLE,
            run_id,
            feed=FEED_NAME,
            dataset=VENDOR_PROFILES_DATASET,
            dataset_uri=VENDOR_PROFILES_URI,
            status="success",
            rows_written=rows,
            indices_built=idxs,
            watermark=f"{wm} vendors={rows} metrics={metrics}",
        )
        status = "success"
        return {
            "status": "success",
            "feed": FEED_NAME,
            "dataset": VENDOR_PROFILES_DATASET,
            "rows": rows,
            "indices": idxs,
            "metrics": metrics,
        }
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_BATCH_TABLE,
            run_id,
            feed=FEED_NAME,
            dataset=VENDOR_PROFILES_DATASET,
            dataset_uri=VENDOR_PROFILES_URI,
            status="error",
            rows_written=0,
            indices_built=[],
            watermark=wm,
            error=err_msg,
        )
        raise
    finally:
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": VENDOR_PROFILES_DATASET, "rows": rows, "error": err_msg},
        )


@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    max_containers=1,
    timeout=1800,
    retries=0,
)
def build_sled_opportunity_intelligence(
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Standalone/on-demand Phase 8 opportunity valuation, bidder-density & winnability mart builder."""
    ensure_sled_ledgers()
    run_id = ledger_start(LEDGER_BATCH_TABLE, FEED_NAME, OPPORTUNITY_INTEL_DATASET, OPPORTUNITY_INTEL_URI)
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0
    try:
        rows, idxs, metrics = materialize_sled_opportunity_intelligence()
        ledger_finish(
            LEDGER_BATCH_TABLE,
            run_id,
            feed=FEED_NAME,
            dataset=OPPORTUNITY_INTEL_DATASET,
            dataset_uri=OPPORTUNITY_INTEL_URI,
            status="success",
            rows_written=rows,
            indices_built=idxs,
            watermark=f"{wm} opps={rows} metrics={metrics}",
        )
        status = "success"
        return {
            "status": "success",
            "feed": FEED_NAME,
            "dataset": OPPORTUNITY_INTEL_DATASET,
            "rows": rows,
            "indices": idxs,
            "metrics": metrics,
        }
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_BATCH_TABLE,
            run_id,
            feed=FEED_NAME,
            dataset=OPPORTUNITY_INTEL_DATASET,
            dataset_uri=OPPORTUNITY_INTEL_URI,
            status="error",
            rows_written=0,
            indices_built=[],
            watermark=wm,
            error=err_msg,
        )
        raise
    finally:
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": OPPORTUNITY_INTEL_DATASET, "rows": rows, "error": err_msg},
        )


@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    max_containers=1,
    timeout=3600,
    retries=0,
)
def build_sled_proposal_extractions(
    trigger_callback_url: str | None = None,
    force_refresh: bool = False,
    max_binary_docs: int = 2500,
    max_html_packets: int = 650,
) -> dict[str, Any]:
    """Standalone/on-demand Bid-Desk Proposal Prep structured RFP/DOCX/ZIP & pricing-sheet extractor."""
    ensure_sled_ledgers()
    ext_run_id = ledger_start(LEDGER_BATCH_TABLE, FEED_NAME, PACKET_EXTRACTIONS_DATASET, PACKET_EXTRACTIONS_URI)
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    ext_rows = 0
    pl_rows = 0
    try:
        ext_rows, ext_idxs, pl_rows, pl_idxs, metrics = materialize_sled_proposal_extractions(
            force_refresh=force_refresh,
            max_binary_docs=max_binary_docs,
            max_html_packets=max_html_packets,
        )
        wm_msg = f"{wm} packet_extractions={ext_rows} pricing_lines={pl_rows} metrics={metrics}"
        ledger_finish(
            LEDGER_BATCH_TABLE,
            ext_run_id,
            feed=FEED_NAME,
            dataset=PACKET_EXTRACTIONS_DATASET,
            dataset_uri=PACKET_EXTRACTIONS_URI,
            status="success",
            rows_written=ext_rows,
            indices_built=ext_idxs,
            watermark=wm_msg,
        )
        pl_run_id = ledger_start(LEDGER_BATCH_TABLE, FEED_NAME, PRICING_LINES_DATASET, PRICING_LINES_URI)
        ledger_finish(
            LEDGER_BATCH_TABLE,
            pl_run_id,
            feed=FEED_NAME,
            dataset=PRICING_LINES_DATASET,
            dataset_uri=PRICING_LINES_URI,
            status="success",
            rows_written=pl_rows,
            indices_built=pl_idxs,
            watermark=wm_msg,
        )
        status = "success"
        return {
            "status": "success",
            "feed": FEED_NAME,
            "datasets": {
                PACKET_EXTRACTIONS_DATASET: ext_rows,
                PRICING_LINES_DATASET: pl_rows,
            },
            "indices": {
                PACKET_EXTRACTIONS_DATASET: ext_idxs,
                PRICING_LINES_DATASET: pl_idxs,
            },
            "metrics": metrics,
        }
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_BATCH_TABLE,
            ext_run_id,
            feed=FEED_NAME,
            dataset=PACKET_EXTRACTIONS_DATASET,
            dataset_uri=PACKET_EXTRACTIONS_URI,
            status="error",
            rows_written=0,
            indices_built=[],
            watermark=wm,
            error=err_msg,
        )
        raise
    finally:
        post_trigger_callback(
            trigger_callback_url,
            {
                "status": status,
                "feed": PACKET_EXTRACTIONS_DATASET,
                "rows": ext_rows,
                "pricing_lines": pl_rows,
                "error": err_msg,
            },
        )


@app.function(
    secrets=MODAL_SECRETS,
    cpu=2,
    memory=4096,
    max_containers=1,
    timeout=1800,
    retries=0,
)
def refresh_sled_portal_discovery(
    trigger_callback_url: str | None = None,
    max_bonfire_verify: int = 250,
) -> dict[str, Any]:
    """Weekly/on-demand portal discovery worker refreshing ops.sled_sources and sled_agency_portals."""
    status = "error"
    err_msg: str | None = None
    rows = 0
    try:
        ensure_sled_ledgers()
        summary = run_portal_discovery(verify_bonfire=True, max_bonfire_verify=max_bonfire_verify)
        rows, idxs = mirror_sources_to_r2_lance()
        status = "success"
        return {"status": "success", "feed": PORTALS_DATASET, "rows": rows, "indices": idxs, "discovery": summary}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": PORTALS_DATASET, "rows": rows, "error": err_msg},
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="SLED & State DOT Phase 1 Ingest")
    parser.add_argument("--discover-only", action="store_true", help="Only run portal discovery & mirror")
    parser.add_argument("--skip-discovery", action="store_true", help="Skip discovery if ops.sled_sources is populated")
    parser.add_argument("--max-socrata-rows", type=int, default=25000)
    args = parser.parse_args()

    if args.discover_only:
        res = run_portal_discovery(verify_bonfire=True)
        rows, idxs = mirror_sources_to_r2_lance()
        print(json.dumps({"discovery": res, "portals_rows": rows, "indices": idxs}, indent=2))
        return

    out = execute_phase1_ingest(
        run_discovery=not args.skip_discovery,
        max_socrata_rows_per_view=args.max_socrata_rows,
    )
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
