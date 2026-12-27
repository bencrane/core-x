"""Empirical Procurement Niche-Economics & Competition Substrate (Federal + SLED).

Modal app: `govcon-niche-economics`

Materializes three zero-opinion, purely empirical R2 Lance v2.1 analytical marts under
`s3://data-sink/active/` with no qualitative scores or subjective weights:

  1. `govcon_federal_combo_economics` (`naics_code x psc_code`, FY2022-FY2026 committed awards)
  2. `govcon_federal_naics_economics` (`naics_code` 6-digit grain, computed directly from award
     grain so medians/percentiles/CR4 are exact, never averaged across sub-combos)
  3. `govcon_sled_niche_economics`    (`slice_type x broad_sector x dimension_value` across
     `sector_national`, `sector_x_jurisdiction`, and `sector_x_state` over all 10 SLED marts)

Every column is an auditable empirical count, share, percentile, concentration ratio, or
official national-accounts cost/operating-surplus ratio (BEA TVA113/TGO105 + BEA/BLS KLEMS +
Census SUSB 6-digit payroll/receipts x BLS ECEC fringe burden).
"""

from __future__ import annotations

import json
import os
import shutil
import tempfile
from typing import Any

import modal

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    utc_watermark,
)

FED_COMBO_DATASET = "govcon_federal_combo_economics"
FED_NAICS_DATASET = "govcon_federal_naics_economics"
SLED_NICHE_DATASET = "govcon_sled_niche_economics"

FED_COMBO_URI = ACTIVE_BASE + FED_COMBO_DATASET + "/"
FED_NAICS_URI = ACTIVE_BASE + FED_NAICS_DATASET + "/"
SLED_NICHE_URI = ACTIVE_BASE + SLED_NICHE_DATASET + "/"

LEDGER_TABLE = "govcon_economics_runs"
FEED_NAME = "govcon_niche_economics"

FED_COMBO_BTREE_COLS = ["combo_key", "naics_code", "psc_code", "bea_summary_code"]
FED_COMBO_BITMAP_COLS = [
    "naics_sector_2d",
    "psc_category_1c",
    "is_trade_margin_basis",
    "equipment_in_scope",
    "primary_equipment_bucket",
]

FED_NAICS_BTREE_COLS = ["naics_code", "bea_summary_code"]
FED_NAICS_BITMAP_COLS = ["naics_sector_2d", "is_trade_margin_basis"]

SLED_NICHE_BTREE_COLS = ["slice_uid", "dimension_value"]
SLED_NICHE_BITMAP_COLS = ["slice_type", "broad_sector"]

FPDS_TXN_COLS = [
    "contract_award_unique_key",
    "recipient_uei",
    "action_date",
    "action_type_code",
    "federal_action_obligation",
    "naics_code",
    "product_or_service_code",
    "parent_award_id_piid",
    "award_type_code",
    "idv_type_code",
    "extent_competed",
    "solicitation_procedures",
    "number_of_offers_received",
    "commercial_item_acquisition_procedures_code",
    "type_of_set_aside_code",
    "type_of_contract_pricing_code",
    "contract_financing",
    "labor_standards_code",
    "construction_wage_rate_requirements_code",
    "contracting_officers_determination_of_business_size",
]

image = build_ingest_image(local_packages=("pipelines.govcon_economics",))
app = modal.App("govcon-niche-economics", image=image)


def _register_lance(
    con,
    view_name: str,
    dataset_name: str,
    *,
    so: dict[str, str],
    columns: list[str] | None = None,
    filter_expr: str | None = None,
    batch_size: int = 262_144,
    materialize_temp: bool = True,
) -> None:
    import lance

    ds = lance.dataset(f"{ACTIVE_BASE}{dataset_name}/", storage_options=so)
    scanner_kwargs: dict[str, Any] = {"batch_size": batch_size}
    if columns is not None:
        scanner_kwargs["columns"] = columns
    if filter_expr is not None:
        scanner_kwargs["filter"] = filter_expr

    if materialize_temp:
        rdr_name = f"_{view_name}_rdr"
        con.register(rdr_name, ds.scanner(**scanner_kwargs).to_reader())
        con.execute(f"CREATE OR REPLACE TEMP TABLE {view_name} AS SELECT * FROM {rdr_name}")
        con.unregister(rdr_name)
    else:
        con.register(view_name, ds.scanner(**scanner_kwargs).to_reader())


def _build_cost_and_margin_reference(con, so: dict[str, str]) -> None:
    """Build 1-row-per-NAICS6 objective cost-structure & operating-surplus lookup from
    BEA TVA113/TGO105 (`bea_industry_value_added`), BEA/BLS KLEMS (`bea_bls_klems`),
    Census SUSB 6-digit receipts/payroll (`census_susb_naics_payroll_receipts`), and
    SUSB x BLS ECEC loaded labor share (`naics_labor_share`).
    """
    _register_lance(con, "iva_raw", "bea_industry_value_added", so=so)
    _register_lance(con, "klems_raw", "bea_bls_klems", so=so)
    _register_lance(con, "conc_raw", "bea_naics_concordance", so=so)
    _register_lance(con, "nls_raw", "naics_labor_share", so=so)
    _register_lance(con, "susb_raw", "census_susb_naics_payroll_receipts", so=so)
    _register_lance(con, "naics_ref_raw", "naics_reference", so=so)
    _register_lance(con, "psc_ref_raw", "psc_reference", so=so)
    _register_lance(con, "deliv_raw", "naics_psc_deliverable", so=so)
    _register_lance(con, "equip_raw", "naics_psc_equipment_needs", so=so)
    _register_lance(
        con,
        "ent_beh_raw",
        "gtm_entity_behavior_rollup",
        so=so,
        columns=["uei", "first_action_date", "prime_award_ct_lifetime", "sub_ct_lifetime"],
    )
    _register_lance(
        con,
        "sam_ent_raw",
        "gtm_sam_entities",
        so=so,
        columns=["uei", "primary_naics", "sam_is_active", "is_prime_recipient", "is_subawardee", "in_dsbs"],
    )

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE ref_naics_titles AS
        SELECT naics_code, naics_title
        FROM naics_ref_raw
        WHERE naics_code IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY naics_code ORDER BY source_vintage DESC NULLS LAST) = 1;

        CREATE OR REPLACE TEMP TABLE ref_psc_titles AS
        SELECT psc_code, psc_name
        FROM psc_ref_raw
        WHERE psc_code IS NOT NULL
        QUALIFY row_number() OVER (
            PARTITION BY psc_code
            ORDER BY COALESCE(is_active, false) DESC, source_vintage DESC NULLS LAST
        ) = 1;

        CREATE OR REPLACE TEMP TABLE ref_deliverable AS
        SELECT naics_code, psc_code, what_was_done, work_type, regime
        FROM deliv_raw
        WHERE naics_code IS NOT NULL AND psc_code IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY naics_code, psc_code ORDER BY source_vintage DESC NULLS LAST) = 1;

        CREATE OR REPLACE TEMP TABLE ref_equipment AS
        SELECT naics_code, psc_code, COALESCE(in_scope, false) AS equipment_in_scope, primary_bucket AS primary_equipment_bucket
        FROM equip_raw
        WHERE naics_code IS NOT NULL AND psc_code IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY naics_code, psc_code ORDER BY landed_at DESC NULLS LAST) = 1;

        -- Official 2024 BEA GDP-by-Industry Operating Surplus & Value-Added shares of Gross Output
        CREATE OR REPLACE TEMP TABLE ref_bea_iva AS
        WITH go AS (
            SELECT industry_name, AVG(value) AS gross_output_musd
            FROM iva_raw
            WHERE year = 2024
              AND component = 'gross_output'
              AND industry_name NOT IN ('General government', 'Government enterprises', 'Government', 'Federal', 'State and local')
            GROUP BY 1
        ),
        gos AS (
            SELECT industry_name, AVG(value) AS gos_musd
            FROM iva_raw
            WHERE year = 2024
              AND component = 'gross_operating_surplus'
              AND industry_name NOT IN ('General government', 'Government enterprises', 'Government', 'Federal', 'State and local')
            GROUP BY 1
        ),
        va AS (
            SELECT industry_name, AVG(value) AS va_musd
            FROM iva_raw
            WHERE year = 2024
              AND component = 'value_added'
              AND industry_name NOT IN ('General government', 'Government enterprises', 'Government', 'Federal', 'State and local')
            GROUP BY 1
        ),
        emp AS (
            SELECT industry_name, AVG(value) AS emp_musd
            FROM iva_raw
            WHERE year = 2024
              AND component = 'compensation_of_employees'
              AND industry_name NOT IN ('General government', 'Government enterprises', 'Government', 'Federal', 'State and local')
            GROUP BY 1
        )
        SELECT
            go.industry_name,
            ROUND(gos.gos_musd / NULLIF(go.gross_output_musd, 0) * 100.0, 2) AS bea_gos_margin_pct,
            ROUND(va.va_musd / NULLIF(go.gross_output_musd, 0) * 100.0, 2)   AS bea_value_added_pct,
            ROUND(emp.emp_musd / NULLIF(go.gross_output_musd, 0) * 100.0, 2) AS bea_emp_comp_pct
        FROM go
        LEFT JOIN gos USING (industry_name)
        LEFT JOIN va  USING (industry_name)
        LEFT JOIN emp USING (industry_name);

        -- 2024 BEA/BLS KLEMS Input Cost Decomposition (Materials, Purchased Services, Energy, College Labor)
        CREATE OR REPLACE TEMP TABLE ref_klems AS
        WITH p AS (
            SELECT
                production_code,
                ANY_VALUE(industry_desc) AS industry_desc,
                MAX(CASE WHEN sheet = 'Gross Output' THEN value_num END) AS go_val,
                MAX(CASE WHEN sheet = 'Value Added' THEN value_num END) AS va_val,
                COALESCE(MAX(CASE WHEN sheet = 'Labor_Col Compensation' THEN value_num END), 0.0) AS col_lab,
                COALESCE(MAX(CASE WHEN sheet = 'Labor_NoCol Compensation' THEN value_num END), 0.0) AS nocol_lab,
                COALESCE(MAX(CASE WHEN sheet = 'Capital_IT Compensation' THEN value_num END), 0.0)
                  + COALESCE(MAX(CASE WHEN sheet = 'Capital_Software Compensation' THEN value_num END), 0.0)
                  + COALESCE(MAX(CASE WHEN sheet = 'Capital_R&D Compensation' THEN value_num END), 0.0)
                  + COALESCE(MAX(CASE WHEN sheet = 'Capital_Art Compensation' THEN value_num END), 0.0)
                  + COALESCE(MAX(CASE WHEN sheet = 'Capital_Other Compensation' THEN value_num END), 0.0) AS cap_gos,
                MAX(CASE WHEN sheet = 'Materials Compensation' THEN value_num END) AS mat_val,
                MAX(CASE WHEN sheet = 'Service Compensation' THEN value_num END) AS svc_val,
                MAX(CASE WHEN sheet = 'Energy Compensation' THEN value_num END) AS eng_val
            FROM klems_raw
            WHERE year = 2024 AND production_code IS NOT NULL
            GROUP BY 1
        )
        SELECT
            production_code,
            industry_desc,
            ROUND(cap_gos / NULLIF(go_val, 0) * 100.0, 2) AS klems_capital_gos_pct,
            ROUND(va_val / NULLIF(go_val, 0) * 100.0, 2)  AS klems_va_pct,
            ROUND((col_lab + nocol_lab) / NULLIF(go_val, 0) * 100.0, 2) AS klems_labor_pct,
            ROUND(col_lab / NULLIF(col_lab + nocol_lab, 0) * 100.0, 2)  AS klems_college_share_of_labor_pct,
            ROUND(mat_val / NULLIF(go_val, 0) * 100.0, 2) AS klems_materials_pct,
            ROUND(svc_val / NULLIF(go_val, 0) * 100.0, 2) AS klems_purchased_services_pct,
            ROUND(eng_val / NULLIF(go_val, 0) * 100.0, 2) AS klems_energy_pct
        FROM p
        WHERE go_val > 0;

        -- Concordance map from NAICS prefix (6, 4, 3, 2 digits) -> (bea_summary_code, bea_summary_desc)
        CREATE OR REPLACE TEMP TABLE ref_conc_dedup AS
        SELECT
            naics_code_clean AS prefix,
            ANY_VALUE(bea_summary_code) AS bea_summary_code,
            ANY_VALUE(bea_summary_desc) AS bea_summary_desc
        FROM conc_raw
        WHERE naics_code_clean IS NOT NULL AND bea_summary_code IS NOT NULL
        GROUP BY 1
        UNION ALL
        SELECT * FROM (
            VALUES
                ('5132', '511', 'Publishing industries, except internet (includes software)'),
                ('5131', '511', 'Publishing industries, except internet (includes software)'),
                ('5171', '513', 'Broadcasting and telecommunications'),
                ('5178', '513', 'Broadcasting and telecommunications')
        ) AS naics2022_map(prefix, bea_summary_code, bea_summary_desc);

        CREATE OR REPLACE TEMP TABLE ref_nls AS
        SELECT
            naics_code,
            naics_description,
            ROUND(payroll_share * 100.0, 2) AS susb_payroll_pct_of_receipts,
            ROUND(burden_multiplier, 4) AS ecec_burden_multiplier,
            ROUND(loaded_labor_share * 100.0, 2) AS susb_ecec_loaded_labor_pct,
            bea_summary_code,
            bea_summary_desc
        FROM nls_raw
        WHERE naics_code IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY naics_code ORDER BY payroll_share_level DESC NULLS LAST) = 1;

        CREATE OR REPLACE TEMP TABLE ref_susb_6d AS
        SELECT
            naics AS naics_code,
            CAST(firms AS BIGINT) AS susb_us_employer_firms,
            CAST(receipts_k AS DOUBLE) * 1000.0 AS susb_us_industry_receipts_usd
        FROM susb_raw
        WHERE naics_level = 6 AND size_class LIKE '01%' AND naics IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY naics ORDER BY ref_year DESC NULLS LAST) = 1;

        -- SAM addressable client supply pool per 6-digit primary NAICS
        CREATE OR REPLACE TEMP TABLE ref_sam_pool AS
        SELECT
            primary_naics AS naics_code,
            COUNT(*) FILTER (WHERE COALESCE(sam_is_active, false)) AS active_sam_registrants,
            COUNT(*) FILTER (
                WHERE COALESCE(sam_is_active, false)
                  AND NOT COALESCE(is_prime_recipient, false)
            ) AS active_sam_never_primed_registrants,
            COUNT(*) FILTER (
                WHERE COALESCE(sam_is_active, false)
                  AND COALESCE(is_subawardee, false)
                  AND NOT COALESCE(is_prime_recipient, false)
            ) AS active_sam_sub_only_registrants,
            COUNT(*) FILTER (WHERE COALESCE(sam_is_active, false) AND COALESCE(in_dsbs, false)) AS active_sam_dsbs_small_registrants
        FROM sam_ent_raw
        WHERE primary_naics IS NOT NULL AND TRIM(primary_naics) <> ''
        GROUP BY 1;

        CREATE OR REPLACE TEMP TABLE ref_uei_first_win AS
        SELECT uei, first_action_date
        FROM ent_beh_raw
        WHERE uei IS NOT NULL;
        """
    )


def _build_federal_award_spine(con, so: dict[str, str]) -> int:
    """Stream FY2022-FY2026 `usaspending_fpds_canonical_txn` into an award-grain fact table
    classifying every committed award into a mutually exclusive 3-way access partition:
      1. `open_standalone`       (standalone, competed, not `MAFO`/`SSS`)
      2. `closed_vehicle_order`  (task/delivery/BPA order under IDV or `MAFO`)
      3. `sole_source_noncomp`   (standalone non-competed / sole-source)
    """
    _register_lance(
        con,
        "fpds_recent_stream",
        "usaspending_fpds_canonical_txn",
        so=so,
        columns=FPDS_TXN_COLS,
        filter_expr="action_date >= date '2021-10-01'",
        batch_size=262_144,
        materialize_temp=False,
    )

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE fed_awards_raw AS
        SELECT
            contract_award_unique_key AS award_key,
            arg_max(recipient_uei, action_date) AS uei,
            arg_min(NULLIF(TRIM(naics_code), ''), action_date) AS naics_code,
            arg_min(NULLIF(TRIM(product_or_service_code), ''), action_date) AS psc_code,
            MIN(action_date) AS min_action_date_fy22_26,
            MAX(action_date) AS max_action_date_fy22_26,
            SUM(COALESCE(federal_action_obligation, 0.0)) AS obligated_usd,
            MAX(
                CASE
                    WHEN parent_award_id_piid IS NOT NULL AND TRIM(parent_award_id_piid) <> '' THEN 1
                    WHEN award_type_code IN ('A', 'C') THEN 1
                    ELSE 0
                END
            ) AS has_parent_vehicle,
            MAX(
                CASE
                    WHEN contract_award_unique_key LIKE 'CONT_IDV_%' THEN 1
                    WHEN idv_type_code IS NOT NULL AND TRIM(idv_type_code) <> '' AND (award_type_code IS NULL OR TRIM(award_type_code) = '') THEN 1
                    ELSE 0
                END
            ) AS is_idv_master,
            UPPER(TRIM(COALESCE(arg_min(NULLIF(TRIM(extent_competed), ''), action_date), ''))) AS extent_competed_init,
            UPPER(TRIM(COALESCE(arg_min(NULLIF(TRIM(solicitation_procedures), ''), action_date), ''))) AS solic_proc_init,
            arg_min(
                CASE
                    WHEN number_of_offers_received BETWEEN 1 AND 998 THEN CAST(number_of_offers_received AS INTEGER)
                    ELSE NULL
                END,
                action_date
            ) AS offers_valid,
            MAX(CASE WHEN number_of_offers_received >= 999 THEN 1 ELSE 0 END) AS has_999_sentinel,
            UPPER(TRIM(COALESCE(arg_min(NULLIF(TRIM(commercial_item_acquisition_procedures_code), ''), action_date), ''))) AS far12_code,
            UPPER(TRIM(COALESCE(arg_min(NULLIF(TRIM(type_of_set_aside_code), ''), action_date), ''))) AS set_aside_code,
            UPPER(TRIM(COALESCE(arg_max(NULLIF(TRIM(type_of_contract_pricing_code), ''), action_date), ''))) AS pricing_code,
            UPPER(TRIM(COALESCE(arg_max(NULLIF(TRIM(contract_financing), ''), action_date), ''))) AS financing_code,
            MAX(CASE WHEN UPPER(TRIM(COALESCE(labor_standards_code, ''))) IN ('Y', 'YES') THEN 1 ELSE 0 END) AS is_sca_wage_floor,
            MAX(CASE WHEN UPPER(TRIM(COALESCE(construction_wage_rate_requirements_code, ''))) IN ('Y', 'YES') THEN 1 ELSE 0 END) AS is_dba_wage_floor,
            UPPER(TRIM(COALESCE(arg_max(NULLIF(TRIM(contracting_officers_determination_of_business_size), ''), action_date), ''))) AS biz_size_code
        FROM fpds_recent_stream
        WHERE contract_award_unique_key IS NOT NULL
        GROUP BY 1
        """
    )
    con.unregister("fpds_recent_stream")

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE fed_awards_classified AS
        WITH base AS (
            SELECT
                a.*,
                f.first_action_date AS uei_first_ever_action_date,
                CASE
                    WHEN a.has_parent_vehicle = 1
                      OR a.solic_proc_init IN ('MAFO', 'SUBJECT TO MULTIPLE AWARD FAIR OPPORTUNITY')
                        THEN 'closed_vehicle_order'
                    WHEN a.extent_competed_init IN (
                            'A', 'D', 'F', 'CDO', 'E',
                            'FULL AND OPEN COMPETITION',
                            'FULL AND OPEN COMPETITION AFTER EXCLUSION OF SOURCES',
                            'COMPETED UNDER SAP',
                            'COMPETITIVE DELIVERY ORDER',
                            'FOLLOW ON TO COMPETED ACTION'
                         )
                     AND a.solic_proc_init NOT IN ('SSS', 'ONLY ONE SOURCE', 'MAFO', 'SUBJECT TO MULTIPLE AWARD FAIR OPPORTUNITY')
                        THEN 'open_standalone'
                    ELSE 'sole_source_noncomp'
                END AS access_lane
            FROM fed_awards_raw a
            LEFT JOIN ref_uei_first_win f ON f.uei = a.uei
            WHERE a.is_idv_master = 0
              AND a.obligated_usd > 0.0
              AND a.naics_code IS NOT NULL
        )
        SELECT
            *,
            (set_aside_code NOT IN ('', 'NONE', 'NA', 'N/A')) AS is_set_aside,
            (solic_proc_init IN ('NP', 'NEGOTIATED PROPOSAL/QUOTE', 'AE', 'ARCHITECT-ENGINEER FAR 6.102', 'TS', 'TWO STEP')) AS is_negotiated_rfp,
            (solic_proc_init IN ('SB', 'SEALED BID')) AS is_sealed_bid_ifb,
            (solic_proc_init IN ('SP1', 'SIMPLIFIED ACQUISITION')) AS is_sap_simplified,
            (far12_code = 'A') AS is_far12_commercial,
            (pricing_code IN ('A', 'B', 'J', 'K', 'L', 'M') AND financing_code IN ('', 'Z', 'NA', 'NOT APPLICABLE')) AS is_ffp_unfinanced,
            (pricing_code IN ('R', 'S', 'T', 'U', 'V', 'Y', 'Z')) AS is_tm_or_cost_reimb,
            (biz_size_code IN ('S', 'SMALL BUSINESS')) AS is_small_determined,
            (
                min_action_date_fy22_26 >= DATE '2023-10-01'
                AND uei_first_ever_action_date IS NOT NULL
                AND uei_first_ever_action_date >= DATE '2023-10-01'
            ) AS is_fy24_26_new_entrant_win,
            (min_action_date_fy22_26 >= DATE '2023-10-01') AS is_fy24_26_cohort_award
        FROM base;
        DROP TABLE fed_awards_raw;
        """
    )

    n_awards = con.execute("SELECT COUNT(*) FROM fed_awards_classified").fetchone()[0]
    print(f"[govcon_econ] classified {n_awards:,} positive-obligation committed FY22-FY26 awards", flush=True)
    return int(n_awards)


def _federal_rollup_sql(group_mode: str) -> str:
    """Generate zero-opinion empirical aggregation SQL for either `combo` (`naics_code, psc_code`)
    or `naics` (`naics_code`) directly from `fed_awards_classified` (never averaging medians)."""
    if group_mode == "combo":
        grp_cols = "naics_code, psc_code"
        join_key_pred = "r.naics_code = m.naics_code AND r.psc_code = m.psc_code"
        min_committed_awards = 5
    else:
        grp_cols = "naics_code"
        join_key_pred = "r.naics_code = m.naics_code"
        min_committed_awards = 5

    select_identity = (
        """
        m.naics_code || ':' || m.psc_code                    AS combo_key,
        m.naics_code                                         AS naics_code,
        SUBSTR(m.naics_code, 1, 2)                           AS naics_sector_2d,
        nt.naics_title                                       AS naics_title,
        m.psc_code                                           AS psc_code,
        SUBSTR(m.psc_code, 1, 1)                             AS psc_category_1c,
        pt.psc_name                                          AS psc_name,
        dl.what_was_done                                     AS deliverable_summary,
        dl.work_type                                         AS deliverable_work_type,
        COALESCE(eq.equipment_in_scope, false)               AS equipment_in_scope,
        eq.primary_equipment_bucket                          AS primary_equipment_bucket,
        """
        if group_mode == "combo"
        else """
        m.naics_code                                         AS naics_code,
        SUBSTR(m.naics_code, 1, 2)                           AS naics_sector_2d,
        COALESCE(nt.naics_title, nls.naics_description)      AS naics_title,
        """
    )

    extra_joins = (
        """
        LEFT JOIN ref_psc_titles pt  ON pt.psc_code = m.psc_code
        LEFT JOIN ref_deliverable dl ON dl.naics_code = m.naics_code AND dl.psc_code = m.psc_code
        LEFT JOIN ref_equipment eq   ON eq.naics_code = m.naics_code AND eq.psc_code = m.psc_code
        """
        if group_mode == "combo"
        else ""
    )

    where_psc = "WHERE psc_code IS NOT NULL" if group_mode == "combo" else ""

    return f"""
    WITH metrics AS (
        SELECT
            {grp_cols},
            CAST(COUNT(*) AS BIGINT)                                                                AS committed_awards_fy22_26,
            ROUND(SUM(obligated_usd), 2)                                                            AS committed_obligated_fy22_26_usd,

            -- 3-way mutually exclusive access topology
            CAST(COUNT(*) FILTER (WHERE access_lane = 'open_standalone') AS BIGINT)                 AS open_standalone_awards,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE access_lane = 'open_standalone'), 0.0), 2) AS open_standalone_obligated_usd,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE access_lane = 'open_standalone'), 0.0)
                  / NULLIF(SUM(obligated_usd), 0.0) * 100.0, 2)                                     AS open_standalone_dollar_pct,

            CAST(COUNT(*) FILTER (WHERE access_lane = 'closed_vehicle_order') AS BIGINT)            AS closed_vehicle_order_awards,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE access_lane = 'closed_vehicle_order'), 0.0), 2) AS closed_vehicle_order_obligated_usd,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE access_lane = 'closed_vehicle_order'), 0.0)
                  / NULLIF(SUM(obligated_usd), 0.0) * 100.0, 2)                                     AS closed_vehicle_dollar_pct,

            CAST(COUNT(*) FILTER (WHERE access_lane = 'sole_source_noncomp') AS BIGINT)             AS sole_source_awards,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE access_lane = 'sole_source_noncomp'), 0.0), 2) AS sole_source_obligated_usd,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE access_lane = 'sole_source_noncomp'), 0.0)
                  / NULLIF(SUM(obligated_usd), 0.0) * 100.0, 2)                                     AS sole_source_dollar_pct,

            -- Open standalone procurement procedures & FAR 12 commercial access (awards >= $25K)
            CAST(COUNT(*) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0) AS BIGINT) AS open_25k_plus_awards,
            ROUND(AVG(is_set_aside::INT) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0) * 100.0, 2) AS open_set_aside_award_pct,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE access_lane = 'open_standalone' AND is_set_aside), 0.0)
                  / NULLIF(SUM(obligated_usd) FILTER (WHERE access_lane = 'open_standalone'), 0.0) * 100.0, 2) AS open_set_aside_dollar_pct,
            ROUND(AVG(is_negotiated_rfp::INT) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0) * 100.0, 2) AS open_negotiated_rfp_pct,
            ROUND(AVG(is_sealed_bid_ifb::INT) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0) * 100.0, 2) AS open_sealed_bid_ifb_pct,
            ROUND(AVG(is_sap_simplified::INT) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0) * 100.0, 2) AS open_sap_simplified_pct,
            ROUND(AVG(is_far12_commercial::INT) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0) * 100.0, 2) AS open_far12_commercial_pct,

            -- Empirical bidder density on open standalone awards >= $25K
            CAST(COUNT(offers_valid) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0) AS BIGINT) AS n_open_25k_with_offers,
            ROUND(QUANTILE_CONT(offers_valid, 0.25) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0), 2) AS open_25k_offers_p25,
            ROUND(MEDIAN(offers_valid) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0), 2) AS open_25k_offers_p50,
            ROUND(QUANTILE_CONT(offers_valid, 0.75) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0), 2) AS open_25k_offers_p75,
            ROUND(AVG((offers_valid = 1)::INT) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0 AND offers_valid IS NOT NULL) * 100.0, 2) AS open_25k_single_offer_pct,
            ROUND(AVG((offers_valid <= 2)::INT) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0 AND offers_valid IS NOT NULL) * 100.0, 2) AS open_25k_1_to_2_offers_pct,
            ROUND(AVG((offers_valid >= 10)::INT) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0 AND offers_valid IS NOT NULL) * 100.0, 2) AS open_25k_10_plus_offers_pct,

            -- Empirical bidder density specifically in the $150K - $5M mid-market open standalone band
            CAST(COUNT(*) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd BETWEEN 150000.0 AND 5000000.0) AS BIGINT) AS midmarket_150k_5m_open_awards,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd BETWEEN 150000.0 AND 5000000.0), 0.0), 2) AS midmarket_150k_5m_open_obligated_usd,
            CAST(COUNT(offers_valid) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd BETWEEN 150000.0 AND 5000000.0) AS BIGINT) AS n_midmarket_with_offers,
            ROUND(QUANTILE_CONT(offers_valid, 0.25) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd BETWEEN 150000.0 AND 5000000.0), 2) AS midmarket_offers_p25,
            ROUND(MEDIAN(offers_valid) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd BETWEEN 150000.0 AND 5000000.0), 2) AS midmarket_offers_p50,
            ROUND(QUANTILE_CONT(offers_valid, 0.75) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd BETWEEN 150000.0 AND 5000000.0), 2) AS midmarket_offers_p75,
            ROUND(AVG((offers_valid = 1)::INT) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd BETWEEN 150000.0 AND 5000000.0 AND offers_valid IS NOT NULL) * 100.0, 2) AS midmarket_single_offer_pct,
            ROUND(AVG((offers_valid <= 2)::INT) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd BETWEEN 150000.0 AND 5000000.0 AND offers_valid IS NOT NULL) * 100.0, 2) AS midmarket_1_to_2_offers_pct,
            ROUND(AVG((offers_valid >= 10)::INT) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd BETWEEN 150000.0 AND 5000000.0 AND offers_valid IS NOT NULL) * 100.0, 2) AS midmarket_10_plus_offers_pct,

            -- Inside-IDV task-order bidder comparison (the closed-gate contrast)
            ROUND(MEDIAN(offers_valid) FILTER (WHERE access_lane = 'closed_vehicle_order' AND obligated_usd >= 25000.0), 2) AS closed_vehicle_offers_p50,

            -- Deal-size percentiles on open standalone contracts (both unfiltered micro share and >= $10K non-trivial awards)
            ROUND(AVG((obligated_usd < 25000.0)::INT) FILTER (WHERE access_lane = 'open_standalone') * 100.0, 2) AS open_micro_under_25k_award_pct,
            ROUND(QUANTILE_CONT(obligated_usd, 0.25) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 10000.0), 2) AS open_10k_plus_award_p25_usd,
            ROUND(MEDIAN(obligated_usd) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 10000.0), 2) AS open_10k_plus_award_p50_usd,
            ROUND(QUANTILE_CONT(obligated_usd, 0.75) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 10000.0), 2) AS open_10k_plus_award_p75_usd,
            ROUND(QUANTILE_CONT(obligated_usd, 0.90) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 10000.0), 2) AS open_10k_plus_award_p90_usd,

            -- Winner breadth, Small Business share & New-Entrant permeability (FY24-26 open standalone >= $25K)
            CAST(COUNT(DISTINCT uei) FILTER (WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0) AS BIGINT) AS distinct_open_25k_winners,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE access_lane = 'open_standalone' AND is_small_determined), 0.0)
                  / NULLIF(SUM(obligated_usd) FILTER (WHERE access_lane = 'open_standalone'), 0.0) * 100.0, 2) AS small_business_open_dollar_pct,
            ROUND(AVG(is_fy24_26_new_entrant_win::INT) FILTER (
                WHERE access_lane = 'open_standalone' AND obligated_usd >= 25000.0 AND is_fy24_26_cohort_award
            ) * 100.0, 2) AS fy24_26_new_entrant_open_award_pct,

            -- Pricing-structure cash risk & statutory wage-floor coverage across committed dollars
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE is_ffp_unfinanced), 0.0)
                  / NULLIF(SUM(obligated_usd), 0.0) * 100.0, 2) AS ffp_unfinanced_dollar_pct,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE is_tm_or_cost_reimb), 0.0)
                  / NULLIF(SUM(obligated_usd), 0.0) * 100.0, 2) AS tm_or_cost_reimb_dollar_pct,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE is_sca_wage_floor = 1), 0.0)
                  / NULLIF(SUM(obligated_usd), 0.0) * 100.0, 2) AS sca_service_wage_floor_dollar_pct,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE is_dba_wage_floor = 1), 0.0)
                  / NULLIF(SUM(obligated_usd), 0.0) * 100.0, 2) AS dba_construction_wage_floor_dollar_pct,
            ROUND(COALESCE(SUM(obligated_usd) FILTER (WHERE is_sca_wage_floor = 1 OR is_dba_wage_floor = 1), 0.0)
                  / NULLIF(SUM(obligated_usd), 0.0) * 100.0, 2) AS any_statutory_wage_floor_dollar_pct
        FROM fed_awards_classified
        {where_psc}
        GROUP BY {grp_cols}
        HAVING COUNT(*) >= {min_committed_awards}
    ),
    open_winner_totals AS (
        SELECT
            {grp_cols},
            uei,
            SUM(obligated_usd) AS uei_open_obl
        FROM fed_awards_classified
        WHERE access_lane = 'open_standalone'
          AND uei IS NOT NULL
          {"AND psc_code IS NOT NULL" if group_mode == "combo" else ""}
        GROUP BY {grp_cols}, uei
    ),
    open_ranked AS (
        SELECT
            {grp_cols},
            uei_open_obl,
            SUM(uei_open_obl) OVER (PARTITION BY {grp_cols}) AS grp_open_obl,
            ROW_NUMBER() OVER (PARTITION BY {grp_cols} ORDER BY uei_open_obl DESC) AS rnk
        FROM open_winner_totals
    ),
    cr4 AS (
        SELECT
            {grp_cols},
            ROUND(SUM(uei_open_obl) FILTER (WHERE rnk <= 4) / NULLIF(MAX(grp_open_obl), 0.0) * 100.0, 2) AS cr4_top4_open_winner_dollar_pct,
            ROUND(SUM(POWER(uei_open_obl / NULLIF(grp_open_obl, 0.0) * 100.0, 2)), 1) AS hhi_open_winner_dollars
        FROM open_ranked
        GROUP BY {grp_cols}
    )
    SELECT
        {select_identity}
        m.committed_awards_fy22_26,
        m.committed_obligated_fy22_26_usd,
        m.open_standalone_awards,
        m.open_standalone_obligated_usd,
        m.open_standalone_dollar_pct,
        m.closed_vehicle_order_awards,
        m.closed_vehicle_order_obligated_usd,
        m.closed_vehicle_dollar_pct,
        m.sole_source_awards,
        m.sole_source_obligated_usd,
        m.sole_source_dollar_pct,
        m.open_25k_plus_awards,
        m.open_set_aside_award_pct,
        m.open_set_aside_dollar_pct,
        m.open_negotiated_rfp_pct,
        m.open_sealed_bid_ifb_pct,
        m.open_sap_simplified_pct,
        m.open_far12_commercial_pct,
        m.n_open_25k_with_offers,
        m.open_25k_offers_p25,
        m.open_25k_offers_p50,
        m.open_25k_offers_p75,
        m.open_25k_single_offer_pct,
        m.open_25k_1_to_2_offers_pct,
        m.open_25k_10_plus_offers_pct,
        m.midmarket_150k_5m_open_awards,
        m.midmarket_150k_5m_open_obligated_usd,
        m.n_midmarket_with_offers,
        m.midmarket_offers_p25,
        m.midmarket_offers_p50,
        m.midmarket_offers_p75,
        m.midmarket_single_offer_pct,
        m.midmarket_1_to_2_offers_pct,
        m.midmarket_10_plus_offers_pct,
        m.closed_vehicle_offers_p50,
        m.open_micro_under_25k_award_pct,
        m.open_10k_plus_award_p25_usd,
        m.open_10k_plus_award_p50_usd,
        m.open_10k_plus_award_p75_usd,
        m.open_10k_plus_award_p90_usd,
        m.distinct_open_25k_winners,
        r.cr4_top4_open_winner_dollar_pct,
        r.hhi_open_winner_dollars,
        m.small_business_open_dollar_pct,
        m.fy24_26_new_entrant_open_award_pct,
        m.ffp_unfinanced_dollar_pct,
        m.tm_or_cost_reimb_dollar_pct,
        m.sca_service_wage_floor_dollar_pct,
        m.dba_construction_wage_floor_dollar_pct,
        m.any_statutory_wage_floor_dollar_pct,

        -- Objective BEA + KLEMS + SUSB/ECEC Margin & Cost Structure
        COALESCE(nls.bea_summary_code, c6.bea_summary_code, c4.bea_summary_code, c3.bea_summary_code, c2.bea_summary_code) AS bea_summary_code,
        COALESCE(nls.bea_summary_desc, c6.bea_summary_desc, c4.bea_summary_desc, c3.bea_summary_desc, c2.bea_summary_desc) AS bea_summary_desc,
        (SUBSTR(m.naics_code, 1, 2) IN ('42', '44', '45')) AS is_trade_margin_basis,
        COALESCE(iva.bea_gos_margin_pct, kl.klems_capital_gos_pct) AS bea_gos_margin_pct,
        kl.klems_capital_gos_pct,
        COALESCE(iva.bea_value_added_pct, kl.klems_va_pct) AS bea_value_added_pct,
        COALESCE(iva.bea_emp_comp_pct, kl.klems_labor_pct) AS bea_emp_comp_pct,
        kl.klems_college_share_of_labor_pct,
        kl.klems_materials_pct,
        kl.klems_purchased_services_pct,
        kl.klems_energy_pct,
        nls.susb_payroll_pct_of_receipts,
        nls.susb_ecec_loaded_labor_pct,
        ROUND(100.0 - nls.susb_ecec_loaded_labor_pct, 2) AS non_payroll_gross_headroom_pct,
        sb.susb_us_employer_firms,
        sb.susb_us_industry_receipts_usd,

        -- Addressable SAM Registrant Client Supply Pool
        COALESCE(sp.active_sam_registrants, 0) AS active_sam_registrants_primary_naics,
        COALESCE(sp.active_sam_never_primed_registrants, 0) AS active_sam_never_primed_registrants,
        COALESCE(sp.active_sam_sub_only_registrants, 0) AS active_sam_sub_only_registrants,
        COALESCE(sp.active_sam_dsbs_small_registrants, 0) AS active_sam_dsbs_small_registrants,
        CAST(current_timestamp AS TIMESTAMP) AS built_at
    FROM metrics m
    LEFT JOIN cr4 r ON {join_key_pred}
    LEFT JOIN ref_naics_titles nt ON nt.naics_code = m.naics_code
    {extra_joins}
    LEFT JOIN ref_nls nls ON nls.naics_code = m.naics_code
    LEFT JOIN ref_conc_dedup c6 ON c6.prefix = m.naics_code
    LEFT JOIN ref_conc_dedup c4 ON c4.prefix = SUBSTR(m.naics_code, 1, 4)
    LEFT JOIN ref_conc_dedup c3 ON c3.prefix = SUBSTR(m.naics_code, 1, 3)
    LEFT JOIN ref_conc_dedup c2 ON c2.prefix = SUBSTR(m.naics_code, 1, 2)
    LEFT JOIN ref_bea_iva iva
      ON iva.industry_name = COALESCE(nls.bea_summary_desc, c6.bea_summary_desc, c4.bea_summary_desc, c3.bea_summary_desc, c2.bea_summary_desc)
    LEFT JOIN ref_klems kl
      ON kl.production_code = COALESCE(nls.bea_summary_code, c6.bea_summary_code, c4.bea_summary_code, c3.bea_summary_code, c2.bea_summary_code)
    LEFT JOIN ref_susb_6d sb ON sb.naics_code = m.naics_code
    LEFT JOIN ref_sam_pool sp ON sp.naics_code = m.naics_code
    """


def _build_sled_niche_economics_sql(con, so: dict[str, str]) -> str:
    """Register all 6 SLED analytical tables and build multi-slice (`sector_national`,
    `sector_x_jurisdiction`, `sector_x_state`) objective empirical SLED economics SQL."""
    _register_lance(
        con,
        "sled_sols",
        "sled_solicitations",
        so=so,
        columns=[
            "solicitation_uid",
            "state",
            "jurisdiction_level",
            "authority_type",
            "status",
            "broad_sector",
            "estimate_min",
            "estimate_max",
        ],
    )
    _register_lance(
        con,
        "sled_bids",
        "sled_bidders_and_awards",
        so=so,
        columns=[
            "solicitation_uid",
            "state",
            "record_kind",
            "normalized_company_name",
            "bid_amount",
            "bid_rank",
            "is_apparent_low_or_winner",
        ],
    )
    _register_lance(
        con,
        "sled_cons",
        "sled_active_and_expiring_contracts",
        so=so,
        columns=[
            "contract_uid",
            "state",
            "jurisdiction_level",
            "broad_sector",
            "normalized_incumbent_name",
            "award_or_ceiling_amount",
            "spend_to_date_amount",
            "recompete_window_bucket",
        ],
    )
    _register_lance(
        con,
        "sled_opps",
        "sled_opportunity_intelligence",
        so=so,
        columns=[
            "solicitation_uid",
            "state",
            "jurisdiction_level",
            "broad_sector",
            "stated_or_imputed_value_usd",
            "valuation_source",
            "contract_duration_type",
            "is_remote_deliverable",
            "expected_bidder_density_bucket",
            "matched_expiring_contract_uid",
            "has_downloadable_rfp_or_specs",
            "has_pricing_sheet",
        ],
    )
    _register_lance(
        con,
        "sled_prep",
        "sled_bid_packet_extractions",
        so=so,
        columns=[
            "doc_uid",
            "solicitation_uid",
            "state",
            "broad_sector",
            "bid_bond_required",
            "performance_bond_required",
            "insurance_required",
            "general_liability_min_usd",
            "professional_eo_or_cyber_min_usd",
            "prevailing_wage_or_davis_bacon",
            "mandatory_certifications_csv",
            "evaluation_type",
            "pricing_structure_type",
            "extracted_pricing_lines_count",
        ],
    )
    _register_lance(
        con,
        "sled_vends",
        "sled_vendor_profiles",
        so=so,
        columns=[
            "vendor_uid",
            "primary_state",
            "primary_sector",
            "in_sled_observed",
            "frequent_runner_up_flag",
            "single_portal_winner_flag",
            "expiring_incumbent_flag",
            "federal_sam_not_in_sled_bridge",
            "best_contact_email",
        ],
    )

    con.execute(
        """
        -- Sector -> representative BEA operating-surplus benchmark mapping (transparently labeled)
        CREATE OR REPLACE TEMP TABLE ref_sled_sector_bea AS
        WITH sector_map(broad_sector, bea_code) AS (
            VALUES
                ('construction_civil', '23'),
                ('it_telecom', '5415'),
                ('professional_services', '5412OP'),
                ('facilities_trades', '561'),
                ('environmental_waste', '562'),
                ('healthcare_medical', '621'),
                ('fleet_equipment', '532RL'),
                ('general_supplies', '42'),
                ('other', '561')
        )
        SELECT
            sm.broad_sector,
            sm.bea_code AS benchmark_bea_code,
            kl.industry_desc AS benchmark_bea_industry_desc,
            COALESCE(iva.bea_gos_margin_pct, kl.klems_capital_gos_pct) AS benchmark_bea_gos_margin_pct,
            kl.klems_labor_pct AS benchmark_klems_labor_pct,
            kl.klems_materials_pct AS benchmark_klems_materials_pct,
            kl.klems_purchased_services_pct AS benchmark_klems_purchased_services_pct
        FROM sector_map sm
        LEFT JOIN ref_klems kl ON kl.production_code = sm.bea_code
        LEFT JOIN ref_bea_iva iva ON iva.industry_name = kl.industry_desc;

        -- Competition-level observed SLED bid tabulations (1 row per competition)
        CREATE OR REPLACE TEMP TABLE sled_comp_grain AS
        SELECT
            b.solicitation_uid,
            COALESCE(s.broad_sector, 'other') AS broad_sector,
            COALESCE(s.jurisdiction_level, 'state_agency') AS jurisdiction_level,
            COALESCE(NULLIF(UPPER(TRIM(s.state)), ''), NULLIF(UPPER(TRIM(b.state)), ''), 'NA') AS state,
            COUNT(*) AS n_bidders,
            MIN(b.bid_amount) FILTER (WHERE b.bid_amount >= 500.0) AS low_bid_usd,
            MIN(b.bid_amount) FILTER (WHERE b.bid_rank = 2 AND b.bid_amount >= 500.0) AS second_bid_usd
        FROM sled_bids b
        LEFT JOIN sled_sols s ON s.solicitation_uid = b.solicitation_uid
        WHERE b.record_kind = 'bid_tab_bidder'
        GROUP BY 1, 2, 3, 4;

        -- Historical priced SLED awards & active contracts for empirical ticket-size percentiles
        CREATE OR REPLACE TEMP TABLE sled_priced_awards AS
        SELECT
            COALESCE(s.broad_sector, 'other') AS broad_sector,
            COALESCE(s.jurisdiction_level, 'state_agency') AS jurisdiction_level,
            COALESCE(NULLIF(UPPER(TRIM(s.state)), ''), NULLIF(UPPER(TRIM(b.state)), ''), 'NA') AS state,
            b.normalized_company_name AS winner_norm_name,
            b.bid_amount AS amount_usd
        FROM sled_bids b
        LEFT JOIN sled_sols s ON s.solicitation_uid = b.solicitation_uid
        WHERE (b.record_kind = 'awardee' OR COALESCE(b.is_apparent_low_or_winner, false))
          AND b.bid_amount BETWEEN 500.0 AND 2000000000.0

        UNION ALL

        SELECT
            COALESCE(NULLIF(TRIM(c.broad_sector), ''), 'other') AS broad_sector,
            COALESCE(NULLIF(TRIM(c.jurisdiction_level), ''), 'state_agency') AS jurisdiction_level,
            COALESCE(NULLIF(UPPER(TRIM(c.state)), ''), 'NA') AS state,
            c.normalized_incumbent_name AS winner_norm_name,
            COALESCE(c.award_or_ceiling_amount, c.spend_to_date_amount) AS amount_usd
        FROM sled_cons c
        WHERE COALESCE(c.award_or_ceiling_amount, c.spend_to_date_amount, 0.0) BETWEEN 500.0 AND 2000000000.0;
        """
    )

    def _slice_block(slice_type: str, dim_expr_opps: str, dim_expr_comp: str, dim_expr_aw: str, dim_expr_con: str, dim_expr_prep: str, dim_expr_vend: str, join_vend: bool) -> str:
        vend_cte = (
            f"""
            v_{slice_type} AS (
                SELECT
                    COALESCE(primary_sector, 'other') AS broad_sector,
                    {dim_expr_vend} AS dimension_value,
                    COUNT(*) FILTER (WHERE COALESCE(in_sled_observed, false)) AS observed_sled_vendors,
                    COUNT(*) FILTER (WHERE COALESCE(single_portal_winner_flag, false)) AS single_portal_winners,
                    COUNT(*) FILTER (WHERE COALESCE(frequent_runner_up_flag, false)) AS frequent_runners_up,
                    COUNT(*) FILTER (WHERE COALESCE(expiring_incumbent_flag, false)) AS expiring_incumbent_vendors,
                    COUNT(*) FILTER (WHERE COALESCE(federal_sam_not_in_sled_bridge, false)) AS federal_sam_not_in_sled_prospects,
                    COUNT(*) FILTER (WHERE COALESCE(federal_sam_not_in_sled_bridge, false) AND best_contact_email IS NOT NULL) AS contactable_sam_bridge_prospects
                FROM sled_vends
                GROUP BY 1, 2
            )
            """
            if join_vend
            else f"""
            v_{slice_type} AS (
                SELECT
                    CAST(NULL AS VARCHAR) AS broad_sector,
                    CAST(NULL AS VARCHAR) AS dimension_value,
                    CAST(NULL AS BIGINT) AS observed_sled_vendors,
                    CAST(NULL AS BIGINT) AS single_portal_winners,
                    CAST(NULL AS BIGINT) AS frequent_runners_up,
                    CAST(NULL AS BIGINT) AS expiring_incumbent_vendors,
                    CAST(NULL AS BIGINT) AS federal_sam_not_in_sled_prospects,
                    CAST(NULL AS BIGINT) AS contactable_sam_bridge_prospects
                WHERE FALSE
            )
            """
        )

        return f"""
        o_{slice_type} AS (
            SELECT
                COALESCE(broad_sector, 'other') AS broad_sector,
                {dim_expr_opps} AS dimension_value,
                COUNT(*) AS open_solicitations_count,
                COUNT(*) FILTER (WHERE valuation_source = 'stated_estimate') AS open_with_stated_estimate_count,
                ROUND(SUM(stated_or_imputed_value_usd), 2) AS open_pipeline_imputed_total_usd,
                ROUND(MEDIAN(stated_or_imputed_value_usd), 2) AS open_imputed_p50_usd,
                COUNT(*) FILTER (WHERE stated_or_imputed_value_usd BETWEEN 150000.0 AND 5000000.0) AS open_midmarket_150k_5m_count,
                ROUND(AVG((contract_duration_type IN ('multi_year_term', 'annual_term_or_retainer'))::INT) * 100.0, 2) AS open_recurring_term_pct,
                ROUND(AVG(is_remote_deliverable::INT) * 100.0, 2) AS open_remote_deliverable_pct,
                COUNT(*) FILTER (WHERE matched_expiring_contract_uid IS NOT NULL) AS open_matched_expiring_incumbent_count,
                COUNT(*) FILTER (WHERE COALESCE(has_downloadable_rfp_or_specs, false)) AS open_with_rfp_packet_count,
                COUNT(*) FILTER (WHERE COALESCE(has_pricing_sheet, false)) AS open_with_pricing_sheet_count
            FROM sled_opps
            GROUP BY 1, 2
        ),
        c_{slice_type} AS (
            SELECT
                broad_sector,
                {dim_expr_comp} AS dimension_value,
                COUNT(*) AS observed_bid_tab_competitions,
                ROUND(QUANTILE_CONT(n_bidders, 0.25), 2) AS observed_bidders_p25,
                ROUND(MEDIAN(n_bidders), 2) AS observed_bidders_p50,
                ROUND(QUANTILE_CONT(n_bidders, 0.75), 2) AS observed_bidders_p75,
                ROUND(AVG((n_bidders = 1)::INT) * 100.0, 2) AS observed_single_bidder_pct,
                ROUND(AVG((n_bidders <= 2)::INT) * 100.0, 2) AS observed_1_to_2_bidders_pct,
                ROUND(AVG((n_bidders >= 6)::INT) * 100.0, 2) AS observed_6_plus_bidders_pct,
                ROUND(
                    MEDIAN((second_bid_usd - low_bid_usd) / NULLIF(low_bid_usd, 0.0))
                    FILTER (WHERE second_bid_usd > low_bid_usd AND low_bid_usd > 0) * 100.0,
                    2
                ) AS median_1st_vs_2nd_bid_spread_pct
            FROM sled_comp_grain
            GROUP BY 1, 2
        ),
        a_{slice_type} AS (
            SELECT
                broad_sector,
                {dim_expr_aw} AS dimension_value,
                COUNT(*) AS empirical_priced_awards_count,
                COUNT(DISTINCT winner_norm_name) AS distinct_priced_award_winners,
                ROUND(QUANTILE_CONT(amount_usd, 0.25), 2) AS empirical_award_p25_usd,
                ROUND(MEDIAN(amount_usd), 2) AS empirical_award_p50_usd,
                ROUND(QUANTILE_CONT(amount_usd, 0.75), 2) AS empirical_award_p75_usd,
                COUNT(*) FILTER (WHERE amount_usd BETWEEN 150000.0 AND 5000000.0) AS empirical_midmarket_150k_5m_awards
            FROM sled_priced_awards
            GROUP BY 1, 2
        ),
        k_{slice_type} AS (
            SELECT
                COALESCE(NULLIF(TRIM(broad_sector), ''), 'other') AS broad_sector,
                {dim_expr_con} AS dimension_value,
                COUNT(*) AS active_term_contracts_count,
                COUNT(*) FILTER (WHERE recompete_window_bucket IN ('expiring_0_90d', 'expiring_91_180d')) AS expiring_0_180d_contracts_count,
                ROUND(
                    COALESCE(
                        SUM(COALESCE(award_or_ceiling_amount, spend_to_date_amount, 0.0))
                        FILTER (WHERE recompete_window_bucket IN ('expiring_0_90d', 'expiring_91_180d')),
                        0.0
                    ),
                    2
                ) AS expiring_0_180d_contracts_value_usd
            FROM sled_cons
            GROUP BY 1, 2
        ),
        p_{slice_type} AS (
            SELECT
                COALESCE(broad_sector, 'other') AS broad_sector,
                {dim_expr_prep} AS dimension_value,
                COUNT(*) AS extracted_packets_count,
                ROUND(AVG(bid_bond_required::INT) * 100.0, 2) AS packet_bid_bond_required_pct,
                ROUND(AVG(performance_bond_required::INT) * 100.0, 2) AS packet_performance_bond_required_pct,
                ROUND(AVG(insurance_required::INT) * 100.0, 2) AS packet_insurance_required_pct,
                ROUND(MEDIAN(general_liability_min_usd), 2) AS packet_median_cgl_min_usd,
                ROUND(AVG(prevailing_wage_or_davis_bacon::INT) * 100.0, 2) AS packet_prevailing_wage_pct,
                ROUND(AVG((mandatory_certifications_csv IS NOT NULL)::INT) * 100.0, 2) AS packet_mandatory_certs_pct,
                ROUND(AVG((evaluation_type = 'best_value_scored_rfp')::INT) * 100.0, 2) AS packet_best_value_rfp_pct,
                ROUND(AVG((evaluation_type = 'lowest_responsive_bid_ifb')::INT) * 100.0, 2) AS packet_lowest_bid_ifb_pct,
                ROUND(AVG((pricing_structure_type IN ('hourly_rate_card', 'retainer_or_monthly'))::INT) * 100.0, 2) AS packet_hourly_or_retainer_pct,
                SUM(COALESCE(extracted_pricing_lines_count, 0)) AS extracted_pricing_lines_total
            FROM sled_prep
            GROUP BY 1, 2
        ),
        {vend_cte},
        keys_{slice_type} AS (
            SELECT broad_sector, dimension_value FROM o_{slice_type}
            UNION
            SELECT broad_sector, dimension_value FROM c_{slice_type}
            UNION
            SELECT broad_sector, dimension_value FROM a_{slice_type}
            UNION
            SELECT broad_sector, dimension_value FROM k_{slice_type}
        )
        """

    def _select_block(slice_type: str) -> str:
        return f"""
        SELECT
            '{slice_type}:' || ky.broad_sector || ':' || ky.dimension_value AS slice_uid,
            '{slice_type}' AS slice_type,
            ky.broad_sector,
            ky.dimension_value,
            COALESCE(o.open_solicitations_count, 0) AS open_solicitations_count,
            COALESCE(o.open_with_stated_estimate_count, 0) AS open_with_stated_estimate_count,
            COALESCE(o.open_pipeline_imputed_total_usd, 0.0) AS open_pipeline_imputed_total_usd,
            o.open_imputed_p50_usd,
            COALESCE(o.open_midmarket_150k_5m_count, 0) AS open_midmarket_150k_5m_count,
            o.open_recurring_term_pct,
            o.open_remote_deliverable_pct,
            COALESCE(o.open_matched_expiring_incumbent_count, 0) AS open_matched_expiring_incumbent_count,
            COALESCE(o.open_with_rfp_packet_count, 0) AS open_with_rfp_packet_count,
            COALESCE(o.open_with_pricing_sheet_count, 0) AS open_with_pricing_sheet_count,
            COALESCE(c.observed_bid_tab_competitions, 0) AS observed_bid_tab_competitions,
            c.observed_bidders_p25,
            c.observed_bidders_p50,
            c.observed_bidders_p75,
            c.observed_single_bidder_pct,
            c.observed_1_to_2_bidders_pct,
            c.observed_6_plus_bidders_pct,
            c.median_1st_vs_2nd_bid_spread_pct,
            COALESCE(a.empirical_priced_awards_count, 0) AS empirical_priced_awards_count,
            COALESCE(a.distinct_priced_award_winners, 0) AS distinct_priced_award_winners,
            a.empirical_award_p25_usd,
            a.empirical_award_p50_usd,
            a.empirical_award_p75_usd,
            COALESCE(a.empirical_midmarket_150k_5m_awards, 0) AS empirical_midmarket_150k_5m_awards,
            COALESCE(k.active_term_contracts_count, 0) AS active_term_contracts_count,
            COALESCE(k.expiring_0_180d_contracts_count, 0) AS expiring_0_180d_contracts_count,
            COALESCE(k.expiring_0_180d_contracts_value_usd, 0.0) AS expiring_0_180d_contracts_value_usd,
            COALESCE(p.extracted_packets_count, 0) AS extracted_packets_count,
            p.packet_bid_bond_required_pct,
            p.packet_performance_bond_required_pct,
            p.packet_insurance_required_pct,
            p.packet_median_cgl_min_usd,
            p.packet_prevailing_wage_pct,
            p.packet_mandatory_certs_pct,
            p.packet_best_value_rfp_pct,
            p.packet_lowest_bid_ifb_pct,
            p.packet_hourly_or_retainer_pct,
            COALESCE(p.extracted_pricing_lines_total, 0) AS extracted_pricing_lines_total,
            v.observed_sled_vendors,
            v.single_portal_winners,
            v.frequent_runners_up,
            v.expiring_incumbent_vendors,
            v.federal_sam_not_in_sled_prospects,
            v.contactable_sam_bridge_prospects,
            b.benchmark_bea_code,
            b.benchmark_bea_industry_desc,
            b.benchmark_bea_gos_margin_pct,
            b.benchmark_klems_labor_pct,
            b.benchmark_klems_materials_pct,
            b.benchmark_klems_purchased_services_pct,
            CAST(current_timestamp AS TIMESTAMP) AS built_at
        FROM keys_{slice_type} ky
        LEFT JOIN o_{slice_type} o ON o.broad_sector = ky.broad_sector AND o.dimension_value = ky.dimension_value
        LEFT JOIN c_{slice_type} c ON c.broad_sector = ky.broad_sector AND c.dimension_value = ky.dimension_value
        LEFT JOIN a_{slice_type} a ON a.broad_sector = ky.broad_sector AND a.dimension_value = ky.dimension_value
        LEFT JOIN k_{slice_type} k ON k.broad_sector = ky.broad_sector AND k.dimension_value = ky.dimension_value
        LEFT JOIN p_{slice_type} p ON p.broad_sector = ky.broad_sector AND p.dimension_value = ky.dimension_value
        LEFT JOIN v_{slice_type} v ON v.broad_sector = ky.broad_sector AND v.dimension_value = ky.dimension_value
        LEFT JOIN ref_sled_sector_bea b ON b.broad_sector = ky.broad_sector
        WHERE ky.dimension_value IS NOT NULL AND TRIM(ky.dimension_value) <> ''
        """

    ctes = ",\n".join(
        [
            _slice_block("sector_national", "'US'", "'US'", "'US'", "'US'", "'US'", "'US'", True),
            _slice_block(
                "sector_x_jurisdiction",
                "COALESCE(jurisdiction_level, 'state_agency')",
                "jurisdiction_level",
                "jurisdiction_level",
                "jurisdiction_level",
                "'ALL_JURISDICTIONS'",
                "'ALL_JURISDICTIONS'",
                False,
            ),
            _slice_block(
                "sector_x_state",
                "COALESCE(NULLIF(UPPER(TRIM(state)), ''), 'NA')",
                "state",
                "state",
                "state",
                "COALESCE(NULLIF(UPPER(TRIM(state)), ''), 'NA')",
                "COALESCE(NULLIF(UPPER(TRIM(primary_state)), ''), 'NA')",
                True,
            ),
        ]
    )

    return (
        f"WITH {ctes}\n"
        + _select_block("sector_national")
        + "\nUNION ALL\n"
        + _select_block("sector_x_jurisdiction")
        + "\nUNION ALL\n"
        + _select_block("sector_x_state")
    )


def materialize_all_niche_economics() -> dict[str, Any]:
    """Execute full Federal (FY22-FY26 award-grain) + SLED empirical niche-economics build."""
    import duckdb

    stage = tempfile.mkdtemp(prefix="govcon_niche_econ_")
    so = r2_storage_options()
    try:
        con = duckdb.connect(":memory:")
        spill = os.path.join(stage, "spill")
        os.makedirs(spill, exist_ok=True)
        con.execute("SET threads=16;")
        con.execute("SET memory_limit='48GB';")
        con.execute(f"SET temp_directory='{spill}';")

        print("[govcon_econ] step 1/4: loading BEA, KLEMS, SUSB, ECEC & SAM pool authorities", flush=True)
        _build_cost_and_margin_reference(con, so)

        print("[govcon_econ] step 2/4: streaming FY22-FY26 FPDS actions -> classified award spine", flush=True)
        n_fed_awards = _build_federal_award_spine(con, so)

        print("[govcon_econ] step 3/4: publishing federal combo & 6-digit NAICS economics marts", flush=True)
        combo_rows, combo_idxs = publish_duckdb_query_to_lance(
            con,
            _federal_rollup_sql("combo"),
            FED_COMBO_URI,
            btree_cols=FED_COMBO_BTREE_COLS,
            bitmap_cols=FED_COMBO_BITMAP_COLS,
            stage_root=stage,
        )
        naics_rows, naics_idxs = publish_duckdb_query_to_lance(
            con,
            _federal_rollup_sql("naics"),
            FED_NAICS_URI,
            btree_cols=FED_NAICS_BTREE_COLS,
            bitmap_cols=FED_NAICS_BITMAP_COLS,
            stage_root=stage,
        )

        print("[govcon_econ] step 4/4: publishing SLED empirical niche economics mart", flush=True)
        sled_sql = _build_sled_niche_economics_sql(con, so)
        sled_rows, sled_idxs = publish_duckdb_query_to_lance(
            con,
            sled_sql,
            SLED_NICHE_URI,
            btree_cols=SLED_NICHE_BTREE_COLS,
            bitmap_cols=SLED_NICHE_BITMAP_COLS,
            stage_root=stage,
        )

        con.close()
        return {
            "classified_federal_awards_fy22_26": n_fed_awards,
            "datasets": {
                FED_COMBO_DATASET: {"rows": combo_rows, "indices": combo_idxs, "uri": FED_COMBO_URI},
                FED_NAICS_DATASET: {"rows": naics_rows, "indices": naics_idxs, "uri": FED_NAICS_URI},
                SLED_NICHE_DATASET: {"rows": sled_rows, "indices": sled_idxs, "uri": SLED_NICHE_URI},
            },
        }
    finally:
        shutil.rmtree(stage, ignore_errors=True)


@app.function(
    secrets=MODAL_SECRETS,
    cpu=16,
    memory=65536,
    ephemeral_disk=524288,
    max_containers=1,
    timeout=2400,
    retries=0,
)
def build_govcon_niche_economics(
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Modal entrypoint building and indexing all three empirical niche-economics marts on R2."""
    run_id = ledger_start(LEDGER_TABLE, FEED_NAME, FED_COMBO_DATASET, FED_COMBO_URI)
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    total_rows = 0
    try:
        res = materialize_all_niche_economics()
        ds_info = res["datasets"]
        combo_r = ds_info[FED_COMBO_DATASET]["rows"]
        naics_r = ds_info[FED_NAICS_DATASET]["rows"]
        sled_r = ds_info[SLED_NICHE_DATASET]["rows"]
        total_rows = combo_r + naics_r + sled_r
        wm_full = (
            f"{wm} awards_fy22_26={res['classified_federal_awards_fy22_26']} "
            f"combo={combo_r} naics={naics_r} sled={sled_r}"
        )
        ledger_finish(
            LEDGER_TABLE,
            run_id,
            feed=FEED_NAME,
            dataset=FED_COMBO_DATASET,
            dataset_uri=FED_COMBO_URI,
            status="success",
            rows_written=combo_r,
            indices_built=ds_info[FED_COMBO_DATASET]["indices"],
            watermark=wm_full,
        )
        for d_name, d_uri, d_rows, d_idxs in (
            (FED_NAICS_DATASET, FED_NAICS_URI, naics_r, ds_info[FED_NAICS_DATASET]["indices"]),
            (SLED_NICHE_DATASET, SLED_NICHE_URI, sled_r, ds_info[SLED_NICHE_DATASET]["indices"]),
        ):
            sid = ledger_start(LEDGER_TABLE, FEED_NAME, d_name, d_uri)
            ledger_finish(
                LEDGER_TABLE,
                sid,
                feed=FEED_NAME,
                dataset=d_name,
                dataset_uri=d_uri,
                status="success",
                rows_written=d_rows,
                indices_built=d_idxs,
                watermark=wm_full,
            )
        status = "success"
        return {"status": "success", **res}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_TABLE,
            run_id,
            feed=FEED_NAME,
            dataset=FED_COMBO_DATASET,
            dataset_uri=FED_COMBO_URI,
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
            {"status": status, "feed": FEED_NAME, "rows": total_rows, "error": err_msg},
        )


if __name__ == "__main__":
    print(json.dumps(materialize_all_niche_economics(), indent=2, default=str))
