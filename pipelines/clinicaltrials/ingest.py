"""Compute worker — ClinicalTrials.gov v2 full-corpus ingest (~617k studies, all interventions).

Part of the ``clinicaltrials-pipelines`` Modal app. Self-contained Gen-3 worker:
  ClinicalTrials.gov API v2 (pageSize=1000, rate-governed <=44 req/min, R2-checkpointed)
    -> 1-object-per-line ASCII NDJSON
    -> DuckDB 100% SQL transform (explicit CASTs, zero cross-batch schema drift)
    -> 9 local Lance v2.1 datasets with BTREE/BITMAP scalar indexes
    -> hardened boto3 staged-swap publish to s3://data-sink/active/ctgov_*/
    -> fresh R2 read-back verify gate

Datasets produced (all keyed on nct_id):
  - s3://data-sink/active/ctgov_studies/
  - s3://data-sink/active/ctgov_interventions/
  - s3://data-sink/active/ctgov_conditions/
  - s3://data-sink/active/ctgov_mesh_terms/
  - s3://data-sink/active/ctgov_sponsors/
  - s3://data-sink/active/ctgov_facilities/
  - s3://data-sink/active/ctgov_outcomes/
  - s3://data-sink/active/ctgov_reported_events/
  - s3://data-sink/active/ctgov_references/   (direct nct_id <-> PubMed pmid crosswalk)

Deploy & spawn (never use `modal run` for full backfills — client-tethered SYNC cancels):
  modal deploy pipelines/clinicaltrials/ingest.py
  python3 -c 'import modal; fc=modal.Function.from_name("clinicaltrials-pipelines","refresh_all").spawn(); print(fc.object_id)'
"""

from __future__ import annotations

import os

import modal

BUCKET = "data-sink"
FEED = "clinicaltrials_v2"
SCRATCH_DIR = "/tmp/clinicaltrials_v2"
API_BASE = "https://clinicaltrials.gov/api/v2/studies"
USER_AGENT = "ClinicallyTrialed-DataFactory/1.0 (+https://clinicallytrialed.com)"
PAGE_SIZE = 1000
BATCH_PAGES = 25          # 25,000 studies per checkpoint & DuckDB append batch
MIN_REQUEST_INTERVAL = 1.35  # ~44 req/min (CT.gov rate limit is 50 req/min)
MAX_RETRIES = 6

MAX_ROWS_PER_FILE = 1048576
MAX_BYTES_PER_FILE = 90 * 1024**3
DATA_STORAGE_VERSION = "2.1"

_R2_PUBLISH_ATTEMPTS = 4
_R2_RETRY_BACKOFF_S = 8
_R2_SINGLE_COPY_MAX = 5 * 1024**3

OPS_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.clinicaltrials_runs (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed           text        NOT NULL,
    phase          text        NOT NULL,
    table_name     text,
    dataset_uri    text,
    snapshot_date  text,
    pages_done     integer,
    rows_processed bigint,
    indices_count  integer,
    status         text        NOT NULL,
    error          text,
    started_at     timestamptz,
    completed_at   timestamptz,
    recorded_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ct_runs_table_idx       ON ops.clinicaltrials_runs (table_name);
CREATE INDEX IF NOT EXISTS ct_runs_status_idx      ON ops.clinicaltrials_runs (status);
CREATE INDEX IF NOT EXISTS ct_runs_recorded_at_idx ON ops.clinicaltrials_runs (recorded_at DESC);
"""

TABLES: dict[str, dict] = {
    "ctgov_studies": {
        "uri": f"s3://{BUCKET}/active/ctgov_studies/",
        "probe_col": "nct_id",
        "btree": ["nct_id", "lead_sponsor_name", "first_post_date", "last_update_post_date", "start_date_parsed"],
        "bitmap": ["overall_status", "study_type", "lead_sponsor_class", "has_results", "is_fda_regulated_drug", "is_fda_regulated_device", "start_year"],
        "sql": """
            WITH src AS (
              SELECT raw_json FROM read_csv('{ndjson}', header=false, delim='\t', quote='', escape='',
                                           auto_detect=false, columns={{'raw_json': 'VARCHAR'}},
                                           max_line_size=104857600)
            )
            SELECT
              CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
              CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.orgStudyIdInfo.id') AS VARCHAR) AS org_study_id,
              CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.briefTitle') AS VARCHAR) AS brief_title,
              CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.officialTitle') AS VARCHAR) AS official_title,
              CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.acronym') AS VARCHAR) AS acronym,
              CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.overallStatus') AS VARCHAR) AS overall_status,
              CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.lastKnownStatus') AS VARCHAR) AS last_known_status,
              CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.whyStopped') AS VARCHAR) AS why_stopped,
              CAST(json_extract_string(raw_json, '$.protocolSection.designModule.studyType') AS VARCHAR) AS study_type,
              CAST(json_extract(raw_json, '$.protocolSection.designModule.phases') AS VARCHAR) AS phases_json,
              CAST(json_extract_string(raw_json, '$.protocolSection.designModule.designInfo.allocation') AS VARCHAR) AS allocation,
              CAST(json_extract_string(raw_json, '$.protocolSection.designModule.designInfo.interventionModel') AS VARCHAR) AS intervention_model,
              CAST(json_extract_string(raw_json, '$.protocolSection.designModule.designInfo.primaryPurpose') AS VARCHAR) AS primary_purpose,
              CAST(json_extract_string(raw_json, '$.protocolSection.designModule.designInfo.maskingInfo.masking') AS VARCHAR) AS masking,
              TRY_CAST(json_extract_string(raw_json, '$.protocolSection.designModule.enrollmentInfo.count') AS INTEGER) AS enrollment_count,
              CAST(json_extract_string(raw_json, '$.protocolSection.designModule.enrollmentInfo.type') AS VARCHAR) AS enrollment_type,
              CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.startDateStruct.date') AS VARCHAR) AS start_date,
              COALESCE(
                TRY_CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.startDateStruct.date') AS DATE),
                TRY_CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.startDateStruct.date') || '-01' AS DATE)
              ) AS start_date_parsed,
              CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.primaryCompletionDateStruct.date') AS VARCHAR) AS primary_completion_date,
              COALESCE(
                TRY_CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.primaryCompletionDateStruct.date') AS DATE),
                TRY_CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.primaryCompletionDateStruct.date') || '-01' AS DATE)
              ) AS primary_completion_date_parsed,
              CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.completionDateStruct.date') AS VARCHAR) AS completion_date,
              COALESCE(
                TRY_CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.completionDateStruct.date') AS DATE),
                TRY_CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.completionDateStruct.date') || '-01' AS DATE)
              ) AS completion_date_parsed,
              TRY_CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.studyFirstPostDateStruct.date') AS DATE) AS first_post_date,
              TRY_CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.resultsFirstPostDateStruct.date') AS DATE) AS results_first_post_date,
              TRY_CAST(json_extract_string(raw_json, '$.protocolSection.statusModule.lastUpdatePostDateStruct.date') AS DATE) AS last_update_post_date,
              TRY_CAST(left(json_extract_string(raw_json, '$.protocolSection.statusModule.startDateStruct.date'), 4) AS SMALLINT) AS start_year,
              CAST(json_extract_string(raw_json, '$.protocolSection.sponsorCollaboratorsModule.leadSponsor.name') AS VARCHAR) AS lead_sponsor_name,
              CAST(json_extract_string(raw_json, '$.protocolSection.sponsorCollaboratorsModule.leadSponsor.class') AS VARCHAR) AS lead_sponsor_class,
              CAST(json_extract_string(raw_json, '$.protocolSection.sponsorCollaboratorsModule.responsibleParty.type') AS VARCHAR) AS responsible_party_type,
              COALESCE(TRY_CAST(json_extract_string(raw_json, '$.hasResults') AS BOOLEAN), false) AS has_results,
              TRY_CAST(json_extract_string(raw_json, '$.protocolSection.oversightModule.oversightHasDmc') AS BOOLEAN) AS has_dmc,
              TRY_CAST(json_extract_string(raw_json, '$.protocolSection.oversightModule.isFdaRegulatedDrug') AS BOOLEAN) AS is_fda_regulated_drug,
              TRY_CAST(json_extract_string(raw_json, '$.protocolSection.oversightModule.isFdaRegulatedDevice') AS BOOLEAN) AS is_fda_regulated_device,
              TRY_CAST(json_extract_string(raw_json, '$.protocolSection.oversightModule.isUnapprovedDevice') AS BOOLEAN) AS is_unapproved_device,
              CAST(json_extract_string(raw_json, '$.protocolSection.eligibilityModule.sex') AS VARCHAR) AS sex,
              CAST(json_extract_string(raw_json, '$.protocolSection.eligibilityModule.minimumAge') AS VARCHAR) AS minimum_age,
              CAST(json_extract_string(raw_json, '$.protocolSection.eligibilityModule.maximumAge') AS VARCHAR) AS maximum_age,
              CAST(json_extract(raw_json, '$.protocolSection.eligibilityModule.stdAges') AS VARCHAR) AS std_ages_json,
              TRY_CAST(json_extract_string(raw_json, '$.protocolSection.eligibilityModule.healthyVolunteers') AS BOOLEAN) AS healthy_volunteers,
              CAST(json_extract_string(raw_json, '$.protocolSection.descriptionModule.briefSummary') AS VARCHAR) AS brief_summary,
              CAST(json_extract_string(raw_json, '$.protocolSection.descriptionModule.detailedDescription') AS VARCHAR) AS detailed_description,
              CAST(json_extract_string(raw_json, '$.protocolSection.eligibilityModule.eligibilityCriteria') AS VARCHAR) AS eligibility_criteria,
              CAST(json_extract(raw_json, '$.protocolSection.conditionsModule.conditions') AS VARCHAR) AS conditions_json,
              CAST(json_extract(raw_json, '$.protocolSection.conditionsModule.keywords') AS VARCHAR) AS keywords_json,
              CAST(json_extract(raw_json, '$.protocolSection.armsInterventionsModule.armGroups') AS VARCHAR) AS arm_groups_json,
              CAST(json_extract(raw_json, '$.protocolSection.identificationModule.secondaryIdInfos') AS VARCHAR) AS secondary_ids_json,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM src
            WHERE json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') IS NOT NULL
        """,
    },
    "ctgov_interventions": {
        "uri": f"s3://{BUCKET}/active/ctgov_interventions/",
        "probe_col": "nct_id",
        "btree": ["nct_id", "intervention_name"],
        "bitmap": ["intervention_type"],
        "sql": """
            WITH src AS (
              SELECT raw_json FROM read_csv('{ndjson}', header=false, delim='\t', quote='', escape='',
                                           auto_detect=false, columns={{'raw_json': 'VARCHAR'}},
                                           max_line_size=104857600)
            ),
            arr AS (
              SELECT
                CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                TRY_CAST(json_extract(raw_json, '$.protocolSection.armsInterventionsModule.interventions') AS JSON[]) AS items
              FROM src
            ),
            u AS (
              SELECT nct_id, item, row_number() OVER (PARTITION BY nct_id) AS intervention_ordinal
              FROM arr, UNNEST(items) AS t(item)
              WHERE nct_id IS NOT NULL AND items IS NOT NULL
            )
            SELECT
              CAST(nct_id AS VARCHAR) AS nct_id,
              CAST(intervention_ordinal AS INTEGER) AS intervention_ordinal,
              CAST(json_extract_string(item, '$.type') AS VARCHAR) AS intervention_type,
              CAST(json_extract_string(item, '$.name') AS VARCHAR) AS intervention_name,
              CAST(json_extract_string(item, '$.description') AS VARCHAR) AS description,
              CAST(json_extract(item, '$.armGroupLabels') AS VARCHAR) AS arm_group_labels_json,
              CAST(json_extract(item, '$.otherNames') AS VARCHAR) AS other_names_json,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM u
        """,
    },
    "ctgov_conditions": {
        "uri": f"s3://{BUCKET}/active/ctgov_conditions/",
        "probe_col": "nct_id",
        "btree": ["nct_id", "condition_name"],
        "bitmap": [],
        "sql": """
            WITH src AS (
              SELECT raw_json FROM read_csv('{ndjson}', header=false, delim='\t', quote='', escape='',
                                           auto_detect=false, columns={{'raw_json': 'VARCHAR'}},
                                           max_line_size=104857600)
            ),
            arr AS (
              SELECT
                CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                TRY_CAST(json_extract(raw_json, '$.protocolSection.conditionsModule.conditions') AS VARCHAR[]) AS items
              FROM src
            ),
            u AS (
              SELECT nct_id, item, row_number() OVER (PARTITION BY nct_id) AS condition_ordinal
              FROM arr, UNNEST(items) AS t(item)
              WHERE nct_id IS NOT NULL AND items IS NOT NULL
            )
            SELECT
              CAST(nct_id AS VARCHAR) AS nct_id,
              CAST(condition_ordinal AS INTEGER) AS condition_ordinal,
              CAST(item AS VARCHAR) AS condition_name,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM u
        """,
    },
    "ctgov_mesh_terms": {
        "uri": f"s3://{BUCKET}/active/ctgov_mesh_terms/",
        "probe_col": "nct_id",
        "btree": ["nct_id", "mesh_id", "mesh_term"],
        "bitmap": ["mesh_domain"],
        "sql": """
            WITH src AS (
              SELECT raw_json FROM read_csv('{ndjson}', header=false, delim='\t', quote='', escape='',
                                           auto_detect=false, columns={{'raw_json': 'VARCHAR'}},
                                           max_line_size=104857600)
            ),
            cond AS (
              SELECT
                CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                CAST('condition' AS VARCHAR) AS mesh_domain,
                TRY_CAST(json_extract(raw_json, '$.derivedSection.conditionBrowseModule.meshes') AS JSON[]) AS items
              FROM src
            ),
            intr AS (
              SELECT
                CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                CAST('intervention' AS VARCHAR) AS mesh_domain,
                TRY_CAST(json_extract(raw_json, '$.derivedSection.interventionBrowseModule.meshes') AS JSON[]) AS items
              FROM src
            ),
            combined AS (SELECT * FROM cond UNION ALL SELECT * FROM intr)
            SELECT
              CAST(nct_id AS VARCHAR) AS nct_id,
              CAST(mesh_domain AS VARCHAR) AS mesh_domain,
              CAST(json_extract_string(item, '$.id') AS VARCHAR) AS mesh_id,
              CAST(json_extract_string(item, '$.term') AS VARCHAR) AS mesh_term,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM combined, UNNEST(items) AS t(item)
            WHERE nct_id IS NOT NULL AND items IS NOT NULL
        """,
    },
    "ctgov_sponsors": {
        "uri": f"s3://{BUCKET}/active/ctgov_sponsors/",
        "probe_col": "nct_id",
        "btree": ["nct_id", "agency_name"],
        "bitmap": ["sponsor_role", "agency_class"],
        "sql": """
            WITH src AS (
              SELECT raw_json FROM read_csv('{ndjson}', header=false, delim='\t', quote='', escape='',
                                           auto_detect=false, columns={{'raw_json': 'VARCHAR'}},
                                           max_line_size=104857600)
            ),
            leads AS (
              SELECT
                CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                CAST('LEAD' AS VARCHAR) AS sponsor_role,
                CAST(json_extract_string(raw_json, '$.protocolSection.sponsorCollaboratorsModule.leadSponsor.name') AS VARCHAR) AS agency_name,
                CAST(json_extract_string(raw_json, '$.protocolSection.sponsorCollaboratorsModule.leadSponsor.class') AS VARCHAR) AS agency_class
              FROM src
              WHERE json_extract_string(raw_json, '$.protocolSection.sponsorCollaboratorsModule.leadSponsor.name') IS NOT NULL
            ),
            collabs_arr AS (
              SELECT
                CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                TRY_CAST(json_extract(raw_json, '$.protocolSection.sponsorCollaboratorsModule.collaborators') AS JSON[]) AS items
              FROM src
            ),
            collabs AS (
              SELECT
                CAST(nct_id AS VARCHAR) AS nct_id,
                CAST('COLLABORATOR' AS VARCHAR) AS sponsor_role,
                CAST(json_extract_string(item, '$.name') AS VARCHAR) AS agency_name,
                CAST(json_extract_string(item, '$.class') AS VARCHAR) AS agency_class
              FROM collabs_arr, UNNEST(items) AS t(item)
              WHERE nct_id IS NOT NULL AND items IS NOT NULL
            )
            SELECT nct_id, sponsor_role, agency_name, agency_class, CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM (SELECT * FROM leads UNION ALL SELECT * FROM collabs)
            WHERE nct_id IS NOT NULL
        """,
    },
    "ctgov_facilities": {
        "uri": f"s3://{BUCKET}/active/ctgov_facilities/",
        "probe_col": "nct_id",
        "btree": ["nct_id", "facility_name", "city"],
        "bitmap": ["country", "state", "recruitment_status"],
        "sql": """
            WITH src AS (
              SELECT raw_json FROM read_csv('{ndjson}', header=false, delim='\t', quote='', escape='',
                                           auto_detect=false, columns={{'raw_json': 'VARCHAR'}},
                                           max_line_size=104857600)
            ),
            arr AS (
              SELECT
                CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                TRY_CAST(json_extract(raw_json, '$.protocolSection.contactsLocationsModule.locations') AS JSON[]) AS items
              FROM src
            ),
            u AS (
              SELECT nct_id, item, row_number() OVER (PARTITION BY nct_id) AS facility_ordinal
              FROM arr, UNNEST(items) AS t(item)
              WHERE nct_id IS NOT NULL AND items IS NOT NULL
            )
            SELECT
              CAST(nct_id AS VARCHAR) AS nct_id,
              CAST(facility_ordinal AS INTEGER) AS facility_ordinal,
              CAST(json_extract_string(item, '$.facility') AS VARCHAR) AS facility_name,
              CAST(json_extract_string(item, '$.status') AS VARCHAR) AS recruitment_status,
              CAST(json_extract_string(item, '$.city') AS VARCHAR) AS city,
              CAST(json_extract_string(item, '$.state') AS VARCHAR) AS state,
              CAST(json_extract_string(item, '$.zip') AS VARCHAR) AS zip,
              CAST(json_extract_string(item, '$.country') AS VARCHAR) AS country,
              TRY_CAST(json_extract_string(item, '$.geoPoint.lat') AS DOUBLE) AS lat,
              TRY_CAST(json_extract_string(item, '$.geoPoint.lon') AS DOUBLE) AS lon,
              CAST(json_extract(item, '$.contacts') AS VARCHAR) AS contacts_json,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM u
        """,
    },
    "ctgov_outcomes": {
        "uri": f"s3://{BUCKET}/active/ctgov_outcomes/",
        "probe_col": "nct_id",
        "btree": ["nct_id"],
        "bitmap": ["outcome_type"],
        "sql": """
            WITH src AS (
              SELECT raw_json FROM read_csv('{ndjson}', header=false, delim='\t', quote='', escape='',
                                           auto_detect=false, columns={{'raw_json': 'VARCHAR'}},
                                           max_line_size=104857600)
            ),
            p_arr AS (
              SELECT CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                     'PRIMARY' AS outcome_type,
                     TRY_CAST(json_extract(raw_json, '$.protocolSection.outcomesModule.primaryOutcomes') AS JSON[]) AS items
              FROM src
            ),
            s_arr AS (
              SELECT CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                     'SECONDARY' AS outcome_type,
                     TRY_CAST(json_extract(raw_json, '$.protocolSection.outcomesModule.secondaryOutcomes') AS JSON[]) AS items
              FROM src
            ),
            o_arr AS (
              SELECT CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                     'OTHER' AS outcome_type,
                     TRY_CAST(json_extract(raw_json, '$.protocolSection.outcomesModule.otherOutcomes') AS JSON[]) AS items
              FROM src
            ),
            r_arr AS (
              SELECT CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                     'RESULT_MEASURE' AS outcome_type,
                     TRY_CAST(json_extract(raw_json, '$.resultsSection.outcomeMeasuresModule.outcomeMeasures') AS JSON[]) AS items
              FROM src
            ),
            prot AS (
              SELECT nct_id, outcome_type, item,
                     row_number() OVER (PARTITION BY nct_id, outcome_type) AS outcome_ordinal
              FROM (SELECT * FROM p_arr UNION ALL SELECT * FROM s_arr UNION ALL SELECT * FROM o_arr),
                   UNNEST(items) AS t(item)
              WHERE nct_id IS NOT NULL AND items IS NOT NULL
            ),
            res AS (
              SELECT nct_id, outcome_type, item,
                     row_number() OVER (PARTITION BY nct_id, outcome_type) AS outcome_ordinal
              FROM r_arr, UNNEST(items) AS t(item)
              WHERE nct_id IS NOT NULL AND items IS NOT NULL
            )
            SELECT
              CAST(nct_id AS VARCHAR) AS nct_id,
              CAST(outcome_type AS VARCHAR) AS outcome_type,
              CAST(outcome_ordinal AS INTEGER) AS outcome_ordinal,
              CAST(json_extract_string(item, '$.measure') AS VARCHAR) AS measure,
              CAST(json_extract_string(item, '$.timeFrame') AS VARCHAR) AS time_frame,
              CAST(json_extract_string(item, '$.description') AS VARCHAR) AS description,
              CAST(NULL AS VARCHAR) AS param_type,
              CAST(NULL AS VARCHAR) AS unit_of_measure,
              CAST(NULL AS VARCHAR) AS analyses_json,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM prot
            UNION ALL
            SELECT
              CAST(nct_id AS VARCHAR) AS nct_id,
              CAST(outcome_type AS VARCHAR) AS outcome_type,
              CAST(outcome_ordinal AS INTEGER) AS outcome_ordinal,
              CAST(json_extract_string(item, '$.title') AS VARCHAR) AS measure,
              CAST(json_extract_string(item, '$.timeFrame') AS VARCHAR) AS time_frame,
              CAST(json_extract_string(item, '$.description') AS VARCHAR) AS description,
              CAST(json_extract_string(item, '$.paramType') AS VARCHAR) AS param_type,
              CAST(json_extract_string(item, '$.unitOfMeasure') AS VARCHAR) AS unit_of_measure,
              CAST(json_extract(item, '$.analyses') AS VARCHAR) AS analyses_json,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM res
        """,
    },
    "ctgov_reported_events": {
        "uri": f"s3://{BUCKET}/active/ctgov_reported_events/",
        "probe_col": "nct_id",
        "btree": ["nct_id", "term"],
        "bitmap": ["event_severity", "organ_system"],
        "sql": """
            WITH src AS (
              SELECT raw_json FROM read_csv('{ndjson}', header=false, delim='\t', quote='', escape='',
                                           auto_detect=false, columns={{'raw_json': 'VARCHAR'}},
                                           max_line_size=104857600)
            ),
            ser AS (
              SELECT CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                     'SERIOUS' AS event_severity,
                     TRY_CAST(json_extract(raw_json, '$.resultsSection.adverseEventsModule.seriousEvents') AS JSON[]) AS items
              FROM src
            ),
            oth AS (
              SELECT CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                     'OTHER' AS event_severity,
                     TRY_CAST(json_extract(raw_json, '$.resultsSection.adverseEventsModule.otherEvents') AS JSON[]) AS items
              FROM src
            ),
            combined AS (SELECT * FROM ser UNION ALL SELECT * FROM oth)
            SELECT
              CAST(nct_id AS VARCHAR) AS nct_id,
              CAST(event_severity AS VARCHAR) AS event_severity,
              CAST(json_extract_string(item, '$.term') AS VARCHAR) AS term,
              CAST(json_extract_string(item, '$.organSystem') AS VARCHAR) AS organ_system,
              CAST(json_extract_string(item, '$.sourceVocabulary') AS VARCHAR) AS source_vocabulary,
              CAST(json_extract_string(item, '$.assessmentType') AS VARCHAR) AS assessment_type,
              CAST(json_extract_string(item, '$.notes') AS VARCHAR) AS notes,
              CAST(json_extract(item, '$.stats') AS VARCHAR) AS stats_json,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM combined, UNNEST(items) AS t(item)
            WHERE nct_id IS NOT NULL AND items IS NOT NULL
        """,
    },
    "ctgov_references": {
        "uri": f"s3://{BUCKET}/active/ctgov_references/",
        "probe_col": "nct_id",
        "btree": ["nct_id", "pmid"],
        "bitmap": ["reference_type"],
        "sql": """
            WITH src AS (
              SELECT raw_json FROM read_csv('{ndjson}', header=false, delim='\t', quote='', escape='',
                                           auto_detect=false, columns={{'raw_json': 'VARCHAR'}},
                                           max_line_size=104857600)
            ),
            arr AS (
              SELECT
                CAST(json_extract_string(raw_json, '$.protocolSection.identificationModule.nctId') AS VARCHAR) AS nct_id,
                TRY_CAST(json_extract(raw_json, '$.protocolSection.referencesModule.references') AS JSON[]) AS items
              FROM src
            )
            SELECT
              CAST(nct_id AS VARCHAR) AS nct_id,
              CAST(json_extract_string(item, '$.pmid') AS VARCHAR) AS pmid,
              CAST(json_extract_string(item, '$.type') AS VARCHAR) AS reference_type,
              CAST(json_extract_string(item, '$.citation') AS VARCHAR) AS citation,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM arr, UNNEST(items) AS t(item)
            WHERE nct_id IS NOT NULL AND items IS NOT NULL
        """,
    },
}

image = modal.Image.debian_slim(python_version="3.12").pip_install(
    "duckdb>=1.5,<2",
    "lancedb>=0.15",
    "pylance>=7",
    "pyarrow>=17",
    "boto3>=1.35",
    "requests>=2.32",
    "psycopg[binary]>=3.2",
    "orjson>=3.10",
).env({"LANCE_BYPASS_SPILLING": "true"})

app = modal.App("clinicaltrials-pipelines", image=image)


# ─────────────────────── R2 / publish / ops helpers (self-contained) ───────────────────────
def _r2_storage_options() -> dict[str, str]:
    endpoint = os.environ.get("R2_ENDPOINT")
    account_id = os.environ.get("R2_ACCOUNT_ID")
    if not endpoint and account_id:
        endpoint = f"https://{account_id}.r2.cloudflarestorage.com"
    if not endpoint:
        raise RuntimeError("Set R2_ENDPOINT or R2_ACCOUNT_ID in the Modal secret.")
    return {
        "aws_access_key_id": os.environ["R2_ACCESS_KEY_ID"],
        "aws_secret_access_key": os.environ["R2_SECRET_ACCESS_KEY"],
        "endpoint": endpoint,
        "region": "auto",
    }


def _s3_client():
    import boto3
    from botocore.config import Config

    so = _r2_storage_options()
    cfg = Config(
        request_checksum_calculation="when_required",
        response_checksum_validation="when_required",
        retries={"max_attempts": 5, "mode": "standard"},
        s3={"addressing_style": "path"},
    )
    return boto3.client(
        "s3", endpoint_url=so["endpoint"],
        aws_access_key_id=so["aws_access_key_id"],
        aws_secret_access_key=so["aws_secret_access_key"],
        region_name="auto", config=cfg,
    )


def _upload_rank(rel: str) -> int:
    if rel.startswith("_versions/"):
        return 4
    if rel.startswith("_transactions/"):
        return 3
    if rel.startswith("_indices/"):
        return 2
    return 1


def _ordered_rels(rels) -> list[str]:
    return sorted(rels, key=lambda r: (_upload_rank(r), r))


def _list_prefix_sizes(s3, prefix: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for o in page.get("Contents", []):
            rel = o["Key"][len(prefix):]
            if rel:
                out[rel] = o["Size"]
    return out


def _local_file_sizes(local_dir: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for root, _dirs, files in os.walk(local_dir):
        for fn in files:
            lp = os.path.join(root, fn)
            rel = os.path.relpath(lp, local_dir).replace(os.sep, "/")
            out[rel] = os.path.getsize(lp)
    return out


def _upload_file_retry(s3, local_path: str, key: str) -> None:
    import time

    last: Exception | None = None
    for attempt in range(1, _R2_PUBLISH_ATTEMPTS + 1):
        try:
            s3.upload_file(local_path, BUCKET, key)
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
            print(f"    upload {key} attempt {attempt}/{_R2_PUBLISH_ATTEMPTS} failed: {str(exc)[:200]}")
            if attempt < _R2_PUBLISH_ATTEMPTS:
                time.sleep(_R2_RETRY_BACKOFF_S * attempt)
    raise RuntimeError(f"upload failed after {_R2_PUBLISH_ATTEMPTS} attempts: {key}: {last}")


def _copy_key_retry(s3, src_key: str, dst_key: str) -> None:
    import time

    last: Exception | None = None
    for attempt in range(1, _R2_PUBLISH_ATTEMPTS + 1):
        try:
            s3.copy_object(Bucket=BUCKET, Key=dst_key, CopySource={"Bucket": BUCKET, "Key": src_key})
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
            print(f"    copy {dst_key} attempt {attempt}/{_R2_PUBLISH_ATTEMPTS} failed: {str(exc)[:200]}")
            if attempt < _R2_PUBLISH_ATTEMPTS:
                time.sleep(_R2_RETRY_BACKOFF_S * attempt)
    raise RuntimeError(f"copy failed after {_R2_PUBLISH_ATTEMPTS} attempts: {src_key} -> {dst_key}: {last}")


def _delete_keys(s3, keys: list[str]) -> int:
    n = 0
    for i in range(0, len(keys), 1000):
        batch = [{"Key": k} for k in keys[i:i + 1000]]
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": batch, "Quiet": True})
        n += len(batch)
    return n


def _delete_prefix(s3, prefix: str) -> int:
    keys: list[str] = []
    n = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for o in page.get("Contents", []):
            keys.append(o["Key"])
            if len(keys) == 1000:
                n += _delete_keys(s3, keys)
                keys = []
    if keys:
        n += _delete_keys(s3, keys)
    return n


def _publish_full_swap(s3, live_prefix: str, local_dir: str) -> int:
    local_sizes = _local_file_sizes(local_dir)
    if not local_sizes:
        raise RuntimeError(f"refusing to publish empty dataset to {live_prefix}")
    staging = live_prefix.rstrip("/") + "__staging/"
    ordered = _ordered_rels(local_sizes)
    staged_before = _list_prefix_sizes(s3, staging)
    up = reused = 0
    for rel in ordered:
        if staged_before.get(rel) == local_sizes[rel]:
            reused += 1
            continue
        _upload_file_retry(s3, os.path.join(local_dir, rel.replace("/", os.sep)), staging + rel)
        up += 1
    stale = [staging + rel for rel in staged_before if rel not in local_sizes]
    if stale:
        _delete_keys(s3, stale)
    staged_after = _list_prefix_sizes(s3, staging)
    if staged_after != local_sizes:
        raise RuntimeError(f"staging verify failed for {staging}: live untouched")
    deleted = _delete_prefix(s3, live_prefix)
    print(f"  swap: deleted {deleted} old obj(s); copying {len(ordered)} -> {live_prefix} (staged {up} up, {reused} reused)")
    for rel in ordered:
        if local_sizes[rel] > _R2_SINGLE_COPY_MAX:
            _upload_file_retry(s3, os.path.join(local_dir, rel.replace("/", os.sep)), live_prefix + rel)
        else:
            _copy_key_retry(s3, staging + rel, live_prefix + rel)
    live_after = _list_prefix_sizes(s3, live_prefix)
    if live_after != local_sizes:
        raise RuntimeError(f"live verify failed after swap for {live_prefix}")
    try:
        _delete_prefix(s3, staging)
    except Exception as exc:  # noqa: BLE001
        print(f"  WARN: staging cleanup failed: {str(exc)[:160]}")
    return len(local_sizes)


def _list_committed_indices(ds) -> list:
    for attr in ("list_indices", "list_indexes"):
        fn = getattr(ds, attr, None)
        if fn is None:
            continue
        try:
            out = []
            for ix in fn():
                if isinstance(ix, dict):
                    out.append({k: ix.get(k) for k in ("name", "type", "fields")})
                else:
                    out.append({"name": getattr(ix, "name", None), "type": str(getattr(ix, "type", None)), "fields": getattr(ix, "fields", None)})
            return out
        except Exception as exc:  # noqa: BLE001
            return [{"error": str(exc)}]
    return []


def _verify_published(uri: str, expected_rows: int, probe_col: str, storage_options: dict) -> dict:
    import lance

    ds = lance.dataset(uri, storage_options=storage_options)
    rows = ds.count_rows()
    if rows != expected_rows:
        raise RuntimeError(f"verify {uri}: R2 rows={rows:,} != local {expected_rows:,}")
    healthy = [i for i in _list_committed_indices(ds) if "error" not in i]
    if rows > 0:
        probe = ds.scanner(filter=f"{probe_col} IS NOT NULL", columns=[probe_col], limit=1, prefilter=True).to_table().num_rows
        if probe < 1:
            raise RuntimeError(f"verify {uri}: probe on {probe_col} returned 0 rows")
    return {"rows": rows, "cols": len(ds.schema), "indices": len(healthy)}


def _record_run(phase, table_name, dataset_uri, snapshot_date, pages_done, rows, indices_count,
                status, error, started_at, completed_at) -> None:
    import psycopg

    dsn = os.environ.get("HQX_DB_URL_POOLED")
    if not dsn:
        print("WARN: HQX_DB_URL_POOLED not set; skipping ops.* write.")
        return
    try:
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ops.clinicaltrials_runs
                    (feed, phase, table_name, dataset_uri, snapshot_date, pages_done,
                     rows_processed, indices_count, status, error, started_at, completed_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (FEED, phase, table_name, dataset_uri, snapshot_date, pages_done,
                 rows, indices_count, status, error, started_at, completed_at),
            )
            conn.commit()
    except Exception as exc:  # noqa: BLE001
        print(f"WARN: ops.* write failed: {exc}")


def _post_callback(url, payload, attempts: int = 3) -> None:
    if not url:
        return
    import time
    import requests

    for i in range(attempts):
        try:
            resp = requests.post(url, json=payload, timeout=30)
            if resp.status_code < 300:
                return
        except Exception as exc:  # noqa: BLE001
            print(f"Callback attempt {i + 1} failed: {exc}")
        time.sleep(2 * (i + 1))


def _ascii_json_line(obj: dict) -> bytes:
    """Emit guaranteed single-line ASCII JSON (zero raw newlines/tabs/non-ASCII)."""
    import orjson

    raw = orjson.dumps(obj)
    # Ensure zero literal tabs/newlines (orjson already escapes \n, \r, \t inside strings).
    return raw.replace(b"\t", b"\\t").replace(b"\n", b"\\n").replace(b"\r", b"\\r") + b"\n"


def _process_ndjson_batch(con, ndjson_path: str, created: dict[str, bool], local_root: str) -> None:
    import lance

    lit = ndjson_path.replace("'", "''")
    for tname, cfg in TABLES.items():
        sql = cfg["sql"].format(ndjson=lit)
        local_ds = os.path.join(local_root, tname)
        rel = con.sql(sql)
        reader = rel.to_arrow_reader(MAX_ROWS_PER_FILE)
        batches_written = 0
        # Only create/append if we have at least 1 row so empty child batches don't write empty fragments
        for batch in reader:
            if batch.num_rows == 0:
                continue
            import pyarrow as pa
            tbl = pa.Table.from_batches([batch], schema=batch.schema)
            mode = "append" if created[tname] else "create"
            lance.write_dataset(
                tbl, local_ds, schema=batch.schema, mode=mode,
                data_storage_version=DATA_STORAGE_VERSION,
                max_rows_per_file=MAX_ROWS_PER_FILE,
                max_bytes_per_file=MAX_BYTES_PER_FILE,
            )
            created[tname] = True
            batches_written += batch.num_rows
        if batches_written:
            print(f"    [{tname}] +{batches_written:,} rows")


def _build_indexes_local(local_ds: str, tname: str) -> list[str]:
    import lance

    cfg = TABLES[tname]
    ds = lance.dataset(local_ds)
    built: list[str] = []
    for col in cfg["btree"]:
        try:
            ds.create_scalar_index(col, index_type="BTREE", replace=True)
            built.append(f"BTREE:{col}")
        except Exception as exc:  # noqa: BLE001
            print(f"    WARN BTREE {tname}.{col}: {exc}")
    for col in cfg["bitmap"]:
        try:
            ds.create_scalar_index(col, index_type="BITMAP", replace=True)
            built.append(f"BITMAP:{col}")
        except Exception as exc:  # noqa: BLE001
            print(f"    WARN BITMAP {tname}.{col}: {exc}")
    return built


@app.function(secrets=[modal.Secret.from_name("hqx-postgres")], timeout=60 * 5)
def apply_state_schema() -> dict:
    import psycopg

    dsn = os.environ["HQX_DB_URL_POOLED"]
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(OPS_DDL)
        conn.commit()
    return {"status": "success", "table": "ops.clinicaltrials_runs"}


@app.function(
    secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("hqx-postgres")],
    timeout=60 * 180,
    memory=32768,
    cpu=8.0,
    ephemeral_disk=524288,
    retries=2,
)
def refresh_all(
    snapshot_date: str | None = None,
    max_pages: int = 0,
    trigger_callback_url: str | None = None,
) -> dict:
    """Paginate the full ClinicalTrials.gov v2 corpus with R2 checkpointing and publish 9 Lance datasets."""
    import datetime as dt
    import gzip
    import json
    import shutil
    import time

    import duckdb
    import lance
    import requests

    started_at = dt.datetime.now(dt.timezone.utc)
    snap = snapshot_date or started_at.strftime("%Y-%m-%d")
    ckpt_prefix = f"staging/ctgov_v2_checkpoints/{snap}/"

    os.makedirs(SCRATCH_DIR, exist_ok=True)
    local_root = os.path.join(SCRATCH_DIR, "lance")
    shutil.rmtree(local_root, ignore_errors=True)
    os.makedirs(local_root, exist_ok=True)
    ndjson_path = os.path.join(SCRATCH_DIR, "batch.ndjson")
    duck_spill = os.path.join(SCRATCH_DIR, "duckdb_spill")
    os.makedirs(duck_spill, exist_ok=True)

    s3 = _s3_client()
    so = _r2_storage_options()
    created: dict[str, bool] = {t: False for t in TABLES}

    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute("SET enable_progress_bar=false;")
    con.execute("SET memory_limit='20GB';")
    con.execute("SET preserve_insertion_order=false;")
    con.execute(f"SET temp_directory='{duck_spill}';")

    session = requests.Session()
    session.headers.update({
        "User-Agent": USER_AGENT,
        "Accept": "application/json",
        "Accept-Encoding": "gzip",
    })

    # 1. Check for existing R2 checkpoints to resume cleanly
    cursor_key = ckpt_prefix + "cursor.json"
    existing_batches = sorted(
        k for k in _list_prefix_sizes(s3, ckpt_prefix) if k.startswith("batch_") and k.endswith(".ndjson.gz")
    )
    next_token: str | None = None
    next_batch_idx = 0
    pages_done = 0
    studies_total = 0
    resume_done = False

    try:
        cur_obj = s3.get_object(Bucket=BUCKET, Key=cursor_key)
        cur_data = json.loads(cur_obj["Body"].read().decode("utf-8"))
        next_token = cur_data.get("next_page_token")
        next_batch_idx = int(cur_data.get("next_batch_idx", 0))
        pages_done = int(cur_data.get("pages_done", 0))
        resume_done = bool(cur_data.get("completed", False))
        print(f"[RESUME] Found cursor for {snap}: pages_done={pages_done}, next_batch_idx={next_batch_idx}, completed={resume_done}, batches={len(existing_batches)}")
    except Exception:
        print(f"[COLD START] Starting fresh ClinicalTrials.gov v2 ingest for snapshot={snap}")

    # Replay already-checkpointed batches into local Lance
    for rel in existing_batches:
        gz_path = os.path.join(SCRATCH_DIR, rel)
        s3.download_file(BUCKET, ckpt_prefix + rel, gz_path)
        cnt = 0
        with gzip.open(gz_path, "rb") as gz, open(ndjson_path, "wb") as out:
            for line in gz:
                out.write(line)
                cnt += 1
        os.remove(gz_path)
        print(f"  [REPLAY {rel}] {cnt:,} studies")
        _process_ndjson_batch(con, ndjson_path, created, local_root)
        os.remove(ndjson_path)
        studies_total += cnt

    # 2. Fetch remaining pages with rate governor (<=44 req/min)
    def fetch_page(page_token: str | None) -> dict:
        params: dict[str, str | int] = {"pageSize": PAGE_SIZE}
        if page_token is None:
            params["countTotal"] = "true"
        else:
            params["pageToken"] = page_token
        backoffs = [10, 25, 60, 120, 240, 300]
        for attempt in range(MAX_RETRIES):
            try:
                resp = session.get(API_BASE, params=params, timeout=(20, 90))
                if resp.status_code == 200:
                    return resp.json()
                if resp.status_code in (403, 429) or resp.status_code >= 500:
                    ra = resp.headers.get("Retry-After")
                    wait_s = max(backoffs[min(attempt, len(backoffs) - 1)], int(ra) if ra and ra.isdigit() else 0)
                    print(f"  WARN HTTP {resp.status_code} (attempt {attempt + 1}/{MAX_RETRIES}); backing off {wait_s}s")
                    time.sleep(wait_s)
                    continue
                resp.raise_for_status()
            except requests.RequestException as exc:
                wait_s = backoffs[min(attempt, len(backoffs) - 1)]
                print(f"  WARN request error (attempt {attempt + 1}/{MAX_RETRIES}): {exc}; sleeping {wait_s}s")
                time.sleep(wait_s)
        raise RuntimeError(f"Failed to fetch CT.gov page after {MAX_RETRIES} attempts (token={page_token})")

    if not resume_done:
        batch_studies = 0
        pages_in_batch = 0
        last_req_ts = 0.0
        target_total = None
        out_f = open(ndjson_path, "wb")
        try:
            while True:
                if max_pages > 0 and pages_done >= max_pages:
                    print(f"Reached max_pages={max_pages}; stopping pagination.")
                    break
                elapsed = time.monotonic() - last_req_ts
                if elapsed < MIN_REQUEST_INTERVAL:
                    time.sleep(MIN_REQUEST_INTERVAL - elapsed)
                last_req_ts = time.monotonic()
                data = fetch_page(next_token)
                if target_total is None and data.get("totalCount") is not None:
                    target_total = int(data["totalCount"])
                    print(f"CT.gov reported totalCount={target_total:,}")
                studies = data.get("studies") or []
                for s in studies:
                    out_f.write(_ascii_json_line(s))
                n_s = len(studies)
                batch_studies += n_s
                studies_total += n_s
                pages_done += 1
                pages_in_batch += 1
                next_token = data.get("nextPageToken")
                done = not next_token or (max_pages > 0 and pages_done >= max_pages)

                if pages_done % 10 == 0 or done:
                    pct = f" ({100 * studies_total / target_total:.1f}%)" if target_total else ""
                    print(f"  page {pages_done}: +{n_s} | total_studies={studies_total:,}{pct}")

                if pages_in_batch >= BATCH_PAGES or done:
                    out_f.close()
                    if batch_studies > 0:
                        rel = f"batch_{next_batch_idx:04d}.ndjson.gz"
                        gz_path = os.path.join(SCRATCH_DIR, rel)
                        with open(ndjson_path, "rb") as fin, gzip.open(gz_path, "wb", compresslevel=6) as gout:
                            shutil.copyfileobj(fin, gout, length=1 << 20)
                        _upload_file_retry(s3, gz_path, ckpt_prefix + rel)
                        os.remove(gz_path)
                        print(f"  [BATCH {next_batch_idx:04d}] checkpointed {batch_studies:,} studies; transforming into Lance...")
                        _process_ndjson_batch(con, ndjson_path, created, local_root)
                        os.remove(ndjson_path)
                        next_batch_idx += 1
                    s3.put_object(
                        Bucket=BUCKET,
                        Key=cursor_key,
                        Body=json.dumps({
                            "next_page_token": next_token,
                            "next_batch_idx": next_batch_idx,
                            "pages_done": pages_done,
                            "studies_total": studies_total,
                            "completed": done,
                        }).encode("utf-8"),
                        ContentType="application/json",
                    )
                    batch_studies = 0
                    pages_in_batch = 0
                    if done:
                        break
                    out_f = open(ndjson_path, "wb")
        finally:
            if not out_f.closed:
                out_f.close()

    con.close()

    # 3. Build indexes locally, publish via staged-swap, and verify fresh from R2
    summary: dict[str, dict] = {}
    for tname, cfg in TABLES.items():
        t_started = dt.datetime.now(dt.timezone.utc)
        local_ds = os.path.join(local_root, tname)
        uri = cfg["uri"]
        prefix = uri.split(f"s3://{BUCKET}/", 1)[1]
        if not created[tname]:
            print(f"[{tname}] SKIP (0 rows)")
            continue
        try:
            ds_local = lance.dataset(local_ds)
            local_rows = ds_local.count_rows()
            print(f"[{tname}] building indexes on {local_rows:,} rows...")
            built = _build_indexes_local(local_ds, tname)
            print(f"[{tname}] publishing staged-swap -> {uri}")
            _publish_full_swap(s3, prefix, local_ds)
            v = _verify_published(uri, local_rows, cfg["probe_col"], so)
            print(f"[{tname}] VERIFIED OK: {v} | built={built}")
            summary[tname] = {**v, "uri": uri}
            _record_run("publish", tname, uri, snap, pages_done, v["rows"], v["indices"],
                        "success", None, t_started, dt.datetime.now(dt.timezone.utc))
        except Exception as exc:  # noqa: BLE001
            _record_run("publish", tname, uri, snap, pages_done, 0, 0,
                        "error", str(exc)[:2000], t_started, dt.datetime.now(dt.timezone.utc))
            raise

    # 4. Clean up R2 checkpoints only after ALL 9 tables pass _verify_published
    if max_pages == 0:
        try:
            deleted = _delete_prefix(s3, ckpt_prefix)
            print(f"Cleaned up {deleted} checkpoint objects under {ckpt_prefix}")
        except Exception as exc:  # noqa: BLE001
            print(f"WARN: checkpoint cleanup failed: {exc}")

    shutil.rmtree(SCRATCH_DIR, ignore_errors=True)
    result = {
        "status": "success",
        "feed": FEED,
        "snapshot_date": snap,
        "pages_done": pages_done,
        "studies_total": studies_total,
        "tables": summary,
    }
    _post_callback(trigger_callback_url, result)
    return result
