"""SAM.gov Contract Opportunities non-destructive raw landing + archived delta ingest.

Streams untouched, byte-identical upstream CSV extracts into date-stamped R2
``landing/`` prefixes first, materializes a verbatim 47-column raw Lance mirror,
and appends ONLY genuinely new ``NoticeId`` rows into ``s3://data-sink/sam-gov-opps/archived/``
without deleting or overwriting existing historical fiscal years (FY2019–FY2025+).

    doppler run --project core-x --config prd -- \\
      .venv/bin/python3 pipelines/sam_gov/sam_opps_archived_delta.py --fy-list 2026,2027
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import subprocess
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
import duckdb
import lance
import psycopg
import requests


def get_secret(key: str) -> str:
    val = os.environ.get(key)
    if val:
        return val.strip()
    return subprocess.check_output(
        ["doppler", "secrets", "get", key, "--project", "core-x", "--config", "prd", "--plain"],
        text=True,
    ).strip()


ARCHIVE_URL_TMPL = (
    "https://s3.amazonaws.com/falextracts/"
    "Contract%20Opportunities/Archived%20Data/FY{fy}_archived_opportunities.csv"
)
ACTIVE_CSV_URL = (
    "https://sam.gov/api/prod/fileextractservices/v1/api/download/"
    "Contract%20Opportunities/datagov/ContractOpportunitiesFullCSV.csv?privacy=Public"
)

TRANSFORM_SQL = """
WITH raw AS (
    SELECT * FROM read_csv('__CSV_PATH__', all_varchar = true, header = true,
                           sample_size = -1, ignore_errors = true)
)
SELECT
    nullif(trim("NoticeId"), '')                 AS notice_id,
    nullif(trim("Title"), '')                    AS title,
    nullif(trim("Sol#"), '')                     AS solicitation_number,
    nullif(trim("Department/Ind.Agency"), '')    AS department_agency,
    nullif(trim("Sub-Tier"), '')                 AS sub_tier,
    nullif(trim("FPDS Code"), '')                AS fpds_code,
    nullif(trim("Office"), '')                   AS office,
    TRY_CAST("PostedDate" AS TIMESTAMP)          AS posted_date,
    nullif(trim("Type"), '')                     AS notice_type,
    nullif(trim("BaseType"), '')                 AS base_type,
    nullif(trim("ArchiveType"), '')              AS archive_type,
    TRY_CAST("ArchiveDate" AS DATE)              AS archive_date,
    nullif(trim("SetASideCode"), '')             AS set_aside_code,
    nullif(trim("SetASide"), '')                 AS set_aside,
    TRY_CAST("ResponseDeadLine" AS TIMESTAMPTZ)  AS response_deadline,
    nullif(trim("NaicsCode"), '')                AS naics_code,
    nullif(trim("ClassificationCode"), '')       AS classification_code,
    nullif(trim("PopCity"), '')                  AS pop_city,
    nullif(trim("PopState"), '')                 AS pop_state,
    nullif(trim("PopZip"), '')                   AS pop_zip,
    nullif(trim("PopCountry"), '')               AS pop_country,
    nullif(trim("Active"), '')                   AS active,
    nullif(trim("AwardNumber"), '')              AS award_number,
    TRY_CAST("AwardDate" AS DATE)                AS award_date,
    TRY_CAST(replace(replace("Award$", '$', ''), ',', '') AS DOUBLE) AS award_amount,
    nullif(trim("Awardee"), '')                  AS awardee,
    nullif(trim("PrimaryContactFullname"), '')   AS primary_contact_fullname,
    nullif(trim("PrimaryContactEmail"), '')      AS primary_contact_email,
    nullif(trim("PrimaryContactPhone"), '')      AS primary_contact_phone,
    nullif(trim("OrganizationType"), '')         AS organization_type,
    nullif(trim("State"), '')                    AS vendor_state,
    nullif(trim("City"), '')                     AS vendor_city,
    nullif(trim("ZipCode"), '')                  AS vendor_zip,
    nullif(trim("CountryCode"), '')              AS vendor_country,
    nullif(trim("AdditionalInfoLink"), '')       AS additional_info_link,
    nullif(trim("Link"), '')                     AS link,
    nullif(trim("Description"), '')              AS description,
    '__FY__'                                     AS source_fy
FROM raw
WHERE nullif(trim("NoticeId"), '') IS NOT NULL
"""


def download_raw_and_upload(s3, bucket: str, sources: list[tuple[str, str, Path, str]]) -> None:
    xfer = TransferConfig(
        multipart_threshold=64 * 1024 * 1024,
        multipart_chunksize=64 * 1024 * 1024,
        max_concurrency=4,
    )
    for label, url, local_path, r2_key in sources:
        if not (local_path.exists() and local_path.stat().st_size > 1_000_000):
            print(f"[{label}] streaming raw bytes from {url} ...", flush=True)
            with requests.get(url, stream=True, timeout=(30, 1800)) as r:
                r.raise_for_status()
                with open(local_path, "wb") as fh:
                    for chunk in r.iter_content(chunk_size=1 << 20):
                        if chunk:
                            fh.write(chunk)
        local_sz = local_path.stat().st_size
        need_upload = True
        try:
            hd = s3.head_object(Bucket=bucket, Key=r2_key)
            if hd["ContentLength"] == local_sz:
                need_upload = False
        except Exception:
            pass

        if need_upload:
            print(f"[{label}] uploading byte-identical raw file -> s3://{bucket}/{r2_key} ...", flush=True)
            s3.upload_file(str(local_path), bucket, r2_key, Config=xfer)
            hd = s3.head_object(Bucket=bucket, Key=r2_key)
            assert hd["ContentLength"] == local_sz, f"Size mismatch for {r2_key}"


def transcode_cp1252_to_utf8(src: Path, dst: Path) -> None:
    if dst.exists() and dst.stat().st_size >= src.stat().st_size:
        return
    with open(src, "rb") as fin, open(dst, "wb") as fout:
        while True:
            chunk = fin.read(4 << 20)
            if not chunk:
                break
            fout.write(chunk.decode("cp1252", errors="replace").encode("utf-8"))


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--fy-list", default="2026,2027", help="Comma-separated archived fiscal years to delta-ingest")
    p.add_argument("--snapshot-date", default=dt.date.today().isoformat())
    p.add_argument("--scratch-dir", default="/tmp/sam_stage1b_raw")
    p.add_argument("--bucket", default="data-sink")
    p.add_argument("--raw-lance-uri", default="s3://data-sink/active/sam_opps_raw_fy26_fy27/")
    p.add_argument("--archived-uri", default="s3://data-sink/sam-gov-opps/archived/")
    args = p.parse_args()

    fys = [x.strip() for x in args.fy_list.split(",") if x.strip()]
    raw_dir = Path(args.scratch_dir)
    raw_dir.mkdir(parents=True, exist_ok=True)
    snap = args.snapshot_date
    started_at = dt.datetime.now(dt.timezone.utc)

    r2_key_id = get_secret("R2_ACCESS_KEY_ID")
    r2_secret = get_secret("R2_SECRET_ACCESS_KEY")
    r2_endpoint = get_secret("R2_ENDPOINT")
    dsn = get_secret("HQX_DB_URL_POOLED")

    so = {
        "aws_access_key_id": r2_key_id,
        "aws_secret_access_key": r2_secret,
        "endpoint": r2_endpoint,
        "region": "auto",
    }
    s3 = boto3.client(
        "s3",
        endpoint_url=r2_endpoint,
        aws_access_key_id=r2_key_id,
        aws_secret_access_key=r2_secret,
        region_name="auto",
        config=Config(request_checksum_calculation="when_required", response_checksum_validation="when_required"),
    )

    sources: list[tuple[str, str, Path, str]] = []
    for fy in fys:
        fn = f"FY{fy}_archived_opportunities.csv"
        sources.append((
            f"FY{fy}_archived",
            ARCHIVE_URL_TMPL.format(fy=fy),
            raw_dir / fn,
            f"landing/sam-gov/contract-opportunities/archived-data/{snap}/{fn}",
        ))
    sources.append((
        "Active_FullCSV",
        ACTIVE_CSV_URL,
        raw_dir / "ContractOpportunitiesFullCSV.csv",
        f"landing/sam-gov/contract-opportunities/datagov/{snap}/ContractOpportunitiesFullCSV.csv",
    ))

    download_raw_and_upload(s3, args.bucket, sources)

    utf8_paths: list[tuple[str, Path]] = []
    for fy in fys:
        src = raw_dir / f"FY{fy}_archived_opportunities.csv"
        dst = raw_dir / f"utf8_FY{fy}.csv"
        transcode_cp1252_to_utf8(src, dst)
        utf8_paths.append((fy, dst))

    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=4;")
    con.execute(f"PRAGMA temp_directory='{raw_dir}/duckdb_spill';")
    con.execute("SET TimeZone = 'America/New_York';")

    for idx, (fy, path) in enumerate(utf8_paths):
        mode = "overwrite" if idx == 0 else "append"
        tbl = con.execute(f"""
            SELECT *, '{fy}'::VARCHAR AS source_fy, DATE '{snap}' AS snapshot_date
            FROM read_csv('{path}', all_varchar = true, header = true, sample_size = -1, ignore_errors = true)
        """).to_arrow_table()
        # Lance reserves '.' for nested struct paths (e.g. Department/Ind.Agency)
        tbl = tbl.rename_columns([c.replace(".", "_") for c in tbl.column_names])
        lance.write_dataset(
            tbl,
            args.raw_lance_uri,
            mode=mode,
            data_storage_version="2.0",
            max_rows_per_file=10_000,
            storage_options=so,
        )
        print(f"[raw_lance FY{fy}] {mode} {tbl.num_rows:,} rows -> {args.raw_lance_uri}", flush=True)
        del tbl

    arch_ds = lance.dataset(args.archived_uri, storage_options=so)
    before_rows = arch_ds.count_rows()
    fy_in = ",".join(f"'{fy}'" for fy in fys)
    existing_nids_tbl = arch_ds.to_table(columns=["notice_id"], filter=f"source_fy IN ({fy_in})")
    con.register("existing_nids", existing_nids_tbl)

    unions = " UNION ALL ".join(
        f"({TRANSFORM_SQL.replace('__CSV_PATH__', str(path)).replace('__FY__', fy)})"
        for fy, path in utf8_paths
    )
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE shaped_delta AS
        WITH combined AS ({unions}),
        deduped AS (
            SELECT *, row_number() OVER (PARTITION BY notice_id ORDER BY source_fy DESC) AS _rn
            FROM combined
        )
        SELECT * EXCLUDE (_rn) FROM deduped WHERE _rn = 1
    """)

    equip_parquet = raw_dir / "archived_equip_notices.parquet"
    con.execute(f"""
        COPY (
            SELECT notice_id, solicitation_number, naics_code, classification_code,
                   title, posted_date, link, notice_type, response_deadline, source_fy
            FROM shaped_delta
            WHERE naics_code IN ('532412', '532490', '532310', '532120')
               OR classification_code LIKE 'W0%'
        ) TO '{equip_parquet}' (FORMAT PARQUET)
    """)

    delta_tbl = con.execute("""
        SELECT s.* FROM shaped_delta s
        WHERE NOT EXISTS (SELECT 1 FROM existing_nids e WHERE e.notice_id = s.notice_id)
    """).to_arrow_table()
    fy_counts = dict(con.execute("""
        SELECT s.source_fy, count(*) FROM shaped_delta s
        WHERE NOT EXISTS (SELECT 1 FROM existing_nids e WHERE e.notice_id = s.notice_id)
        GROUP BY 1
    """).fetchall())

    delta_rows = delta_tbl.num_rows
    if delta_rows > 0:
        lance.write_dataset(
            delta_tbl.cast(arch_ds.schema),
            args.archived_uri,
            mode="append",
            data_storage_version="2.0",
            max_rows_per_file=10_000,
            storage_options=so,
        )

    after_rows = lance.dataset(args.archived_uri, storage_options=so).count_rows()
    assert after_rows == before_rows + delta_rows
    con.close()

    completed_at = dt.datetime.now(dt.timezone.utc)
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        for fy in fys:
            cur.execute(
                """
                INSERT INTO ops.sam_opps_archived_runs
                    (feed, source_fy, rows_processed, status, error, started_at, completed_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                ("sam_opps_archived_delta", fy, int(fy_counts.get(fy, 0)), "success", None, started_at, completed_at),
            )
        conn.commit()

    for csv_p in raw_dir.glob("*.csv"):
        csv_p.unlink()
    print(f"DONE: appended {delta_rows:,} new archived rows (total={after_rows:,}).", flush=True)


if __name__ == "__main__":
    main()
