import argparse
import os
from pathlib import Path
from typing import Any

import psycopg
import pyarrow.parquet as pq
from psycopg import Connection, sql

_COLUMN_SCHEMA: dict[str, list[str]] = {
    "person_mentions": [
        "mention_id",
        "source_system",
        "source_record_id",
        "nhs_number",
        "given_name",
        "family_name",
        "full_name_norm",
        "dob",
        "postcode",
        "phone",
        "given_name_norm",
        "family_name_norm",
        "given_initial",
        "family_soundex",
        "_er_batch_id",
        "_er_processed_at",
    ],
    "entity_match_edges": [
        "mention_id_a",
        "mention_id_b",
        "match_rule",
        "confidence_score",
        "matched_rules",
        "merge_status",
        "_er_batch_id",
        "_er_processed_at",
    ],
    "person_link_map": [
        "mention_id",
        "source_system",
        "source_record_id",
        "person_id",
        "cluster_size",
        "max_edge_confidence",
        "_er_batch_id",
        "_er_processed_at",
    ],
    "person_profiles": [
        "person_id",
        "nhs_number",
        "dob",
        "given_name",
        "family_name",
        "full_name_norm",
        "postcode",
        "phone",
        "mention_count",
        "agencies_involved",
        "agency_count",
        "last_seen_at",
        "max_match_confidence",
        "has_pending_review",
        "_gold_processed_at",
        "_gold_batch_id",
    ],
    "triage_queue": [
        "person_id",
        "nhs_number",
        "dob",
        "given_name",
        "family_name",
        "full_name_norm",
        "postcode",
        "phone",
        "mention_count",
        "agencies_involved",
        "agency_count",
        "last_seen_at",
        "max_match_confidence",
        "has_pending_review",
        "cad_incident_count",
        "open_cad_count",
        "immediate_cad_count",
        "has_officer_safety_warning",
        "latest_cad_priority",
        "latest_cad_status",
        "latest_cad_category",
        "latest_cad_notes",
        "nhs_encounter_count",
        "highest_acuity_band",
        "has_active_care_plan",
        "latest_response_guidance",
        "crisis_team_phone",
        "latest_diagnosis_summary",
        "current_medications",
        "nhs_markings",
        "la_case_count",
        "has_active_safeguarding",
        "highest_alert_level",
        "risk_categories",
        "is_la_restricted",
        "lead_social_worker",
        "latest_la_case_notes",
        "risk_score",
        "risk_factors",
        "required_markings",
        "risk_tier",
        "_gold_processed_at",
        "_gold_batch_id",
    ],
}


def serve(conn: Connection[Any], gold_dir: Path) -> dict[str, int]:
    # Validate and stage all tables before acquiring TRUNCATE locks in Postgres
    staged_rows: dict[str, list[dict[str, Any]]] = {}
    for table_name, columns in _COLUMN_SCHEMA.items():
        parquet_path = gold_dir / table_name
        if not parquet_path.exists():
            raise FileNotFoundError(f"Gold dataset not found: {parquet_path}")
        staged_rows[table_name] = (
            pq.read_table(parquet_path).select(columns).to_pylist()
        )

    truncate_targets = sql.SQL(", ").join(
        sql.SQL("{}.{}").format(sql.Identifier("serving"), sql.Identifier(table_name))
        for table_name in _COLUMN_SCHEMA
    )
    truncate_sql = sql.SQL("TRUNCATE TABLE {}").format(truncate_targets)

    row_counts: dict[str, int] = {}
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        cur.execute(truncate_sql)

        for table_name, columns in _COLUMN_SCHEMA.items():
            col_idents = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
            copy_sql = sql.SQL("COPY {}.{} ({}) FROM STDIN").format(
                sql.Identifier("serving"),
                sql.Identifier(table_name),
                col_idents,
            )
            rows = staged_rows[table_name]
            with cur.copy(copy_sql) as copy:
                for row in rows:
                    copy.write_row(tuple(row[c] for c in columns))
            row_counts[table_name] = len(rows)

    return row_counts


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="pipelines.serve",
        description="Load Gold Parquet tables into PostgreSQL serving schema",
    )
    parser.add_argument("--gold-dir", type=Path, required=True)
    parser.add_argument(
        "--database-url",
        default=None,
        help="Postgres connection URL (defaults to DATABASE_URL env var)",
    )
    args = parser.parse_args()

    database_url = args.database_url or os.environ.get("DATABASE_URL")
    if not database_url:
        raise RuntimeError(
            "DATABASE_URL is not set and --database-url was not provided"
        )

    with psycopg.connect(database_url) as conn:
        counts = serve(conn, args.gold_dir)

    print(f"\nLoaded Gold tables into Postgres (gold_dir={args.gold_dir})")
    print("-" * 44)
    for table_name, count in counts.items():
        print(f"serving.{table_name:<26} {count:>8,}")
    print("-" * 44)


if __name__ == "__main__":
    main()
