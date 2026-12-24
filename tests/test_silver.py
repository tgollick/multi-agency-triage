from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pipelines.cleaning import (
    normalise_enums,
    normalise_phone,
    normalise_postcode,
    parse_bool,
    parse_name_parts,
    valid_nhs_digits,
)
from pipelines.silver import (
    CAD_PRIORITY_MAP,
    run_silver_layer,
    transform_cad_police,
    transform_la_safeguarding,
    transform_nhs_111,
)

# ---------------------------------------------------------------------------
# 1. Cleaning Primitives
# ---------------------------------------------------------------------------


def test_cleaning_primitives(spark: SparkSession) -> None:
    schema = T.StructType(
        [
            T.StructField("id", T.StringType(), False),
            T.StructField("nhs", T.StringType(), True),
            T.StructField("postcode", T.StringType(), True),
            T.StructField("phone", T.StringType(), True),
            T.StructField("name", T.StringType(), True),
            T.StructField("priority", T.StringType(), True),
            T.StructField("flag", T.StringType(), True),
        ]
    )
    rows = [
        (
            "valid",
            "943 476 5919",
            "po53ab",
            "+44 7700 900123",
            "SMITH, Jane Marie",
            "grade 1",
            "yes",
        ),
        (
            "bad_check_digit",
            "9434765918",
            "NOT_A_PC",
            "12345",
            "Bob Jones",
            "grade-2",
            "FALSE",
        ),
        (
            "all_same_nhs",
            "1111111111",
            "  ",
            None,
            "Madonna",
            "UNKNOWN_GRADE",
            "maybe",
        ),
    ]
    df = spark.createDataFrame(rows, schema=schema)
    res = {
        r["id"]: r
        for r in df.select(
            "id",
            valid_nhs_digits(F.col("nhs")).alias("nhs"),
            normalise_postcode(F.col("postcode")).alias("postcode"),
            normalise_phone(F.col("phone")).alias("phone"),
            parse_name_parts(F.col("name")).alias("name"),
            normalise_enums(F.col("priority"), CAD_PRIORITY_MAP).alias("priority"),
            parse_bool(F.col("flag")).alias("flag"),
        ).collect()
    }

    assert res["valid"]["nhs"] == "9434765919"
    assert res["valid"]["postcode"] == "PO5 3AB"
    assert res["valid"]["phone"] == "07700900123"
    assert res["valid"]["name"]["given_name"] == "Jane"
    assert res["valid"]["name"]["family_name"] == "SMITH"
    assert res["valid"]["name"]["full_name_norm"] == "JANE MARIE SMITH"
    assert res["valid"]["priority"] == "IMMEDIATE"
    assert res["valid"]["flag"] is True

    assert res["bad_check_digit"]["nhs"] is None
    assert res["bad_check_digit"]["postcode"] is None
    assert res["bad_check_digit"]["phone"] is None
    assert res["bad_check_digit"]["name"]["given_name"] == "Bob"
    assert res["bad_check_digit"]["name"]["family_name"] == "Jones"
    assert res["bad_check_digit"]["priority"] == "PRIORITY"
    assert res["bad_check_digit"]["flag"] is False

    assert res["all_same_nhs"]["nhs"] is None
    assert res["all_same_nhs"]["postcode"] is None
    assert res["all_same_nhs"]["name"]["given_name"] == "Madonna"
    assert res["all_same_nhs"]["name"]["family_name"] is None
    assert res["all_same_nhs"]["priority"] is None
    assert res["all_same_nhs"]["flag"] is None


# ---------------------------------------------------------------------------
# 2. Feed Builders (Reusable for Unit + Integration Tests)
# ---------------------------------------------------------------------------


def _sample_cad_df(spark: SparkSession):
    schema = T.StructType(
        [
            T.StructField("cad_ref", T.StringType(), True),
            T.StructField("call_received_at", T.StringType(), True),
            T.StructField("updated_at", T.StringType(), True),
            T.StructField("caller_type", T.StringType(), True),
            T.StructField("subject_name", T.StringType(), True),
            T.StructField("subject_dob", T.StringType(), True),
            T.StructField("nhs_number_if_known", T.StringType(), True),
            T.StructField("contact_phone", T.StringType(), True),
            T.StructField("location_text", T.StringType(), True),
            T.StructField("postcode", T.StringType(), True),
            T.StructField("cad_priority", T.StringType(), True),
            T.StructField("intel_marker", T.StringType(), True),
            T.StructField("incident_category", T.StringType(), True),
            T.StructField("cad_status", T.StringType(), True),
            T.StructField("cad_notes", T.StringType(), True),
            T.StructField("_source_file", T.StringType(), True),
            T.StructField("_batch_id", T.StringType(), True),
            T.StructField("_source_system", T.StringType(), True),
            T.StructField("_ingested_at", T.TimestampType(), True),
        ]
    )
    ingested = datetime(2026, 12, 13, 10, 0, tzinfo=UTC)
    rows = [
        # CAD-001 Rev 1 (older)
        (
            "CAD-001",
            "2026-12-13T08:00:00Z",
            "2026-12-13T08:05:00Z",
            "SELF",
            "Jon Smyth",
            "11-Mar-1994",
            "943 476 5919",
            "+44 7700 900111",
            "14 Elm Grove",
            "po53ab",
            "Priority",
            "NONE",
            "WELFARE_CONCERN",
            "OPEN",
            "Initial call",
            "file://cad.csv",
            "20261213",
            "police_cad",
            ingested,
        ),
        # CAD-001 Rev 2 (latest — should win)
        (
            "CAD-001",
            "2026-12-13T08:00:00Z",
            "2026-12-13T08:20:00Z",
            "GP_SURGERY",
            "SMITH, Jane Marie",
            "1994-03-11",
            "9434765919",
            "07700 900111",
            "14 Elm Grove",
            "PO5 3AB",
            "IMMEDIATE",
            "NONE",
            "DOMESTIC_NON_CRIME",
            "HANDOFF_PENDING",
            "Escalated",
            "file://cad.csv",
            "20261213",
            "police_cad",
            ingested,
        ),
        # CAD-002 (dirty non-blank fields -> dq_flags; blank/None -> no false flags)
        (
            "CAD-002",
            "2026-12-13T09:00:00Z",
            "not-a-ts",
            "SELF",
            "Bob Jones",
            "99/99/9999",
            "9434765918",
            "bad-phone",
            "High St",
            "INVALID",
            "BOGUS_PRIORITY",
            "OFFICER_SAFETY_WARNING",
            "MENTAL_HEALTH",
            "OPEN",
            None,
            "file://cad.csv",
            "20261213",
            "police_cad",
            ingested,
        ),
    ]
    return spark.createDataFrame(rows, schema=schema)


def _sample_nhs_df(spark: SparkSession):
    schema = T.StructType(
        [
            T.StructField("encounter_id", T.StringType(), True),
            T.StructField("triage_timestamp", T.StringType(), True),
            T.StructField("ingested_at", T.StringType(), True),
            T.StructField("source_system", T.StringType(), True),
            T.StructField(
                "patient",
                T.StructType(
                    [
                        T.StructField("nhs_number", T.StringType(), True),
                        T.StructField("given_name", T.StringType(), True),
                        T.StructField("middle_name", T.StringType(), True),
                        T.StructField("family_name", T.StringType(), True),
                        T.StructField("dob", T.StringType(), True),
                        T.StructField("postcode", T.StringType(), True),
                        T.StructField("phone", T.StringType(), True),
                    ]
                ),
                True,
            ),
            T.StructField(
                "clinical_assessment",
                T.StructType(
                    [
                        T.StructField("acuity_band", T.StringType(), True),
                        T.StructField("chief_complaint", T.StringType(), True),
                        T.StructField("diagnosis_summary", T.StringType(), True),
                        T.StructField(
                            "current_medications", T.ArrayType(T.StringType()), True
                        ),
                        T.StructField(
                            "care_plan",
                            T.StructType(
                                [
                                    T.StructField(
                                        "has_active_care_plan", T.BooleanType(), True
                                    ),
                                    T.StructField(
                                        "crisis_team_phone", T.StringType(), True
                                    ),
                                    T.StructField(
                                        "preferred_response_guidance",
                                        T.StringType(),
                                        True,
                                    ),
                                ]
                            ),
                            True,
                        ),
                    ]
                ),
                True,
            ),
            T.StructField("disposition", T.StringType(), True),
            T.StructField("markings", T.ArrayType(T.StringType()), True),
            T.StructField("_source_file", T.StringType(), True),
            T.StructField("_batch_id", T.StringType(), True),
            T.StructField("_source_system", T.StringType(), True),
            T.StructField("_ingested_at", T.TimestampType(), True),
        ]
    )
    ingested = datetime(2026, 12, 13, 10, 0, tzinfo=UTC)
    rows = [
        (
            "NHS-001",
            "2026-12-13T02:10:00Z",
            "2026-12-13T02:10:05Z",
            "nhs_111_mh",
            (
                "4824225353",
                "David",
                None,
                "Thompson",
                "1983-10-25",
                "bn21pq",
                "07631397846",
            ),
            (
                "red",
                "Panic",
                "Acute distress",
                ["Quetiapine"],
                (True, "08000119911", "Calm"),
            ),
            "CRISIS_TEAM_CALLBACK",
            ["NHS_CLINICAL"],
            "file://nhs.jsonl",
            "20261213",
            "nhs_111",
            ingested,
        ),
        # Newer revision of NHS-001
        (
            "NHS-001",
            "2026-12-13T02:10:00Z",
            "2026-12-13T02:25:00Z",
            "nhs_111_mh",
            (
                "4824225353",
                "David",
                "Alan",
                "Thompson",
                "1983-10-25",
                "BN2 1PQ",
                "07631397846",
            ),
            (
                "Amber",
                "Panic",
                "Stabilised",
                ["Quetiapine"],
                (True, "08000119911", "Calm"),
            ),
            "GP_NEXT_DAY",
            ["NHS_CLINICAL"],
            "file://nhs.jsonl",
            "20261213",
            "nhs_111",
            ingested,
        ),
    ]
    return spark.createDataFrame(rows, schema=schema)


def _sample_la_df(spark: SparkSession):
    schema = T.StructType(
        [
            T.StructField("case_id", T.StringType(), True),
            T.StructField("alert_created_date", T.StringType(), True),
            T.StructField("last_reviewed_date", T.StringType(), True),
            T.StructField("full_name", T.StringType(), True),
            T.StructField("dob", T.StringType(), True),
            T.StructField("nhs_no", T.StringType(), True),
            T.StructField("home_postcode", T.StringType(), True),
            T.StructField("alert_level", T.StringType(), True),
            T.StructField("risk_category", T.StringType(), True),
            T.StructField("lead_social_worker", T.StringType(), True),
            T.StructField("restricted_flag", T.StringType(), True),
            T.StructField("active_flag", T.StringType(), True),
            T.StructField("case_notes", T.StringType(), True),
            T.StructField("_source_file", T.StringType(), True),
            T.StructField("_batch_id", T.StringType(), True),
            T.StructField("_source_system", T.StringType(), True),
            T.StructField("_ingested_at", T.TimestampType(), True),
        ]
    )
    ingested = datetime(2026, 12, 13, 10, 0, tzinfo=UTC)
    rows = [
        (
            "LA-001",
            "2026-01-10",
            "2026-11-01",
            "Smyth, Jon",
            "11/03/1994",
            "9434765919",
            "po5 3ab",
            "Vulnerable Adult",
            "HOUSING_CRISIS",
            "A. Patel",
            "N",
            "yes",
            "Initial review",
            "file://la.csv",
            "20261213",
            "la_safeguarding",
            ingested,
        ),
        (
            "LA-001",
            "2026-01-10",
            "2026-12-10",
            "Smyth, Jon",
            "11/03/1994",
            "9434765919",
            "PO5 3AB",
            "STATUTORY_ADULT",
            "SELF_HARM",
            "A. Patel",
            "true",
            "Y",
            "Escalated review",
            "file://la.csv",
            "20261213",
            "la_safeguarding",
            ingested,
        ),
    ]
    return spark.createDataFrame(rows, schema=schema)


# ---------------------------------------------------------------------------
# 3. Per-Feed Transforms
# ---------------------------------------------------------------------------


def test_transform_cad_police(spark: SparkSession) -> None:
    out = {
        r["cad_ref"]: r for r in transform_cad_police(_sample_cad_df(spark)).collect()
    }
    assert set(out.keys()) == {"CAD-001", "CAD-002"}

    r1 = out["CAD-001"]
    assert r1["source_revision_count"] == 2
    assert r1["cad_priority"] == "IMMEDIATE"
    assert r1["cad_status"] == "HANDOFF_PENDING"
    assert r1["caller_type"] == "PARTNER_AGENCY"
    assert r1["incident_category"] == "DOMESTIC_INCIDENT"
    assert r1["intel_marker"] is None
    assert r1["postcode"] == "PO5 3AB"
    assert r1["subject_dob"] == date(1994, 3, 11)
    assert r1["dq_flags"] == []

    r2 = out["CAD-002"]
    assert r2["source_revision_count"] == 1
    assert r2["intel_marker"] == "OFFICER_SAFETY_WARNING"
    assert set(r2["dq_flags"]) == {
        "UNPARSEABLE_UPDATED_AT_TS",
        "UNPARSEABLE_DOB",
        "INVALID_POSTCODE",
        "INVALID_PHONE_NUMBER",
        "INVALID_NHS_NUMBER",
        "INVALID_CAD_PRIORITY",
    }


def test_transform_nhs_111(spark: SparkSession) -> None:
    rows = transform_nhs_111(_sample_nhs_df(spark)).collect()
    assert len(rows) == 1
    r = rows[0]
    assert r["encounter_id"] == "NHS-001"
    assert r["source_revision_count"] == 2
    assert r["full_name_norm"] == "DAVID ALAN THOMPSON"
    assert r["acuity_band"] == "AMBER"
    assert r["disposition"] == "GP_ROUTINE"
    assert r["has_active_care_plan"] is True
    assert r["dq_flags"] == []


def test_transform_la_safeguarding(spark: SparkSession) -> None:
    rows = transform_la_safeguarding(_sample_la_df(spark)).collect()
    assert len(rows) == 1
    r = rows[0]
    assert r["case_id"] == "LA-001"
    assert r["source_revision_count"] == 2
    assert r["last_reviewed_date"] == date(2026, 12, 10)
    assert r["alert_level"] == "VULNERABLE_ADULT"
    assert r["risk_category"] == "SELF_HARM"
    assert r["restricted_flag"] is True
    assert r["active_flag"] is True
    assert r["postcode"] == "PO5 3AB"
    assert r["nhs_number"] == "9434765919"
    assert r["dq_flags"] == []


# ---------------------------------------------------------------------------
# 4. End-to-End Orchestrator
# ---------------------------------------------------------------------------


def test_run_silver_layer_end_to_end(spark: SparkSession, tmp_path: Path) -> None:
    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"

    _sample_cad_df(spark).write.parquet(str(bronze_dir / "police_cad"))
    _sample_nhs_df(spark).write.parquet(str(bronze_dir / "nhs_111"))
    _sample_la_df(spark).write.parquet(str(bronze_dir / "la_safeguarding"))

    audits = {
        a.source_system: a
        for a in run_silver_layer(
            spark,
            bronze_dir=bronze_dir,
            silver_dir=silver_dir,
            batch_id="20261213",
        )
    }

    assert set(audits.keys()) == {"police_cad", "nhs_111", "la_safeguarding"}
    assert audits["police_cad"].bronze_count == 3
    assert audits["police_cad"].silver_count == 2
    assert audits["police_cad"].duplicated_collapsed == 1
    assert audits["police_cad"].flagged_dq_rows == 1

    for src, audit in audits.items():
        written = spark.read.parquet(str(silver_dir / src))
        assert written.count() == audit.silver_count
        assert "_silver_batch_id" in written.columns
        assert "_silver_processed_at" in written.columns


def test_run_silver_layer_missing_bronze_dir(
    spark: SparkSession, tmp_path: Path
) -> None:
    with pytest.raises(FileNotFoundError):
        run_silver_layer(
            spark,
            bronze_dir=tmp_path / "does_not_exist",
            silver_dir=tmp_path / "silver",
            batch_id="20261213",
        )
