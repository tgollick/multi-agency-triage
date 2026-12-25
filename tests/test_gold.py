from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from pipelines.gold import (
    build_person_profiles,
    build_triage_queue,
    project_for_role,
    run_gold_layer,
)

from shared.governance import (
    ROLE_MARKINGS,
    FIELD_MARKINGS,
)

CAD_SCHEMA = StructType(
    [
        StructField("cad_ref", StringType(), False),
        StructField("call_received_at", StringType(), True),
        StructField("updated_at", StringType(), True),
        StructField("subject_dob", StringType(), True),
        StructField("nhs_number_if_known", StringType(), True),
        StructField("contact_phone", StringType(), True),
        StructField("postcode", StringType(), True),
        StructField("cad_priority", StringType(), True),
        StructField("intel_marker", StringType(), True),
        StructField("incident_category", StringType(), True),
        StructField("cad_status", StringType(), True),
        StructField("cad_notes", StringType(), True),
        StructField("given_name", StringType(), True),
        StructField("family_name", StringType(), True),
        StructField("full_name_norm", StringType(), True),
    ]
)

NHS_SCHEMA = StructType(
    [
        StructField("encounter_id", StringType(), False),
        StructField("triage_timestamp", StringType(), True),
        StructField("nhs_number", StringType(), True),
        StructField("given_name", StringType(), True),
        StructField("family_name", StringType(), True),
        StructField("full_name_norm", StringType(), True),
        StructField("date_of_birth", StringType(), True),
        StructField("postcode", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("acuity_band", StringType(), True),
        StructField("diagnosis_summary", StringType(), True),
        StructField("current_medications", ArrayType(StringType()), True),
        StructField("has_active_care_plan", BooleanType(), True),
        StructField("crisis_team_phone", StringType(), True),
        StructField("preferred_response_guidance", StringType(), True),
        StructField("markings", ArrayType(StringType()), True),
    ]
)

LA_SCHEMA = StructType(
    [
        StructField("case_id", StringType(), False),
        StructField("last_reviewed_date", StringType(), True),
        StructField("given_name", StringType(), True),
        StructField("family_name", StringType(), True),
        StructField("full_name_norm", StringType(), True),
        StructField("dob", StringType(), True),
        StructField("nhs_number", StringType(), True),
        StructField("postcode", StringType(), True),
        StructField("alert_level", StringType(), True),
        StructField("risk_category", StringType(), True),
        StructField("lead_social_worker", StringType(), True),
        StructField("restricted_flag", BooleanType(), True),
        StructField("active_flag", BooleanType(), True),
        StructField("case_notes", StringType(), True),
    ]
)

LINK_MAP_SCHEMA = StructType(
    [
        StructField("mention_id", StringType(), False),
        StructField("person_id", StringType(), False),
        StructField("source_system", StringType(), False),
        StructField("source_record_id", StringType(), False),
        StructField("max_edge_confidence", DoubleType(), True),
    ]
)

EDGES_SCHEMA = StructType(
    [
        StructField("mention_id_a", StringType(), False),
        StructField("mention_id_b", StringType(), False),
        StructField("merge_status", StringType(), False),
    ]
)


def _cad_row(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "cad_ref": "CAD-1",
        "call_received_at": "2026-12-10 09:00:00",
        "updated_at": "2026-12-10 10:00:00",
        "subject_dob": "1990-01-01",
        "nhs_number_if_known": "1111111111",
        "contact_phone": "07700900001",
        "postcode": "PO1 1AA",
        "cad_priority": "SCHEDULED",
        "intel_marker": None,
        "incident_category": "WELFARE",
        "cad_status": "CLOSED",
        "cad_notes": None,
        "given_name": "Alex",
        "family_name": "Smith",
        "full_name_norm": "ALEX SMITH",
    }
    base.update(overrides)
    return base


def _nhs_row(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "encounter_id": "NHS-1",
        "triage_timestamp": "2026-12-01 09:00:00",
        "nhs_number": "9999999999",
        "given_name": "Alex",
        "family_name": "Smith",
        "full_name_norm": "ALEX SMITH",
        "date_of_birth": "1990-02-02",
        "postcode": "BN1 1BB",
        "phone": "07700900002",
        "acuity_band": "GREEN",
        "diagnosis_summary": None,
        "current_medications": None,
        "has_active_care_plan": False,
        "crisis_team_phone": None,
        "preferred_response_guidance": None,
        "markings": [],
    }
    base.update(overrides)
    return base


def _la_row(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "case_id": "LA-1",
        "last_reviewed_date": "2026-12-05",
        "given_name": "Alex",
        "family_name": "Smith",
        "full_name_norm": "ALEX SMITH",
        "dob": "1990-03-03",
        "nhs_number": "5555555555",
        "postcode": "ME1 1CC",
        "alert_level": "VULNERABLE_ADULT",
        "risk_category": "NEGLECT",
        "lead_social_worker": None,
        "restricted_flag": False,
        "active_flag": False,
        "case_notes": None,
    }
    base.update(overrides)
    return base


def test_person_profiles_survivorship_and_review_flag(spark: SparkSession) -> None:
    cad_df = spark.createDataFrame(
        [
            _cad_row(
                cad_ref="CAD-1",
                updated_at="2026-12-10 12:00:00",
                nhs_number_if_known="1111111111",
                subject_dob="1990-01-01",
                postcode="PO1 9ZZ",
                contact_phone="07700900111",
                full_name_norm="ALEX J SMITH",
            ),
            _cad_row(
                cad_ref="CAD-2",
                given_name="Sam",
                family_name="Taylor",
                full_name_norm="SAM TAYLOR",
            ),
            _cad_row(
                cad_ref="CAD-3",
                given_name="Alex",
                family_name="Smith",
                full_name_norm="ALEX SMITH",
            ),
        ],
        schema=CAD_SCHEMA,
    )
    nhs_df = spark.createDataFrame(
        [
            _nhs_row(
                encounter_id="NHS-1",
                triage_timestamp="2026-12-01 08:00:00",
                nhs_number="9999999999",
                date_of_birth="1990-02-02",
                postcode="BN1 1BB",
                phone="07700900222",
            )
        ],
        schema=NHS_SCHEMA,
    )
    la_df = spark.createDataFrame(
        [
            _la_row(
                case_id="LA-1",
                last_reviewed_date="2026-12-05",
                nhs_number="5555555555",
                dob="1990-03-03",
                postcode="ME1 1CC",
            )
        ],
        schema=LA_SCHEMA,
    )
    link_map_df = spark.createDataFrame(
        [
            ("police_cad:CAD-1", "PER-1", "police_cad", "CAD-1", 1.0),
            ("nhs_111:NHS-1", "PER-1", "nhs_111", "NHS-1", 1.0),
            ("la_safeguarding:LA-1", "PER-1", "la_safeguarding", "LA-1", 0.9),
            ("police_cad:CAD-2", "PER-2", "police_cad", "CAD-2", 1.0),
            ("police_cad:CAD-3", "PER-3", "police_cad", "CAD-3", None),
        ],
        schema=LINK_MAP_SCHEMA,
    )
    edges_df = spark.createDataFrame(
        [("police_cad:CAD-1", "police_cad:CAD-3", "NEEDS_REVIEW")],
        schema=EDGES_SCHEMA,
    )

    rows = {
        r["person_id"]: r
        for r in build_person_profiles(
            link_map_df=link_map_df,
            edges_df=edges_df,
            cad_df=cad_df,
            nhs_df=nhs_df,
            la_df=la_df,
        ).collect()
    }

    assert set(rows.keys()) == {"PER-1", "PER-2", "PER-3"}

    p1 = rows["PER-1"]
    # Authoritative-first (NHS > LA > Police) even though Police is newer
    assert p1["nhs_number"] == "9999999999"
    assert p1["dob"] == "1990-02-02"
    # Recency-first (Police is newest)
    assert p1["postcode"] == "PO1 9ZZ"
    assert p1["phone"] == "07700900111"
    assert p1["full_name_norm"] == "ALEX J SMITH"
    assert p1["mention_count"] == 3
    assert p1["agency_count"] == 3
    assert p1["agencies_involved"] == ["la_safeguarding", "nhs_111", "police_cad"]
    assert p1["has_pending_review"] is True

    # Singleton without review edges must not be dropped
    p2 = rows["PER-2"]
    assert p2["mention_count"] == 1
    assert p2["has_pending_review"] is False

    # Unmerged review candidate on the other side of the edge is also flagged
    assert rows["PER-3"]["has_pending_review"] is True


def test_person_profiles_ignores_intra_cluster_review_edges(
    spark: SparkSession,
) -> None:
    cad_df = spark.createDataFrame([_cad_row(cad_ref="CAD-1")], schema=CAD_SCHEMA)
    nhs_df = spark.createDataFrame([], schema=NHS_SCHEMA)
    la_df = spark.createDataFrame([_la_row(case_id="LA-1")], schema=LA_SCHEMA)
    link_map_df = spark.createDataFrame(
        [
            ("police_cad:CAD-1", "PER-1", "police_cad", "CAD-1", 0.7),
            ("la_safeguarding:LA-1", "PER-1", "la_safeguarding", "LA-1", 0.7),
        ],
        schema=LINK_MAP_SCHEMA,
    )
    # Both mentions are already resolved into PER-1 -> should NOT flag pending review
    edges_df = spark.createDataFrame(
        [("la_safeguarding:LA-1", "police_cad:CAD-1", "NEEDS_REVIEW")],
        schema=EDGES_SCHEMA,
    )

    rows = build_person_profiles(
        link_map_df=link_map_df,
        edges_df=edges_df,
        cad_df=cad_df,
        nhs_df=nhs_df,
        la_df=la_df,
    ).collect()

    assert len(rows) == 1
    assert rows[0]["person_id"] == "PER-1"
    assert rows[0]["has_pending_review"] is False


def test_triage_queue_rollups_null_coalescing_and_scoring(spark: SparkSession) -> None:
    cad_df = spark.createDataFrame(
        [
            # Older closed CAD for PER-HIGH
            _cad_row(
                cad_ref="CAD-1",
                call_received_at="2026-12-08 10:00:00",
                updated_at="2026-12-08 11:00:00",
                cad_status="CLOSED",
                cad_priority="SCHEDULED",
                cad_notes="Older note",
            ),
            # Newer pending immediate CAD with NULL updated_at (must fall back to call_received_at)
            _cad_row(
                cad_ref="CAD-2",
                call_received_at="2026-12-12 15:00:00",
                updated_at=None,
                cad_status="TRIAGE_PENDING",
                cad_priority="IMMEDIATE",
                intel_marker="OFFICER_SAFETY_WARNING",
                cad_notes="Live threat warning",
            ),
            # Zero-risk singleton for PER-LOW
            _cad_row(
                cad_ref="CAD-3",
                call_received_at="2026-12-09 09:00:00",
                updated_at="2026-12-09 09:30:00",
                cad_status="CLOSED",
                cad_priority="SCHEDULED",
                intel_marker=None,
                cad_notes=None,
                given_name="Jordan",
                family_name="Lee",
                full_name_norm="JORDAN LEE",
            ),
        ],
        schema=CAD_SCHEMA,
    )
    nhs_df = spark.createDataFrame(
        [
            # Older RED encounter with care plan & marking
            _nhs_row(
                encounter_id="NHS-1",
                triage_timestamp="2026-12-09 08:00:00",
                acuity_band="RED",
                has_active_care_plan=True,
                diagnosis_summary="Acute crisis",
                markings=["NHS_CLINICAL"],
            ),
            # Newer GREEN encounter with empty markings — must NOT downgrade acuity, care plan, or markings
            _nhs_row(
                encounter_id="NHS-2",
                triage_timestamp="2026-12-11 10:00:00",
                acuity_band="GREEN",
                has_active_care_plan=False,
                preferred_response_guidance="Calm approach; no sirens",
                markings=[],
            ),
        ],
        schema=NHS_SCHEMA,
    )
    la_df = spark.createDataFrame(
        [
            _la_row(
                case_id="LA-1",
                last_reviewed_date="2026-12-06",
                alert_level="VULNERABLE_ADULT",
                risk_category="NEGLECT",
                active_flag=False,
                restricted_flag=False,
                case_notes=None,
            ),
            # restricted_flag=False, but non-null case_notes -> Option A must add LA_RESTRICTED
            _la_row(
                case_id="LA-2",
                last_reviewed_date="2026-12-10",
                alert_level="CHILD_PROTECTION",
                risk_category="SELF_HARM",
                active_flag=True,
                restricted_flag=False,
                lead_social_worker="A. Jones",
                case_notes="Urgent safeguarding review",
            ),
        ],
        schema=LA_SCHEMA,
    )
    link_map_df = spark.createDataFrame(
        [
            ("police_cad:CAD-1", "PER-HIGH", "police_cad", "CAD-1", 1.0),
            ("police_cad:CAD-2", "PER-HIGH", "police_cad", "CAD-2", 1.0),
            ("nhs_111:NHS-1", "PER-HIGH", "nhs_111", "NHS-1", 1.0),
            ("nhs_111:NHS-2", "PER-HIGH", "nhs_111", "NHS-2", 1.0),
            ("la_safeguarding:LA-1", "PER-HIGH", "la_safeguarding", "LA-1", 1.0),
            ("la_safeguarding:LA-2", "PER-HIGH", "la_safeguarding", "LA-2", 1.0),
            ("police_cad:CAD-3", "PER-LOW", "police_cad", "CAD-3", 1.0),
        ],
        schema=LINK_MAP_SCHEMA,
    )
    edges_df = spark.createDataFrame([], schema=EDGES_SCHEMA)

    profiles_df = build_person_profiles(
        link_map_df=link_map_df,
        edges_df=edges_df,
        cad_df=cad_df,
        nhs_df=nhs_df,
        la_df=la_df,
    )
    triage_rows = build_triage_queue(
        profiles_df=profiles_df,
        link_map_df=link_map_df,
        cad_df=cad_df,
        nhs_df=nhs_df,
        la_df=la_df,
    ).collect()

    assert [r["person_id"] for r in triage_rows] == ["PER-HIGH", "PER-LOW"]

    high, low = triage_rows
    assert high["cad_incident_count"] == 2
    assert high["open_cad_count"] == 1
    assert high["immediate_cad_count"] == 1
    assert high["latest_cad_status"] == "TRIAGE_PENDING"
    assert high["latest_cad_notes"] == "Live threat warning"
    assert high["highest_acuity_band"] == "RED"
    assert high["has_active_care_plan"] is True
    assert high["latest_response_guidance"] == "Calm approach; no sirens"
    assert high["highest_alert_level"] == "CHILD_PROTECTION"
    assert high["has_active_safeguarding"] is True
    assert high["risk_categories"] == ["NEGLECT", "SELF_HARM"]
    assert high["required_markings"] == [
        "LA_RESTRICTED",
        "NHS_CLINICAL",
        "POLICE_INTEL",
    ]
    assert high["risk_score"] == 135
    assert high["risk_tier"] == "CRITICAL"
    assert set(high["risk_factors"]) == {
        "ACTIVE_SAFEGUARDING",
        "CHILD_PROTECTION_ALERT",
        "NHS_RED_ACUITY",
        "IMMEDIATE_CAD_INCIDENT",
        "ACTIVE_CAD_INCIDENT",
        "OFFICER_SAFETY_WARNING",
        "MULTI_AGENCY_INVOLVEMENT",
        "HIGH_REPEAT_CONTACT",
    }

    # Unmatched NHS/LA joins coalesce cleanly to 0 / False / []
    assert low["nhs_encounter_count"] == 0
    assert low["la_case_count"] == 0
    assert low["open_cad_count"] == 0
    assert low["immediate_cad_count"] == 0
    assert low["has_officer_safety_warning"] is False
    assert low["has_active_care_plan"] is False
    assert low["has_active_safeguarding"] is False
    assert low["is_la_restricted"] is False
    assert low["nhs_markings"] == []
    assert low["risk_categories"] == []
    assert low["required_markings"] == []
    assert low["highest_acuity_band"] is None
    assert low["risk_score"] == 0
    assert low["risk_tier"] == "LOW"
    assert low["risk_factors"] == []


@pytest.mark.parametrize("role", sorted(ROLE_MARKINGS))
def test_project_for_role_redacts_disallowed_fields_and_preserves_nulls(
    spark: SparkSession, role: str
) -> None:
    schema = StructType(
        [StructField("person_id", StringType(), False)]
        + [StructField(col, StringType(), True) for col in FIELD_MARKINGS]
    )
    populated_row = {
        "person_id": "PER-FULL",
        **{col: f"raw_{col}" for col in FIELD_MARKINGS},
    }
    null_row = {"person_id": "PER-NULL", **{col: None for col in FIELD_MARKINGS}}
    triage_df = spark.createDataFrame([populated_row, null_row], schema=schema)

    projected = {r["person_id"]: r for r in project_for_role(triage_df, role).collect()}
    allowed = ROLE_MARKINGS[role]

    for col_name, marking in FIELD_MARKINGS.items():
        if marking in allowed:
            assert projected["PER-FULL"][col_name] == f"raw_{col_name}"
        else:
            assert projected["PER-FULL"][col_name] == f"REDACTED: {marking}"
        # NULL values must stay NULL rather than leaking presence via redaction marker
        assert projected["PER-NULL"][col_name] is None


def test_project_for_role_rejects_unknown_role(spark: SparkSession) -> None:
    df = spark.createDataFrame([("PER-1",)], ["person_id"])
    with pytest.raises(ValueError):
        project_for_role(df, "UNAUTHORIZED_ROLE")


def test_run_gold_layer_end_to_end_and_idempotent(
    spark: SparkSession, tmp_path: Path
) -> None:
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"

    spark.createDataFrame(
        [_cad_row(cad_ref="CAD-1", cad_notes="Note")], schema=CAD_SCHEMA
    ).write.parquet(str(silver_dir / "police_cad"))
    spark.createDataFrame(
        [_nhs_row(encounter_id="NHS-1", markings=["NHS_CLINICAL"])], schema=NHS_SCHEMA
    ).write.parquet(str(silver_dir / "nhs_111"))
    spark.createDataFrame([_la_row(case_id="LA-1")], schema=LA_SCHEMA).write.parquet(
        str(silver_dir / "la_safeguarding")
    )
    spark.createDataFrame(
        [
            ("police_cad:CAD-1", "PER-1", "police_cad", "CAD-1", 1.0),
            ("nhs_111:NHS-1", "PER-1", "nhs_111", "NHS-1", 1.0),
            ("la_safeguarding:LA-1", "PER-1", "la_safeguarding", "LA-1", 1.0),
        ],
        schema=LINK_MAP_SCHEMA,
    ).write.parquet(str(gold_dir / "person_link_map"))
    spark.createDataFrame([], schema=EDGES_SCHEMA).write.parquet(
        str(gold_dir / "entity_match_edges")
    )

    first_audit = run_gold_layer(
        spark, silver_dir=silver_dir, gold_dir=gold_dir, batch_id="20261213"
    )
    # Second run verifies overwrite idempotency
    second_audit = run_gold_layer(
        spark, silver_dir=silver_dir, gold_dir=gold_dir, batch_id="20261214"
    )

    assert first_audit.profiles_count == 1
    assert second_audit.profiles_count == 1
    assert second_audit.triage_count == 1
    assert (
        second_audit.critical_count
        + second_audit.high_count
        + second_audit.medium_count
        + second_audit.low_count
        == second_audit.triage_count
    )
    assert second_audit.restricted_records_count == 1

    written_triage = spark.read.parquet(str(gold_dir / "triage_queue")).collect()
    assert len(written_triage) == 1
    assert written_triage[0]["_gold_batch_id"] == "20261214"


def test_run_gold_layer_fails_fast_on_partial_missing_inputs(
    spark: SparkSession, tmp_path: Path
) -> None:
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    (silver_dir / "police_cad").mkdir(parents=True)

    with pytest.raises(FileNotFoundError):
        run_gold_layer(
            spark, silver_dir=silver_dir, gold_dir=gold_dir, batch_id="20261213"
        )
