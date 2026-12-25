from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from pipelines.entity_resolution import (
    extract_person_mentions,
    generate_match_edges,
    resolve_connected_components,
    run_entity_resolution,
    apply_steward_decisions,
)

CAD_SCHEMA = StructType(
    [
        StructField("cad_ref", StringType(), False),
        StructField("nhs_number_if_known", StringType(), True),
        StructField("given_name", StringType(), True),
        StructField("family_name", StringType(), True),
        StructField("full_name_norm", StringType(), True),
        StructField("subject_dob", StringType(), True),
        StructField("postcode", StringType(), True),
        StructField("contact_phone", StringType(), True),
    ]
)

NHS_SCHEMA = StructType(
    [
        StructField("encounter_id", StringType(), False),
        StructField("nhs_number", StringType(), True),
        StructField("given_name", StringType(), True),
        StructField("family_name", StringType(), True),
        StructField("full_name_norm", StringType(), True),
        StructField("date_of_birth", StringType(), True),
        StructField("postcode", StringType(), True),
        StructField("phone", StringType(), True),
    ]
)

LA_SCHEMA = StructType(
    [
        StructField("case_id", StringType(), False),
        StructField("nhs_number", StringType(), True),
        StructField("given_name", StringType(), True),
        StructField("family_name", StringType(), True),
        StructField("full_name_norm", StringType(), True),
        StructField("dob", StringType(), True),
        StructField("postcode", StringType(), True),
    ]
)

MINIMAL_MENTION_SCHEMA = StructType(
    [
        StructField("mention_id", StringType(), False),
        StructField("source_system", StringType(), False),
        StructField("source_record_id", StringType(), False),
    ]
)

EDGE_SCHEMA = StructType(
    [
        StructField("mention_id_a", StringType(), False),
        StructField("mention_id_b", StringType(), False),
        StructField("confidence_score", DoubleType(), False),
    ]
)


def _cad_row(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "cad_ref": "CAD-1",
        "nhs_number_if_known": None,
        "given_name": "Alex",
        "family_name": "Smith",
        "full_name_norm": "ALEX SMITH",
        "subject_dob": "1990-01-01",
        "postcode": "PO1 1AA",
        "contact_phone": None,
    }
    base.update(overrides)
    return base


def _nhs_row(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "encounter_id": "NHS-1",
        "nhs_number": None,
        "given_name": "Alex",
        "family_name": "Smith",
        "full_name_norm": "ALEX SMITH",
        "date_of_birth": "1990-01-01",
        "postcode": "PO1 1AA",
        "phone": None,
    }
    base.update(overrides)
    return base


def _la_row(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "case_id": "LA-1",
        "nhs_number": None,
        "given_name": "Alex",
        "family_name": "Smith",
        "full_name_norm": "ALEX SMITH",
        "dob": "1990-01-01",
        "postcode": "PO1 1AA",
    }
    base.update(overrides)
    return base


def test_extract_person_mentions_normalizes_and_unions_agencies(
    spark: SparkSession,
) -> None:
    cad_df = spark.createDataFrame(
        [
            _cad_row(
                cad_ref="CAD-1",
                nhs_number_if_known="1234567890",
                given_name="alice",
                family_name="smith",
                full_name_norm="ALICE SMITH",
                contact_phone="07700900111",
            )
        ],
        schema=CAD_SCHEMA,
    )
    nhs_df = spark.createDataFrame(
        [
            _nhs_row(
                encounter_id="NHS-1",
                given_name="Bob",
                family_name="",
                full_name_norm="BOB",
                phone="07700900222",
            )
        ],
        schema=NHS_SCHEMA,
    )
    la_df = spark.createDataFrame(
        [
            _la_row(
                case_id="LA-1",
                given_name="Cara",
                family_name="Smyth",
                full_name_norm="CARA SMYTH",
            )
        ],
        schema=LA_SCHEMA,
    )

    mentions = {
        r["mention_id"]: r
        for r in extract_person_mentions(
            nhs_df=nhs_df, cad_df=cad_df, la_df=la_df
        ).collect()
    }

    assert set(mentions.keys()) == {
        "police_cad:CAD-1",
        "nhs_111:NHS-1",
        "la_safeguarding:LA-1",
    }

    cad = mentions["police_cad:CAD-1"]
    assert cad["given_name_norm"] == "ALICE"
    assert cad["family_name_norm"] == "SMITH"
    assert cad["given_initial"] == "A"
    assert cad["family_soundex"] == "S530"
    assert cad["phone"] == "07700900111"

    # Blank surname soundex must collapse to NULL via blank_to_null
    nhs = mentions["nhs_111:NHS-1"]
    assert nhs["family_soundex"] is None

    # LA schema carries no phone and shares Soundex with SMITH
    la = mentions["la_safeguarding:LA-1"]
    assert la["phone"] is None
    assert la["family_soundex"] == "S530"


def test_generate_match_edges_covers_all_tiers_dedup_and_negatives(
    spark: SparkSession,
) -> None:
    cad_df = spark.createDataFrame(
        [
            # Pair A: matches NHS-1 across all 4 tiers (must dedupe to Tier 1)
            _cad_row(
                cad_ref="CAD-A",
                nhs_number_if_known="1234567890",
                given_name="Alice",
                family_name="Smith",
                full_name_norm="ALICE SMITH",
                subject_dob="1990-05-01",
                postcode="PO1 1AA",
                contact_phone="07700900111",
            ),
            # Pair C: Tier 3 only (DOB + phone + given initial, different postcode/surname)
            _cad_row(
                cad_ref="CAD-C",
                given_name="Claire",
                family_name="Brown",
                full_name_norm="CLAIRE BROWN",
                subject_dob="1992-07-15",
                postcode="E1 9ZZ",
                contact_phone="07700900333",
            ),
            # Pair D: Tier 4 only (exact name + DOB, different postcode, no NHS/phone)
            _cad_row(
                cad_ref="CAD-D",
                given_name="John",
                family_name="Evans",
                full_name_norm="JOHN EVANS",
                subject_dob="1980-11-20",
                postcode="M1 1BB",
            ),
            # Pair E: negative control (same DOB + postcode, totally different name)
            _cad_row(
                cad_ref="CAD-E",
                given_name="Zara",
                family_name="Patel",
                full_name_norm="ZARA PATEL",
                subject_dob="1999-01-01",
                postcode="BS1 1AA",
            ),
        ],
        schema=CAD_SCHEMA,
    )
    nhs_df = spark.createDataFrame(
        [
            # Pair A counterpart
            _nhs_row(
                encounter_id="NHS-A",
                nhs_number="1234567890",
                given_name="Alice",
                family_name="Smith",
                full_name_norm="ALICE SMITH",
                date_of_birth="1990-05-01",
                postcode="PO1 1AA",
                phone="07700900111",
            ),
            # Pair B: Tier 2 only (DOB + postcode + fuzzy surname SMYTH vs SMITH)
            _nhs_row(
                encounter_id="NHS-B",
                given_name="Tom",
                family_name="Smith",
                full_name_norm="TOM SMITH",
                date_of_birth="1985-03-10",
                postcode="ME1 2BB",
            ),
            # Pair C counterpart
            _nhs_row(
                encounter_id="NHS-C",
                given_name="Claire",
                family_name="Davies",
                full_name_norm="CLAIRE DAVIES",
                date_of_birth="1992-07-15",
                postcode="SW1 1AA",
                phone="07700900333",
            ),
            # Pair E negative counterpart
            _nhs_row(
                encounter_id="NHS-E",
                given_name="Oliver",
                family_name="Jones",
                full_name_norm="OLIVER JONES",
                date_of_birth="1999-01-01",
                postcode="BS1 1AA",
            ),
        ],
        schema=NHS_SCHEMA,
    )
    la_df = spark.createDataFrame(
        [
            # Pair B counterpart
            _la_row(
                case_id="LA-B",
                given_name="Tom",
                family_name="Smyth",
                full_name_norm="TOM SMYTH",
                dob="1985-03-10",
                postcode="ME1 2BB",
            ),
            # Pair D counterpart
            _la_row(
                case_id="LA-D",
                given_name="John",
                family_name="Evans",
                full_name_norm="JOHN EVANS",
                dob="1980-11-20",
                postcode="CF1 1AA",
            ),
        ],
        schema=LA_SCHEMA,
    )

    mentions_df = extract_person_mentions(nhs_df=nhs_df, cad_df=cad_df, la_df=la_df)
    edges = {
        (r["mention_id_a"], r["mention_id_b"]): r
        for r in generate_match_edges(mentions_df).collect()
    }

    # Exactly 4 pairs match; Pair E (Oliver Jones vs Zara Patel) must produce no edge
    assert set(edges.keys()) == {
        ("nhs_111:NHS-A", "police_cad:CAD-A"),
        ("la_safeguarding:LA-B", "nhs_111:NHS-B"),
        ("nhs_111:NHS-C", "police_cad:CAD-C"),
        ("la_safeguarding:LA-D", "police_cad:CAD-D"),
    }

    pair_a = edges[("nhs_111:NHS-A", "police_cad:CAD-A")]
    assert pair_a["match_rule"] == "EXACT_NHS_NUMBER"
    assert pair_a["confidence_score"] == pytest.approx(1.00)
    assert set(pair_a["matched_rules"]) == {
        "EXACT_NHS_NUMBER",
        "DOB_POSTCODE_FUZZY_NAME",
        "DOB_PHONE_NAME",
        "EXACT_NAME_DOB",
    }

    pair_b = edges[("la_safeguarding:LA-B", "nhs_111:NHS-B")]
    assert pair_b["match_rule"] == "DOB_POSTCODE_FUZZY_NAME"
    assert pair_b["confidence_score"] == pytest.approx(0.90)

    pair_c = edges[("nhs_111:NHS-C", "police_cad:CAD-C")]
    assert pair_c["match_rule"] == "DOB_PHONE_NAME"
    assert pair_c["confidence_score"] == pytest.approx(0.85)

    pair_d = edges[("la_safeguarding:LA-D", "police_cad:CAD-D")]
    assert pair_d["match_rule"] == "EXACT_NAME_DOB"
    assert pair_d["confidence_score"] == pytest.approx(0.70)


def test_resolve_connected_components_transitive_merge_and_threshold(
    spark: SparkSession,
) -> None:
    mentions_df = spark.createDataFrame(
        [
            ("la_safeguarding:LA-1", "la_safeguarding", "LA-1"),
            ("nhs_111:NHS-1", "nhs_111", "NHS-1"),
            ("police_cad:CAD-1", "police_cad", "CAD-1"),
            ("la_safeguarding:LA-2", "la_safeguarding", "LA-2"),
            ("police_cad:CAD-2", "police_cad", "CAD-2"),
        ],
        schema=MINIMAL_MENTION_SCHEMA,
    )
    edges_df = spark.createDataFrame(
        [
            # Transitive chain: LA-1 --(1.00)--> NHS-1 --(0.85)--> CAD-1 (no direct LA-1/CAD-1 edge)
            ("la_safeguarding:LA-1", "nhs_111:NHS-1", 1.00),
            ("nhs_111:NHS-1", "police_cad:CAD-1", 0.85),
            # Below default threshold (0.70 < 0.80): must stay unmerged at 0.80
            ("la_safeguarding:LA-2", "police_cad:CAD-2", 0.70),
        ],
        schema=EDGE_SCHEMA,
    )

    strict_rows = {
        r["mention_id"]: r
        for r in resolve_connected_components(
            mentions_df, edges_df, min_confidence=0.80
        ).collect()
    }

    # Transitive chain collapses into a single deterministic PER-<12 hex> ID
    chain_ids = {
        strict_rows["la_safeguarding:LA-1"]["person_id"],
        strict_rows["nhs_111:NHS-1"]["person_id"],
        strict_rows["police_cad:CAD-1"]["person_id"],
    }
    assert len(chain_ids) == 1
    chain_person_id = next(iter(chain_ids))
    assert chain_person_id.startswith("PER-")
    assert len(chain_person_id) == 16

    assert strict_rows["la_safeguarding:LA-1"]["cluster_size"] == 3
    assert strict_rows["nhs_111:NHS-1"]["cluster_size"] == 3
    assert strict_rows["police_cad:CAD-1"]["cluster_size"] == 3
    assert strict_rows["la_safeguarding:LA-1"]["max_edge_confidence"] == pytest.approx(
        1.00
    )
    assert strict_rows["nhs_111:NHS-1"]["max_edge_confidence"] == pytest.approx(1.00)
    assert strict_rows["police_cad:CAD-1"]["max_edge_confidence"] == pytest.approx(0.85)

    # Weak Tier 4 pair stays split as singletons with NULL max_edge_confidence
    assert (
        strict_rows["la_safeguarding:LA-2"]["person_id"]
        != strict_rows["police_cad:CAD-2"]["person_id"]
    )
    assert strict_rows["la_safeguarding:LA-2"]["cluster_size"] == 1
    assert strict_rows["police_cad:CAD-2"]["cluster_size"] == 1
    assert strict_rows["la_safeguarding:LA-2"]["max_edge_confidence"] is None
    assert strict_rows["police_cad:CAD-2"]["max_edge_confidence"] is None

    # Lowering min_confidence merges the Tier 4 pair and keeps the chain ID deterministic
    relaxed_rows = {
        r["mention_id"]: r
        for r in resolve_connected_components(
            mentions_df, edges_df, min_confidence=0.65
        ).collect()
    }
    assert relaxed_rows["la_safeguarding:LA-1"]["person_id"] == chain_person_id
    assert (
        relaxed_rows["la_safeguarding:LA-2"]["person_id"]
        == relaxed_rows["police_cad:CAD-2"]["person_id"]
    )
    assert relaxed_rows["la_safeguarding:LA-2"]["cluster_size"] == 2
    assert relaxed_rows["la_safeguarding:LA-2"]["max_edge_confidence"] == pytest.approx(
        0.70
    )


def test_run_entity_resolution_end_to_end_and_idempotent(
    spark: SparkSession, tmp_path: Path
) -> None:
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"

    # Person 1: transitive 3-agency chain (CAD-1 --Tier1--> NHS-1 --Tier2--> LA-1)
    # Person 2 & 3: Tier 4 review pair (CAD-2 --0.70--> LA-2), stays 2 singletons
    spark.createDataFrame(
        [
            _cad_row(
                cad_ref="CAD-1",
                nhs_number_if_known="1111111111",
                given_name="Alex",
                family_name="Smith",
                full_name_norm="ALEX SMITH",
                subject_dob="1990-01-01",
                postcode="PO1 1AA",
            ),
            _cad_row(
                cad_ref="CAD-2",
                given_name="Sam",
                family_name="Taylor",
                full_name_norm="SAM TAYLOR",
                subject_dob="1982-06-06",
                postcode="NW1 1AA",
            ),
        ],
        schema=CAD_SCHEMA,
    ).write.parquet(str(silver_dir / "police_cad"))

    spark.createDataFrame(
        [
            _nhs_row(
                encounter_id="NHS-1",
                nhs_number="1111111111",
                given_name="Alex",
                family_name="Smith",
                full_name_norm="ALEX SMITH",
                date_of_birth="1990-01-01",
                postcode="PO2 2BB",
            )
        ],
        schema=NHS_SCHEMA,
    ).write.parquet(str(silver_dir / "nhs_111"))

    spark.createDataFrame(
        [
            _la_row(
                case_id="LA-1",
                given_name="Alex",
                family_name="Smyth",
                full_name_norm="ALEX SMYTH",
                dob="1990-01-01",
                postcode="PO2 2BB",
            ),
            _la_row(
                case_id="LA-2",
                given_name="Sam",
                family_name="Taylor",
                full_name_norm="SAM TAYLOR",
                dob="1982-06-06",
                postcode="SE1 9ZZ",
            ),
        ],
        schema=LA_SCHEMA,
    ).write.parquet(str(silver_dir / "la_safeguarding"))

    first_audit = run_entity_resolution(
        spark, silver_dir=silver_dir, gold_dir=gold_dir, batch_id="20261213"
    )
    # Second run verifies overwrite idempotency
    second_audit = run_entity_resolution(
        spark, silver_dir=silver_dir, gold_dir=gold_dir, batch_id="20261214"
    )

    assert first_audit == second_audit
    assert second_audit.total_mentions == 5
    assert second_audit.unique_people == 3
    assert second_audit.singleton_count == 2
    assert second_audit.multi_agency_people == 1
    assert second_audit.auto_merged_edges == 2
    assert second_audit.review_queue_edges == 1

    written_edges = spark.read.parquet(str(gold_dir / "entity_match_edges")).collect()
    written_links = spark.read.parquet(str(gold_dir / "person_link_map")).collect()
    assert len(written_edges) == 3
    assert len(written_links) == 5
    assert all(r["_er_batch_id"] == "20261214" for r in written_edges)
    assert all(r["_er_batch_id"] == "20261214" for r in written_links)


def test_run_entity_resolution_fails_fast_on_missing_silver_feed(
    spark: SparkSession, tmp_path: Path
) -> None:
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    (silver_dir / "police_cad").mkdir(parents=True)
    (silver_dir / "nhs_111").mkdir(parents=True)

    with pytest.raises(FileNotFoundError):
        run_entity_resolution(
            spark, silver_dir=silver_dir, gold_dir=gold_dir, batch_id="20261213"
        )


def test_apply_steward_decisions_overrides_merge_behaviour(
    spark: SparkSession,
) -> None:
    decision_schema = StructType(
        [
            StructField("mention_id_a", StringType(), False),
            StructField("mention_id_b", StringType(), False),
            StructField("decision", StringType(), False),
        ]
    )
    mentions_df = spark.createDataFrame(
        [
            ("la_safeguarding:LA-1", "la_safeguarding", "LA-1"),
            ("police_cad:CAD-1", "police_cad", "CAD-1"),
            ("la_safeguarding:LA-2", "la_safeguarding", "LA-2"),
            ("police_cad:CAD-2", "police_cad", "CAD-2"),
            ("nhs_111:NHS-3", "nhs_111", "NHS-3"),
            ("police_cad:CAD-3", "police_cad", "CAD-3"),
        ],
        schema=MINIMAL_MENTION_SCHEMA,
    )
    edges_df = spark.createDataFrame(
        [
            # Tier 4 (0.70) -> steward APPROVE forces merge
            ("la_safeguarding:LA-1", "police_cad:CAD-1", 0.70),
            # Tier 2 (0.90) -> steward REJECT blocks merge
            ("la_safeguarding:LA-2", "police_cad:CAD-2", 0.90),
            # No decision -> auto-merges normally
            ("nhs_111:NHS-3", "police_cad:CAD-3", 0.95),
        ],
        schema=EDGE_SCHEMA,
    )
    decisions_df = spark.createDataFrame(
        [
            ("la_safeguarding:LA-1", "police_cad:CAD-1", "APPROVE"),
            ("la_safeguarding:LA-2", "police_cad:CAD-2", "REJECT"),
        ],
        schema=decision_schema,
    )

    resolved_edges = apply_steward_decisions(
        edges_df, decisions_df, min_confidence=0.80
    )
    statuses = {
        (r["mention_id_a"], r["mention_id_b"]): r["merge_status"]
        for r in resolved_edges.collect()
    }
    assert "decision" not in resolved_edges.columns
    assert statuses[("la_safeguarding:LA-1", "police_cad:CAD-1")] == "STEWARD_APPROVED"
    assert statuses[("la_safeguarding:LA-2", "police_cad:CAD-2")] == "STEWARD_REJECTED"
    assert statuses[("nhs_111:NHS-3", "police_cad:CAD-3")] == "AUTO_MERGED"

    links = {
        r["mention_id"]: r["person_id"]
        for r in resolve_connected_components(mentions_df, resolved_edges).collect()
    }
    assert links["la_safeguarding:LA-1"] == links["police_cad:CAD-1"]
    assert links["la_safeguarding:LA-2"] != links["police_cad:CAD-2"]
    assert links["nhs_111:NHS-3"] == links["police_cad:CAD-3"]
