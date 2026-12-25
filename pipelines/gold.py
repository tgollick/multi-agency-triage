from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from shared.governance import (
    FIELD_MARKINGS,
    get_allowed_markings,
    redaction_placeholder,
)

_EPOCH_FALLBACK_STR = "1900-01-01"


@dataclass(frozen=True)
class GoldAudit:
    profiles_count: int
    triage_count: int
    critical_count: int
    high_count: int
    medium_count: int
    low_count: int
    pending_review_people: int
    restricted_records_count: int


def _survive(col_name: str, *order_cols: str) -> Column:
    order_key = F.when(
        F.col(col_name).isNotNull(),
        F.struct(*[F.col(c) for c in order_cols]),
    )

    return F.max_by(F.col(col_name), order_key).alias(col_name)


def build_person_profiles(
    *,
    link_map_df: DataFrame,
    edges_df: DataFrame,
    cad_df: DataFrame,
    nhs_df: DataFrame,
    la_df: DataFrame,
) -> DataFrame:
    epoch_fallback = F.lit(_EPOCH_FALLBACK_STR).cast("timestamp")

    cad_proj = cad_df.select(
        F.concat_ws(":", F.lit("police_cad"), F.col("cad_ref")).alias("mention_id"),
        F.lit("police_cad").alias("source_system"),
        F.col("nhs_number_if_known").alias("nhs_number"),
        F.col("given_name"),
        F.col("family_name"),
        F.col("full_name_norm"),
        F.col("subject_dob").alias("dob"),
        F.col("postcode"),
        F.col("contact_phone").alias("phone"),
        F.lit(1).alias("source_priority"),
        F.coalesce(
            F.col("updated_at").cast("timestamp"),
            F.col("call_received_at").cast("timestamp"),
            epoch_fallback,
        ).alias("record_updated_at"),
    )

    nhs_proj = nhs_df.select(
        F.concat_ws(":", F.lit("nhs_111"), F.col("encounter_id")).alias("mention_id"),
        F.lit("nhs_111").alias("source_system"),
        F.col("nhs_number"),
        F.col("given_name"),
        F.col("family_name"),
        F.col("full_name_norm"),
        F.col("date_of_birth").alias("dob"),
        F.col("postcode"),
        F.col("phone"),
        F.lit(3).alias("source_priority"),
        F.coalesce(
            F.col("triage_timestamp").cast("timestamp"),
            epoch_fallback,
        ).alias("record_updated_at"),
    )

    la_proj = la_df.select(
        F.concat_ws(":", F.lit("la_safeguarding"), F.col("case_id")).alias(
            "mention_id"
        ),
        F.lit("la_safeguarding").alias("source_system"),
        F.col("nhs_number"),
        F.col("given_name"),
        F.col("family_name"),
        F.col("full_name_norm"),
        F.col("dob"),
        F.col("postcode"),
        F.lit(None).cast("string").alias("phone"),
        F.lit(2).alias("source_priority"),
        F.coalesce(
            F.col("last_reviewed_date").cast("timestamp"),
            epoch_fallback,
        ).alias("record_updated_at"),
    )

    unified = (
        cad_proj.unionByName(nhs_proj)
        .unionByName(la_proj)
        .join(
            link_map_df.select("mention_id", "person_id", "max_edge_confidence"),
            on="mention_id",
            how="inner",
        )
    )

    profiles = unified.groupBy("person_id").agg(
        # Authoritative First (NHS > LA > Police)
        _survive("nhs_number", "source_priority", "record_updated_at"),
        _survive("dob", "source_priority", "record_updated_at"),
        # Recency-first (latest record wins)
        _survive("given_name", "record_updated_at", "source_priority"),
        _survive("family_name", "record_updated_at", "source_priority"),
        _survive("full_name_norm", "record_updated_at", "source_priority"),
        _survive("postcode", "record_updated_at", "source_priority"),
        _survive("phone", "record_updated_at", "source_priority"),
        # Cross agency footprint
        F.count("mention_id").alias("mention_count"),
        F.array_sort(F.collect_set("source_system")).alias("agencies_involved"),
        F.count_distinct("source_system").alias("agency_count"),
        F.max("record_updated_at").alias("last_seen_at"),
        F.max("max_edge_confidence").alias("max_match_confidence"),
    )

    links_a = link_map_df.select(
        F.col("mention_id").alias("mention_id_a"),
        F.col("person_id").alias("person_id_a"),
    )

    links_b = link_map_df.select(
        F.col("mention_id").alias("mention_id_b"),
        F.col("person_id").alias("person_id_b"),
    )

    unresolved_review_edges = (
        edges_df.filter(F.col("merge_status") == "NEEDS_REVIEW")
        .join(links_a, on="mention_id_a", how="inner")
        .join(links_b, on="mention_id_b", how="inner")
        .filter(F.col("person_id_a") != F.col("person_id_b"))
    )

    review_people = (
        unresolved_review_edges.select(F.col("person_id_a").alias("person_id"))
        .unionByName(
            unresolved_review_edges.select(F.col("person_id_b").alias("person_id"))
        )
        .distinct()
        .withColumn("has_pending_review", F.lit(True))
    )

    return profiles.join(review_people, on="person_id", how="left").withColumn(
        "has_pending_review", F.coalesce(F.col("has_pending_review"), F.lit(False))
    )


"""
=== police_cad ===
  cad_priority: ['IMMEDIATE', 'PRIORITY', 'SCHEDULED']
  cad_status: ['CLOSED', 'TRIAGE_PENDING', 'HANDOFF_PENDING', 'OPEN']
  intel_marker: ['OFFICER_SAFETY_WARNING', 'VIOLENCE_MARKER', 'ACTIVE_INVESTIGATION', None]

=== nhs_111 ===
  acuity_band: ['RED', 'AMBER', 'GREEN']
  has_active_care_plan: [True, False]
  markings: [['NHS_CLINICAL']]

=== la_safeguarding ===
  alert_level: ['VULNERABLE_ADULT', 'CHILD_PROTECTION']
  risk_category: ['EXPLOITATION', 'NEGLECT', 'HOUSING_CRISIS', 'SELF_HARM', 'DOMESTIC_ABUSE']
  active_flag: [True, False]
  restricted_flag: [True, False]
"""


def _worst_enum(col_name: str, ranked_values: tuple[str, ...], alias: str) -> Column:
    """Return the highest-severity enum value based on ranked_values (lowest -> highest)."""
    rank_expr = F.lit(None).cast("int")
    for rank, value in enumerate(ranked_values, start=1):
        rank_expr = F.when(F.col(col_name) == value, F.lit(rank)).otherwise(rank_expr)
    return F.max_by(F.col(col_name), rank_expr).alias(alias)


def build_triage_queue(
    *,
    profiles_df: DataFrame,
    link_map_df: DataFrame,
    cad_df: DataFrame,
    nhs_df: DataFrame,
    la_df: DataFrame,
) -> DataFrame:
    cad_summary = (
        cad_df.join(
            link_map_df.filter(F.col("source_system") == "police_cad").select(
                "person_id", "source_record_id"
            ),
            on=(F.col("source_record_id") == F.col("cad_ref")),
            how="inner",
        )
        .withColumn(
            "_event_ts",
            F.coalesce(
                F.col("updated_at").cast("timestamp"),
                F.col("call_received_at").cast("timestamp"),
                F.lit(_EPOCH_FALLBACK_STR).cast("timestamp"),
            ),
        )
        .groupBy("person_id")
        .agg(
            F.count("*").alias("cad_incident_count"),
            F.sum(
                F.when(F.col("cad_status") != "CLOSED", F.lit(1)).otherwise(F.lit(0))
            ).alias("open_cad_count"),
            F.sum(
                F.when(F.col("cad_priority") == "IMMEDIATE", F.lit(1)).otherwise(
                    F.lit(0)
                )
            ).alias("immediate_cad_count"),
            F.max(
                F.when(
                    F.col("intel_marker").contains("OFFICER_SAFETY_WARNING"),
                    F.lit(True),
                ).otherwise(F.lit(False))
            ).alias("has_officer_safety_warning"),
            _survive("cad_priority", "_event_ts").alias("latest_cad_priority"),
            _survive("cad_status", "_event_ts").alias("latest_cad_status"),
            _survive("incident_category", "_event_ts").alias("latest_cad_category"),
            _survive("cad_notes", "_event_ts").alias("latest_cad_notes"),
        )
    )

    acuity_ranking = (
        F.when(F.col("acuity_band") == "RED", 3)
        .when(F.col("acuity_band") == "AMBER", 2)
        .when(F.col("acuity_band") == "GREEN", 1)
    )

    nhs_summary = (
        nhs_df.join(
            link_map_df.filter(F.col("source_system") == "nhs_111").select(
                "person_id", "source_record_id"
            ),
            on=(F.col("source_record_id") == F.col("encounter_id")),
            how="inner",
        )
        .withColumn(
            "_medications_text",
            F.when(
                F.col("current_medications").isNotNull()
                & (F.size("current_medications") > 0),
                F.array_join("current_medications", ", "),
            ),
        )
        .groupBy("person_id")
        .agg(
            F.count("*").alias("nhs_encounter_count"),
            F.max_by("acuity_band", acuity_ranking).alias("highest_acuity_band"),
            F.max("has_active_care_plan").alias("has_active_care_plan"),
            _survive("preferred_response_guidance", "triage_timestamp").alias(
                "latest_response_guidance"
            ),
            _survive("crisis_team_phone", "triage_timestamp"),
            _survive("diagnosis_summary", "triage_timestamp").alias(
                "latest_diagnosis_summary"
            ),
            _survive("_medications_text", "triage_timestamp").alias(
                "current_medications"
            ),
            F.array_sort(F.array_distinct(F.flatten(F.collect_set("markings")))).alias(
                "nhs_markings"
            ),
        )
    )

    la_summary = (
        la_df.join(
            link_map_df.filter(F.col("source_system") == "la_safeguarding").select(
                "person_id", "source_record_id"
            ),
            on=(F.col("source_record_id") == F.col("case_id")),
            how="inner",
        )
        .groupBy("person_id")
        .agg(
            F.count("*").alias("la_case_count"),
            F.max("active_flag").alias("has_active_safeguarding"),
            _worst_enum(
                "alert_level",
                ("VULNERABLE_ADULT", "CHILD_PROTECTION"),
                "highest_alert_level",
            ),
            F.array_sort(F.collect_set("risk_category")).alias("risk_categories"),
            F.max("restricted_flag").alias("is_la_restricted"),
            _survive("lead_social_worker", "last_reviewed_date"),
            _survive("case_notes", "last_reviewed_date").alias("latest_la_case_notes"),
        )
    )

    profile_summaries = (
        profiles_df.join(cad_summary, on="person_id", how="left")
        .join(nhs_summary, on="person_id", how="left")
        .join(la_summary, on="person_id", how="left")
    ).withColumns(
        {
            # Coalesce Count -> 0
            "cad_incident_count": F.coalesce(F.col("cad_incident_count"), F.lit(0)),
            "open_cad_count": F.coalesce(F.col("open_cad_count"), F.lit(0)),
            "immediate_cad_count": F.coalesce(F.col("immediate_cad_count"), F.lit(0)),
            "nhs_encounter_count": F.coalesce(F.col("nhs_encounter_count"), F.lit(0)),
            "la_case_count": F.coalesce(F.col("la_case_count"), F.lit(0)),
            # Coalesce Booleans -> False
            "has_officer_safety_warning": F.coalesce(
                F.col("has_officer_safety_warning"), F.lit(False)
            ),
            "has_active_care_plan": F.coalesce(
                F.col("has_active_care_plan"), F.lit(False)
            ),
            "has_active_safeguarding": F.coalesce(
                F.col("has_active_safeguarding"), F.lit(False)
            ),
            "is_la_restricted": F.coalesce(F.col("is_la_restricted"), F.lit(False)),
            # Arrays -> []
            "nhs_markings": F.coalesce(
                F.col("nhs_markings"), F.array().cast("array<string>")
            ),
            "risk_categories": F.coalesce(
                F.col("risk_categories"), F.array().cast("array<string>")
            ),
        }
    )

    rules: list[tuple[Column, int, str]] = [
        (F.col("has_active_safeguarding"), 25, "ACTIVE_SAFEGUARDING"),
        (
            F.col("highest_alert_level") == "CHILD_PROTECTION",
            20,
            "CHILD_PROTECTION_ALERT",
        ),
        (F.col("highest_acuity_band") == "RED", 25, "NHS_RED_ACUITY"),
        (F.col("highest_acuity_band") == "AMBER", 10, "NHS_AMBER_ACUITY"),
        (F.col("immediate_cad_count") > 0, 20, "IMMEDIATE_CAD_INCIDENT"),
        (F.col("open_cad_count") > 0, 10, "ACTIVE_CAD_INCIDENT"),
        (F.col("has_officer_safety_warning"), 15, "OFFICER_SAFETY_WARNING"),
        (F.col("agency_count") >= 2, 10, "MULTI_AGENCY_INVOLVEMENT"),
        (F.col("mention_count") >= 5, 10, "HIGH_REPEAT_CONTACT"),
    ]

    extra_markings = F.array_compact(
        F.array(
            F.when(
                F.col("has_officer_safety_warning")
                | F.col("latest_cad_notes").isNotNull(),
                F.lit("POLICE_INTEL"),
            ),
            F.when(
                F.col("is_la_restricted")
                | F.col("latest_la_case_notes").isNotNull()
                | F.col("lead_social_worker").isNotNull(),
                F.lit("LA_RESTRICTED"),
            ),
        )
    )

    return (
        profile_summaries.withColumns(
            {
                "risk_score": sum(
                    (
                        F.when(cond, F.lit(pts)).otherwise(F.lit(0))
                        for cond, pts, _ in rules
                    ),
                    F.lit(0),
                ),
                "risk_factors": F.array_compact(
                    F.array([F.when(cond, F.lit(label)) for cond, _, label in rules])
                ),
                "required_markings": F.array_sort(
                    F.array_distinct(
                        F.array_union(F.col("nhs_markings"), extra_markings)
                    )
                ),
            }
        )
        .withColumn(
            "risk_tier",
            F.when(F.col("risk_score") >= 70, F.lit("CRITICAL"))
            .when(F.col("risk_score") >= 45, F.lit("HIGH"))
            .when(F.col("risk_score") >= 20, F.lit("MEDIUM"))
            .otherwise(F.lit("LOW")),
        )
        .orderBy(F.desc("risk_score"), F.desc("last_seen_at"))
    )


def project_for_role(triage_df: DataFrame, role: str) -> DataFrame:
    allowed_markings = get_allowed_markings(role)
    updates = {
        col_name: F.when(
            F.col(col_name).isNotNull(),
            F.lit(redaction_placeholder(marking)),
        )
        for col_name, marking in FIELD_MARKINGS.items()
        if col_name in triage_df.columns and marking not in allowed_markings
    }

    return triage_df.withColumns(updates) if updates else triage_df


def run_gold_layer(
    spark: SparkSession, *, silver_dir: Path, gold_dir: Path, batch_id: str
) -> GoldAudit:
    for path in (
        silver_dir / "police_cad",
        silver_dir / "nhs_111",
        silver_dir / "la_safeguarding",
        gold_dir / "person_link_map",
        gold_dir / "entity_match_edges",
    ):
        if not path.exists():
            raise FileNotFoundError(f"Required input missing: {path}")
        processed_at = F.lit(datetime.now(UTC)).cast("timestamp")

    cad_df = spark.read.parquet(str(silver_dir / "police_cad"))
    nhs_df = spark.read.parquet(str(silver_dir / "nhs_111"))
    la_df = spark.read.parquet(str(silver_dir / "la_safeguarding"))

    triage_df = profile_df = person_link_map = entity_match_edges = None
    try:
        person_link_map = spark.read.parquet(str(gold_dir / "person_link_map")).cache()
        entity_match_edges = spark.read.parquet(
            str(gold_dir / "entity_match_edges")
        ).cache()

        profile_df = (
            build_person_profiles(
                link_map_df=person_link_map,
                edges_df=entity_match_edges,
                cad_df=cad_df,
                nhs_df=nhs_df,
                la_df=la_df,
            )
            .withColumns(
                {
                    "_gold_processed_at": processed_at,
                    "_gold_batch_id": F.lit(batch_id),
                }
            )
            .cache()
        )

        triage_df = (
            build_triage_queue(
                profiles_df=profile_df,
                link_map_df=person_link_map,
                cad_df=cad_df,
                nhs_df=nhs_df,
                la_df=la_df,
            )
            .withColumns(
                {
                    "_gold_processed_at": processed_at,
                    "_gold_batch_id": F.lit(batch_id),
                }
            )
            .cache()
        )

        profile_count = profile_df.count()
        triage_count = triage_df.count()
        assert profile_count == triage_count
        critical_count = triage_df.filter(F.col("risk_tier") == "CRITICAL").count()
        high_count = triage_df.filter(F.col("risk_tier") == "HIGH").count()
        medium_count = triage_df.filter(F.col("risk_tier") == "MEDIUM").count()
        low_count = triage_df.filter(F.col("risk_tier") == "LOW").count()
        pending_review_people = profile_df.filter(F.col("has_pending_review")).count()
        restricted_records_count = triage_df.filter(
            F.size("required_markings") > 0
        ).count()

        profile_df.write.mode("overwrite").parquet(str(gold_dir / "person_profiles"))
        triage_df.write.mode("overwrite").parquet(str(gold_dir / "triage_queue"))

        return GoldAudit(
            profiles_count=profile_count,
            triage_count=triage_count,
            critical_count=critical_count,
            high_count=high_count,
            medium_count=medium_count,
            low_count=low_count,
            pending_review_people=pending_review_people,
            restricted_records_count=restricted_records_count,
        )

    finally:
        for df in person_link_map, entity_match_edges, profile_df, triage_df:
            if df is not None:
                df.unpersist()
