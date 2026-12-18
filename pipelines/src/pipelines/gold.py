from pyspark.sql import DataFrame, Column, functions as F

_EPOCH_FALLBACK_STR = "1900-01-01"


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

    review_edges = edges_df.filter(F.col("merge_status") == "NEEDS_REVIEW")
    review_people = (
        review_edges.select(F.col("mention_id_a").alias("mention_id"))
        .unionByName(review_edges.select(F.col("mention_id_b").alias("mention_id")))
        .join(
            link_map_df.select("mention_id", "person_id"), on="mention_id", how="inner"
        )
        .select("person_id")
        .distinct()
        .withColumn("has_pending_review", F.lit(True))
    )

    return profiles.join(review_people, on="person_id", how="left").withColumn(
        "has_pending_review", F.coalesce(F.col("has_pending_review"), F.lit(False))
    )
