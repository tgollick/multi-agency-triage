from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from pipelines.cleaning import blank_to_null

STEWARD_DECISION_SCHEMA = StructType(
    [
        StructField("mention_id_a", StringType(), False),
        StructField("mention_id_b", StringType(), False),
        StructField("decision", StringType(), False),
    ]
)


@dataclass(frozen=True)
class EntityResolutionAudit:
    total_mentions: int
    unique_people: int
    singleton_count: int
    multi_agency_people: int
    auto_merged_edges: int
    review_queue_edges: int
    steward_approved_edges: int
    steward_rejected_edges: int


def extract_person_mentions(
    *, nhs_df: DataFrame, cad_df: DataFrame, la_df: DataFrame
) -> DataFrame:
    cad_df = cad_df.select(
        F.lit("police_cad").alias("source_system"),
        F.col("cad_ref").alias("source_record_id"),
        F.concat_ws(":", F.lit("police_cad"), F.col("cad_ref")).alias("mention_id"),
        F.col("nhs_number_if_known").alias("nhs_number"),
        F.col("given_name"),
        F.col("family_name"),
        F.col("full_name_norm"),
        F.col("subject_dob").alias("dob"),
        F.col("postcode"),
        F.col("contact_phone").alias("phone"),
    )

    nhs_df = nhs_df.select(
        F.lit("nhs_111").alias("source_system"),
        F.col("encounter_id").alias("source_record_id"),
        F.concat_ws(":", F.lit("nhs_111"), F.col("encounter_id")).alias("mention_id"),
        F.col("nhs_number"),
        F.col("given_name"),
        F.col("family_name"),
        F.col("full_name_norm"),
        F.col("date_of_birth").alias("dob"),
        F.col("postcode"),
        F.col("phone"),
    )

    la_df = la_df.select(
        F.lit("la_safeguarding").alias("source_system"),
        F.col("case_id").alias("source_record_id"),
        F.concat_ws(":", F.lit("la_safeguarding"), F.col("case_id")).alias(
            "mention_id"
        ),
        F.col("nhs_number"),
        F.col("given_name"),
        F.col("family_name"),
        F.col("full_name_norm"),
        F.col("dob"),
        F.col("postcode"),
        F.lit(None).cast("string").alias("phone"),
    )

    combined_df = la_df.unionByName(nhs_df).unionByName(cad_df)

    return combined_df.withColumns(
        {
            "given_name_norm": F.upper(F.col("given_name")),
            "family_name_norm": F.upper(F.col("family_name")),
            "given_initial": F.substring(F.upper(F.col("given_name")), 1, 1),
            "family_soundex": blank_to_null(F.soundex(F.upper(F.col("family_name")))),
        }
    )


def generate_match_edges(mention_df: DataFrame) -> DataFrame:
    nhs_candidates = mention_df.filter(F.col("nhs_number").isNotNull())

    tier1_edges = (
        nhs_candidates.alias("l")
        .join(
            nhs_candidates.alias("r"),
            on=(
                (F.col("l.nhs_number") == F.col("r.nhs_number"))
                & (F.col("l.mention_id") < F.col("r.mention_id"))
            ),
            how="inner",
        )
        .select(
            F.col("l.mention_id").alias("mention_id_a"),
            F.col("r.mention_id").alias("mention_id_b"),
            F.lit("EXACT_NHS_NUMBER").alias("match_rule"),
            F.lit(1.00).alias("confidence_score"),
        )
    )

    pd_candidates = mention_df.filter(
        F.col("postcode").isNotNull() & F.col("dob").isNotNull()
    )

    tier2_edges = (
        pd_candidates.alias("l")
        .join(
            pd_candidates.alias("r"),
            on=(
                (F.col("l.postcode") == F.col("r.postcode"))
                & (F.col("l.dob") == F.col("r.dob"))
                & (F.col("l.mention_id") < F.col("r.mention_id"))
            ),
            how="inner",
        )
        .filter(
            (F.col("l.family_soundex") == F.col("r.family_soundex"))
            | (F.levenshtein(F.col("l.full_name_norm"), F.col("r.full_name_norm")) <= 3)
            | (
                (F.col("l.family_name_norm") == F.col("r.family_name_norm"))
                & (F.col("l.given_initial") == F.col("r.given_initial"))
            )
        )
        .select(
            F.col("l.mention_id").alias("mention_id_a"),
            F.col("r.mention_id").alias("mention_id_b"),
            F.lit("DOB_POSTCODE_FUZZY_NAME").alias("match_rule"),
            F.lit(0.90).alias("confidence_score"),
        )
    )

    dp_candidates = mention_df.filter(
        F.col("dob").isNotNull() & F.col("phone").isNotNull()
    )

    tier3_edges = (
        dp_candidates.alias("l")
        .join(
            dp_candidates.alias("r"),
            on=(
                (F.col("l.phone") == F.col("r.phone"))
                & (F.col("l.dob") == F.col("r.dob"))
                & (F.col("l.mention_id") < F.col("r.mention_id"))
            ),
            how="inner",
        )
        .filter(
            (F.col("l.family_soundex") == F.col("r.family_soundex"))
            | (F.col("l.given_initial") == F.col("r.given_initial"))
        )
        .select(
            F.col("l.mention_id").alias("mention_id_a"),
            F.col("r.mention_id").alias("mention_id_b"),
            F.lit("DOB_PHONE_NAME").alias("match_rule"),
            F.lit(0.85).alias("confidence_score"),
        )
    )

    nd_candidates = mention_df.filter(
        F.col("dob").isNotNull() & F.col("full_name_norm").isNotNull()
    )

    tier4_edges = (
        nd_candidates.alias("l")
        .join(
            nd_candidates.alias("r"),
            on=(
                (F.col("l.full_name_norm") == F.col("r.full_name_norm"))
                & (F.col("l.dob") == F.col("r.dob"))
                & (F.col("l.mention_id") < F.col("r.mention_id"))
            ),
            how="inner",
        )
        .select(
            F.col("l.mention_id").alias("mention_id_a"),
            F.col("r.mention_id").alias("mention_id_b"),
            F.lit("EXACT_NAME_DOB").alias("match_rule"),
            F.lit(0.70).alias("confidence_score"),
        )
    )

    edges = (
        tier1_edges.unionByName(tier2_edges)
        .unionByName(tier3_edges)
        .unionByName(tier4_edges)
    )

    return edges.groupBy("mention_id_a", "mention_id_b").agg(
        F.max_by("match_rule", "confidence_score").alias("match_rule"),
        F.max("confidence_score").alias("confidence_score"),
        F.collect_set("match_rule").alias("matched_rules"),
    )


def resolve_connected_components(
    mention_df: DataFrame,
    edges_df: DataFrame,
    *,
    min_confidence: float = 0.80,
    max_iterations: int = 20,
) -> DataFrame:
    strong_edges = (
        edges_df.filter(F.col("merge_status").isin("AUTO_MERGED", "STEWARD_APPROVED"))
        if "merge_status" in edges_df.columns
        else edges_df.filter(F.col("confidence_score") >= min_confidence)
    )

    undirected_edges = (
        strong_edges.select(
            F.col("mention_id_a").alias("src"),
            F.col("mention_id_b").alias("dst"),
            F.col("confidence_score"),
        )
        .unionByName(
            strong_edges.select(
                F.col("mention_id_b").alias("src"),
                F.col("mention_id_a").alias("dst"),
                F.col("confidence_score"),
            )
        )
        .cache()
    )

    try:
        labels = mention_df.select(
            F.col("mention_id"),
            F.col("mention_id").alias("cluster_id"),
        )

        for _ in range(max_iterations):
            neighbour_labels = undirected_edges.join(
                labels, undirected_edges["src"] == labels["mention_id"]
            ).select(
                F.col("dst").alias("mention_id"),
                F.col("cluster_id"),
            )

            next_labels = (
                labels.unionByName(neighbour_labels)
                .groupBy("mention_id")
                .agg(F.min("cluster_id").alias("cluster_id"))
                .localCheckpoint(eager=True)
            )

            changed = (
                next_labels.alias("new")
                .join(labels.alias("old"), on="mention_id")
                .filter(F.col("old.cluster_id") != F.col("new.cluster_id"))
                .count()
            )

            labels = next_labels

            if changed == 0:
                break

        max_confidence = undirected_edges.groupBy(F.col("src").alias("mention_id")).agg(
            F.max("confidence_score").alias("max_edge_confidence")
        )

        person_id_expr = F.concat(
            F.lit("PER-"), F.substring(F.sha2(F.col("cluster_id"), 256), 1, 12)
        )

        return (
            mention_df.select("mention_id", "source_system", "source_record_id")
            .join(labels, on="mention_id", how="inner")
            .withColumn("person_id", person_id_expr)
            .withColumn(
                "cluster_size",
                F.count("*").over(Window.partitionBy("person_id")),
            )
            .join(max_confidence, on="mention_id", how="left")
            .select(
                "mention_id",
                "source_system",
                "source_record_id",
                "person_id",
                "cluster_size",
                "max_edge_confidence",
            )
        )
    finally:
        undirected_edges.unpersist()


def run_entity_resolution(
    spark: SparkSession,
    *,
    silver_dir: Path,
    gold_dir: Path,
    batch_id: str,
    min_confidence: float = 0.80,
    database_url: str | None = None,
):
    # Fail fast, not previous sources for silver found raise error
    for feed in ("police_cad", "nhs_111", "la_safeguarding"):
        if not (silver_dir / feed).exists():
            raise FileNotFoundError(
                f"Expected to find silver path for {feed} at: {(silver_dir / feed)}"
            )

    # Creating directory for gold and defining time of process for unified time values
    processed_at = datetime.now(UTC)
    gold_dir.mkdir(parents=True, exist_ok=True)

    # Reading and caching all the silver df's
    cad_sdf = spark.read.parquet(str(silver_dir / "police_cad"))
    nhs_sdf = spark.read.parquet(str(silver_dir / "nhs_111"))
    la_sdf = spark.read.parquet(str(silver_dir / "la_safeguarding"))

    mentions_df = edges_df = link_map_df = None
    try:
        # Formatting and flattening of table structures with column name normalisation for matching edges
        mentions_df = (
            extract_person_mentions(nhs_df=nhs_sdf, cad_df=cad_sdf, la_df=la_sdf)
            .cache()
            .withColumns(
                {
                    "_er_batch_id": F.lit(batch_id),
                    "_er_processed_at": F.lit(processed_at).cast("timestamp"),
                }
            )
        )

        # Taking flattened normalised tables and comparing values depending on how unique of a representation
        # they are to an individual, in tier stages, 1-4, 1 higher confidence (NHS Number), 4 lower confidence.
        decisions_df = (
            load_steward_decisions(spark, database_url)
            if database_url
            else spark.createDataFrame([], schema=STEWARD_DECISION_SCHEMA)
        )

        edges_df = (
            apply_steward_decisions(
                generate_match_edges(mentions_df),
                decisions_df,
                min_confidence=min_confidence,
            )
            .withColumns(
                {
                    "_er_batch_id": F.lit(batch_id),
                    "_er_processed_at": F.lit(processed_at),
                }
            )
            .cache()
        )

        # Over iterations we change linked edges cluster_id to create a unified representation of a sinlge graph which
        # reprents a person in this case
        link_map_df = (
            resolve_connected_components(
                mention_df=mentions_df, edges_df=edges_df, min_confidence=min_confidence
            )
            .withColumns(
                {
                    "_er_batch_id": F.lit(batch_id),
                    "_er_processed_at": F.lit(processed_at),
                }
            )
            .cache()
        )

        # Compute the values required for the return EntityResolutionAudit
        total_mentions = link_map_df.count()
        unique_people = link_map_df.select("person_id").distinct().count()
        singleton_count = link_map_df.filter(F.col("cluster_size") == 1).count()
        multi_agency_people = (
            link_map_df.groupBy("person_id")
            .agg(F.count_distinct("source_system").alias("agency_count"))
            .filter(F.col("agency_count") >= 2)
            .count()
        )
        auto_merged_edges = edges_df.filter(
            F.col("merge_status") == "AUTO_MERGED"
        ).count()
        review_queue_edges = edges_df.filter(
            F.col("merge_status") == "NEEDS_REVIEW"
        ).count()
        steward_approved_edges = edges_df.filter(
            F.col("merge_status") == "STEWARD_APPROVED"
        ).count()
        steward_rejected_edges = edges_df.filter(
            F.col("merge_status") == "STEWARD_REJECTED"
        ).count()

        # Writing the results back to gold folder
        edges_df.write.mode("overwrite").parquet(str(gold_dir / "entity_match_edges"))
        link_map_df.write.mode("overwrite").parquet(str(gold_dir / "person_link_map"))
        mentions_df.write.mode("overwrite").parquet(str(gold_dir / "person_mentions"))

        return EntityResolutionAudit(
            total_mentions=total_mentions,
            unique_people=unique_people,
            singleton_count=singleton_count,
            multi_agency_people=multi_agency_people,
            auto_merged_edges=auto_merged_edges,
            review_queue_edges=review_queue_edges,
            steward_approved_edges=steward_approved_edges,
            steward_rejected_edges=steward_rejected_edges,
        )
    finally:
        for df in (mentions_df, edges_df, link_map_df):
            if df is not None:
                df.unpersist()


def load_steward_decisions(spark: SparkSession, database_url: str) -> DataFrame:
    with psycopg.connect(database_url, autocommit=True) as conn:
        decision_rows = conn.execute(
            """
                SELECT mention_id_a, mention_id_b, decision
                FROM ops.steward_edge_decisions
                """
        ).fetchall()

    return spark.createDataFrame(decision_rows, schema=STEWARD_DECISION_SCHEMA)


def apply_steward_decisions(
    edges_df: DataFrame, decisions_df: DataFrame, *, min_confidence: float = 0.80
) -> DataFrame:
    return (
        edges_df.join(decisions_df, ["mention_id_a", "mention_id_b"], how="left")
        .withColumns(
            {
                "merge_status": F.when(
                    F.col("decision") == "APPROVE", F.lit("STEWARD_APPROVED")
                )
                .when(F.col("decision") == "REJECT", F.lit("STEWARD_REJECTED"))
                .when(F.col("confidence_score") >= min_confidence, F.lit("AUTO_MERGED"))
                .otherwise(F.lit("NEEDS_REVIEW"))
            }
        )
        .drop("decision")
    )
