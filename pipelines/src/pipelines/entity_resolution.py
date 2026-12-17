from pyspark.sql import DataFrame, Column
from pyspark.sql import functions as F
from pipelines.cleaning import blank_to_null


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


# def resolve_connected_components(df: dataframe) -> dataframe:
