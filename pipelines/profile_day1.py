from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, MapType, StringType, StructType

spark = SparkSession.builder.master("local[*]").appName("day1-profiling").getOrCreate()

# Silence noisy Spark INFO logs so you can actually read your output
spark.sparkContext.setLogLevel("WARN")

# CSV: keep everything as string (default) so bad values stay visible
cad_df = (
    spark.read.option("header", True)
    .option("mode", "PERMISSIVE")
    .csv("../data/raw/day1/police_cad_20261213.csv")
)

la_df = (
    spark.read.option("header", True)
    .option("mode", "PERMISSIVE")
    .csv("../data/raw/day1/la_safeguarding_20261213.csv")
)

# JSONL: Spark infers nested structs automatically and adds `_corrupt_record`
# if any line fails JSON parsing
nhs_df = spark.read.option("mode", "PERMISSIVE").json(
    "../data/raw/day1/nhs_111_triage_20261213.jsonl"
)

# Raw text read: bypasses CSV/JSON parsers completely so you can spot
# truncated rows, shifted quotes, or non-data footer lines
cad_raw = spark.read.text("../data/raw/day1/police_cad_20261213.csv")


# Looking at the current structure and size of the CAD and NHS dataframes
print("CAD Dataframe Schema:")
cad_df.printSchema()
print("\nRows: ", cad_df.count())
cad_df.show(5, truncate=False, vertical=True)
print("\n\n")

print("LA Safeguarding Dataframe Schema:")
la_df.printSchema()
print("\nRows: ", la_df.count())
la_df.show(5, truncate=False, vertical=True)
print("\n\n")

print("NHS Dataframe Schema:")
nhs_df.printSchema()
print("\nRows: ", nhs_df.count())
nhs_df.show(5, truncate=False, vertical=True)
print("\n\n")

# Null value audit to see where valid and invalid null's appear
cad_null_audit = cad_df.select(
    [
        F.sum(
            F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)
        ).alias(c)
        for c in cad_df.columns
    ]
)

la_null_audit = la_df.select(
    [
        F.sum(
            F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)
        ).alias(c)
        for c in la_df.columns
    ]
)

nhs_null_audit = (
    nhs_df.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")
    if "_corrupt_record" in nhs_df.columns
    else nhs_df
)


def build_null_checks(schema: StructType, prefix: str = "") -> list:
    exprs = []
    for field in schema.fields:
        path = f"{prefix}.{field.name}" if prefix else field.name
        col = F.col(path)
        dt = field.dataType

        if isinstance(dt, StructType):
            # Recurse into nested JSON objects to inspect their leaf fields
            exprs.extend(build_null_checks(dt, path))
        elif isinstance(dt, StringType):
            is_empty = col.isNull() | (F.trim(col) == "")
            exprs.append(F.sum(F.when(is_empty, 1).otherwise(0)).alias(path))
        elif isinstance(dt, (ArrayType, MapType)):
            # For actual maps/arrays: check null OR zero elements
            is_empty = col.isNull() | (F.size(col) == 0)
            exprs.append(F.sum(F.when(is_empty, 1).otherwise(0)).alias(path))
        else:
            # Booleans, integers, timestamps, etc.
            exprs.append(F.sum(F.when(col.isNull(), 1).otherwise(0)).alias(path))
    return exprs


print("CAD Null Audit:")
cad_null_audit.show(truncate=False, vertical=True)
print("\n\n")

print("LA Null Audit:")
la_null_audit.show(truncate=False, vertical=True)
print("\n\n")

print("NHS Null Audit:")
nhs_null_audit.select(build_null_checks(nhs_null_audit.schema)).show(
    truncate=False, vertical=True
)
print("\n\n")


# Checking is all data sources with rows representing an enum only contains the valid enums
(
    cad_df.groupBy("cad_priority")
    .count()
    .orderBy(F.desc("count"))
    .show(50, truncate=False)
)

(
    la_df.groupBy("restricted_flag")
    .count()
    .orderBy(F.desc("count"))
    .show(50, truncate=False)
)

(
    nhs_df.groupBy("clinical_assessment.acuity_band")
    .count()
    .orderBy(F.desc("count"))
    .show(50, truncate=False)
)


# Checking for duplicate id's
cad_df.select(
    F.count("*").alias("total_rows"), F.count_distinct("cad_ref").alias("distinct_keys")
)

cad_dup_keys = (
    cad_df.groupBy("cad_ref").count().filter(F.col("count") > 1).select("cad_ref")
)

(
    cad_df.join(cad_dup_keys, on="cad_ref", how="left_semi")
    .orderBy("cad_ref", "updated_at")
    .show(20, truncate=False)
)

la_df.select(
    F.count("*").alias("total_rows"), F.count_distinct("case_id").alias("distinct_keys")
)

la_dup_keys = (
    la_df.groupBy("case_id").count().filter(F.col("count") > 1).select("case_id")
)

(
    la_df.join(la_dup_keys, on="case_id", how="left_semi")
    .orderBy("case_id", "last_reviewed_date")
    .show(20, truncate=False)
)

nhs_df.select(
    F.count("*").alias("total_rows"),
    F.count_distinct("encounter_id").alias("distinct_keys"),
)

nhs_dup_keys = (
    nhs_df.groupBy("encounter_id")
    .count()
    .filter(F.col("count") > 1)
    .select("encounter_id")
)

(
    nhs_df.join(nhs_dup_keys, on="encounter_id", how="left_semi")
    .orderBy("encounter_id", "triage_timestamp")
    .show(20, truncate=False)
)


name_arr = input(
    "Please provide us with a name to search (Firstname Lastname e.g. 'Tom Gollick')"
).split(" ")
first_name = name_arr[0].lower().strip()
last_name = name_arr[1].lower().strip()

# NHS its patient.given_name, patient.family_name
nhs_matches = nhs_df.filter(
    (F.lower(F.trim(F.col("patient.given_name"))) == first_name)
    & (F.lower(F.trim(F.col("patient.family_name"))) == last_name)
)

print(f"Number of matching rows in NHS DF: {nhs_matches.count()}\n")
nhs_matches.show(truncate=False, vertical=True)

# LA SG is LASTNAME, Firstname or Firstname Lastname (under full_name)
la_name = F.lower(F.trim(F.regexp_replace(F.col("full_name"), r",", " ")))
la_matches = la_df.filter(la_name.contains(first_name) & la_name.contains(last_name))

print(f"Number of matching rows in LA Safeguarding DF: {la_matches.count()}\n")
la_matches.show(truncate=False, vertical=True)

# Police CAD is subject_name Firstname Lastname (NICE AND EASY :D)
cad_name = F.lower(F.trim(F.regexp_replace(F.col("subject_name"), r"\s+", " ")))
cad_matches = cad_df.filter(
    cad_name.contains(first_name) & cad_name.contains(last_name)
)

print(f"Number of matching rows for CAD DF: {cad_matches.count()}\n")
cad_matches.show(truncate=False, vertical=True)
