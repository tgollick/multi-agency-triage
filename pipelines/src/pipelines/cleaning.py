import operator
import re
from functools import reduce
from itertools import chain

from pyspark.sql import Column
from pyspark.sql import functions as F

_UK_POSTCODE_RE = r"^[A-Z]{1,2}\d[A-Z\d]?\d[A-Z]{2}$"

DATE_FORMATS: tuple[str, ...] = (
    "yyyy-M-d",
    "d/M/yyyy",
    "d-M-yyyy",
    "yyyy/M/d",
    "d MMM yyyy",
    "d-MMM-yyyy",
    "d MMMM yyyy",
    "yyyyMMdd",
)


TIMESTAMP_FORMATS: tuple[str, ...] = (
    # ISO-8601 with explicit offsets or 'Z'
    "yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
    "yyyy-MM-dd'T'HH:mm:ssXXX",
    "yyyy-MM-dd'T'HH:mmXXX",
    "yyyy-MM-dd'T'HH:mm:ss.SSSZ",
    "yyyy-MM-dd'T'HH:mm:ssZ",
    # ISO-8601 naive (T or space separator, with or without seconds)
    "yyyy-MM-dd'T'HH:mm:ss.SSS",
    "yyyy-MM-dd'T'HH:mm:ss",
    "yyyy-MM-dd'T'HH:mm",
    "yyyy-MM-dd HH:mm:ss.SSS",
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd HH:mm",
    # UK slash & hyphen formats (H matches both 09:05 and 9:05)
    "d/M/yyyy H:mm:ssXXX",
    "d/M/yyyy H:mm:ss z",
    "d/M/yyyy H:mm:ss",
    "d/M/yyyy H:mm",
    "d-M-yyyy H:mm:ss",
    "d-M-yyyy H:mm",
    "yyyy/M/d H:mm:ss",
    "yyyy/M/d H:mm",
    # Named month formats (common in legacy UK exports)
    "d MMM yyyy H:mm:ss",
    "d MMM yyyy H:mm",
    "d-MMM-yyyy H:mm:ss",
    "d-MMM-yyyy H:mm",
)


def parse_timestamp_utc(
    column: Column,
    formats: tuple[str, ...] = TIMESTAMP_FORMATS,
) -> Column:
    trimmed = F.trim(column)
    return F.coalesce(
        F.try_to_timestamp(
            trimmed
        ),  # Native ISO-8601 (handles microsecond precision too)
        *[F.try_to_timestamp(trimmed, F.lit(fmt)) for fmt in formats],
    )


def blank_to_null(column: Column) -> Column:
    cleaned = F.trim(F.regexp_replace(column, r"\s+", " "))
    is_blank = F.upper(cleaned).isin("", "NULL", "N/A")
    return F.when(is_blank, F.lit(None)).otherwise(cleaned)


def normalise_postcode(column: Column) -> Column:
    compact = F.upper(F.regexp_replace(column, r"\s+", ""))
    formatted = F.regexp_replace(compact, r"^(.+)(.{3})$", "$1 $2")
    return F.when(compact.rlike(_UK_POSTCODE_RE), formatted).otherwise(F.lit(None))


def normalise_phone(column: Column) -> Column:
    cleaned = F.regexp_replace(column, r"[^\d+]", "")
    local_uk = F.regexp_replace(cleaned, r"^\+440?", "0")
    return F.when(local_uk.rlike(r"^0\d{9,10}$"), local_uk).otherwise(F.lit(None))


def parse_date(column: Column, formats: tuple[str, ...] = DATE_FORMATS) -> Column:
    cleaned_date = F.trim(column)
    return F.coalesce(*[F.try_to_date(cleaned_date, fmt) for fmt in formats])


def valid_nhs_digits(column: Column) -> Column:
    cleaned = F.regexp_replace(column, r"[\s-]", "")

    is_valid_shape = cleaned.rlike(r"^\d{10}$") & ~cleaned.rlike(r"^(\d)\1{9}$")
    candidate = F.when(is_valid_shape, cleaned).otherwise(F.lit(None))

    weighted_terms = [
        F.substring(candidate, pos, 1).cast("int") * (11 - pos) for pos in range(1, 10)
    ]
    weighted_sum = reduce(operator.add, weighted_terms)

    remainder = weighted_sum % 11
    raw_check = F.lit(11) - remainder

    expected_check = F.when(raw_check == 11, F.lit(0)).otherwise(raw_check)
    actual_check = F.substring(candidate, 10, 1).cast("int")

    return F.when(expected_check == actual_check, candidate).otherwise(F.lit(None))


def parse_bool(column: Column) -> Column:
    cleaned = F.upper(F.trim(column))

    return (
        F.when(cleaned.isin("Y", "YES", "TRUE", "1"), F.lit(True))
        .when(cleaned.isin("N", "NO", "FALSE", "0"), F.lit(False))
        .otherwise(F.lit(None).cast("boolean"))
    )


def parse_name_parts(column: Column) -> Column:
    cleaned = F.trim(blank_to_null(column))
    is_last_first = cleaned.contains(",")

    # LAST, First Middle Branch
    comma_parts = F.split(cleaned, ",", 2)
    comma_family = blank_to_null(F.element_at(comma_parts, 1))
    comma_rest = blank_to_null(F.element_at(comma_parts, 2))
    comma_given = F.element_at(F.split(comma_rest, " "), 1)

    # First Middle Last Branch
    space_parts = F.split(cleaned, " ")
    space_given = F.element_at(space_parts, 1)
    space_family = F.when(
        F.size(space_parts) >= 2, F.element_at(space_parts, -1)
    ).otherwise(F.lit(None))

    # Chosing value based on is_last_first condition
    given_name = F.when(is_last_first, comma_given).otherwise(space_given)
    family_name = F.when(is_last_first, comma_family).otherwise(space_family)

    # Reordering fullname if is_last_first
    reordered_fullname = F.when(
        is_last_first, F.concat_ws(" ", comma_rest, comma_family)
    ).otherwise(cleaned)

    # Checking the value is not null and norm to upper
    full_name_norm = blank_to_null(F.upper(reordered_fullname))

    return F.struct(
        given_name.alias("given_name"),
        family_name.alias("family_name"),
        full_name_norm.alias("full_name_norm"),
    )


def normalise_enums(column: Column, mapping: dict[str, str]) -> Column:
    if not mapping:
        return F.lit(None).cast("string")

    uppercase_mapping = {
        re.sub(r"[\s-]+", "_", k.strip().upper()): v for k, v in mapping.items()
    }
    flat_pairs = list(
        chain.from_iterable((F.lit(k), F.lit(v)) for k, v in uppercase_mapping.items())
    )
    lookup_map = F.create_map(flat_pairs)

    normalised_key = F.upper(F.regexp_replace(blank_to_null(column), r"[\s-]+", "_"))
    return lookup_map[normalised_key]
