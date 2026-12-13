
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, countDistinct, when


def validate_parking_events(df: DataFrame) -> dict:
    """
    Validate parking event data before Lakehouse processing.
    Expected schema:
    event_id, place_id, zone, occupied, timestamp
    """

    required_columns = {
        "event_id", "place_id", "zone", "occupied", "timestamp"
    }

    missing = required_columns - set(df.columns)
    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    total = df.count()

    invalid = df.filter(
        col("event_id").isNull()
        | (col("event_id") == "")
        | (~col("place_id").rlike("^P[0-9]{3}$"))
        | (~col("zone").isin("A", "B", "C", "D"))
        | (~col("occupied").isin(0, 1))
        | col("timestamp").isNull()
    ).count()

    duplicates = (
        df.groupBy("event_id")
        .agg(count("*").alias("n"))
        .filter(col("n") > 1)
        .count()
    )

    valid = total - invalid

    return {
        "total_records": total,
        "invalid_records": invalid,
        "duplicate_event_ids": duplicates,
        "valid_records": valid,
        "quality_passed": invalid == 0 and duplicates == 0,
    }


def validate_parking_places(df: DataFrame) -> dict:
    """Validate the latest state of parking places."""

    required = {"place_id", "zone", "occupied", "timestamp"}
    missing = required - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")

    invalid = df.filter(
        (~col("place_id").rlike("^P(00[1-9]|0[1-9][0-9]|100)$"))
        | (~col("zone").isin("A", "B", "C", "D"))
        | (~col("occupied").isin(0, 1))
        | col("timestamp").isNull()
    ).count()

    duplicate_places = (
        df.groupBy("place_id")
        .agg(count("*").alias("n"))
        .filter(col("n") > 1)
        .count()
    )

    return {
        "total_places": df.count(),
        "invalid_records": invalid,
        "duplicate_places": duplicate_places,
        "quality_passed": invalid == 0 and duplicate_places == 0,
    }


def validate_zone_distribution(df: DataFrame) -> dict:
    """Check the expected capacity of 25 places per zone."""

    distribution = {
        row["zone"]: row["total"]
        for row in df.groupBy("zone")
        .agg(countDistinct("place_id").alias("total"))
        .collect()
    }

    expected = {"A": 25, "B": 25, "C": 25, "D": 25}

    return {
        "distribution": distribution,
        "missing_or_incomplete_zones": {
            zone: expected[zone] - distribution.get(zone, 0)
            for zone in expected
            if distribution.get(zone, 0) != expected[zone]
        },
        "quality_passed": distribution == expected,
    }
