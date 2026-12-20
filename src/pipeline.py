import argparse
import logging
import sys
import time
from contextlib import redirect_stdout
from pathlib import Path

import duckdb
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


ROOT = Path(__file__).resolve().parents[1]


def setup_logging():
    (ROOT / "logs").mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.FileHandler(ROOT / "logs" / "pipeline.log", encoding="utf-8"),
            logging.StreamHandler(sys.stdout),
        ],
        force=True,
    )


def timed(label, action):
    started = time.perf_counter()
    result = action()
    elapsed = time.perf_counter() - started
    logging.info("METRIC name=%s seconds=%.3f", label, elapsed)
    return result, elapsed


def log_plan(label, dataframe):
    plan_path = ROOT / "logs" / f"{label}_plan.txt"
    with plan_path.open("w", encoding="utf-8") as output:
        with redirect_stdout(output):
            dataframe.explain("formatted")
    logging.info("PLAN name=%s path=%s", label, plan_path.relative_to(ROOT))
    plan_text = plan_path.read_text(encoding="utf-8")
    for line in plan_text.splitlines():
        if any(term in line for term in ("BroadcastHashJoin", "SortMergeJoin", "PartitionFilters")):
            logging.info("PLAN_DETAIL name=%s %s", label, line.strip())


def normalize_payments(dataframe):
    normalized = F.lower(F.trim(F.col("payment")))
    return dataframe.withColumn(
        "payment",
        F.when(normalized.isin("card", "cash", "app"), normalized)
        .otherwise(F.lit("unknown")),
    )


def comparable_rows(dataframe):
    return {
        (
            row["district"],
            row["pickup_day"],
            int(row["trip_count"]),
            round(float(row["revenue"]), 6),
            round(float(row["avg_distance_km"]), 6),
        )
        for row in dataframe.collect()
    }


def run(sid):
    trips_dir = ROOT / f"trips_{sid}"
    zones_path = ROOT / f"zones_{sid}.csv"
    if not trips_dir.is_dir() or not zones_path.is_file():
        raise FileNotFoundError(
            f"Missing generated data. Run: python gen_w5.py {sid}"
        )

    app_name = f"w5_M{sid}"
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setJobDescription("week5 - data preparation and metrics")
    logging.info(
        "SESSION name=%s master=%s shuffle_partitions=%s spark_ui=%s",
        app_name,
        spark.sparkContext.master,
        spark.conf.get("spark.sql.shuffle.partitions"),
        spark.sparkContext.uiWebUrl,
    )

    try:
        raw = spark.read.parquet(str(trips_dir))
        raw_count, _ = timed("raw_count", raw.count)
        logging.info("DATA row_count=%s partitions=%s", raw_count, raw.rdd.getNumPartitions())
        raw.printSchema()

        schema = StructType(
            [
                StructField("zone_id", IntegerType(), False),
                StructField("district", StringType(), False),
            ]
        )
        zones = spark.read.schema(schema).option("header", True).csv(str(zones_path))
        variants = raw.groupBy("payment").count().orderBy("payment").collect()
        invalid_count, _ = timed(
            "invalid_fares", lambda: raw.filter(F.col("fare") < 0).count()
        )
        noncanonical_payment_count, _ = timed(
            "noncanonical_payments",
            lambda: raw.filter(
                F.col("payment") != F.lower(F.trim("payment"))
            ).count(),
        )
        logging.info(
            "CLEANING invalid_negative_fare=%s noncanonical_payment=%s payment_variants=%s",
            invalid_count,
            noncanonical_payment_count,
            [(row["payment"], row["count"]) for row in variants],
        )

        clean = normalize_payments(raw.filter(F.col("fare") >= 0)).withColumn(
            "pickup_day", F.to_date("pickup_ts")
        )
        clean.createOrReplaceTempView("clean_trips")
        zones.createOrReplaceTempView("zones")

        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        broadcast_join = clean.join(
            F.broadcast(zones),
            clean.pickup_zone == zones.zone_id,
            "inner",
        )
        broadcast_agg = broadcast_join.groupBy("district", "pickup_day").agg(
            F.count("*").alias("trip_count"),
            F.sum("fare").alias("revenue"),
            F.avg("distance_km").alias("avg_distance_km"),
        )
        log_plan("broadcast_join", broadcast_agg)
        _, broadcast_seconds = timed(
            "broadcast_join_aggregation", lambda: broadcast_agg.count()
        )

        plain_join = clean.join(
            zones,
            clean.pickup_zone == zones.zone_id,
            "inner",
        )
        plain_agg = plain_join.groupBy("district", "pickup_day").agg(
            F.count("*").alias("trip_count"),
            F.sum("fare").alias("revenue"),
            F.avg("distance_km").alias("avg_distance_km"),
        )
        log_plan("non_broadcast_join", plain_agg)
        _, non_broadcast_seconds = timed(
            "non_broadcast_join_aggregation", lambda: plain_agg.count()
        )

        sql_agg = spark.sql(
            """
            SELECT /*+ BROADCAST(z) */
                z.district,
                CAST(t.pickup_ts AS DATE) AS pickup_day,
                COUNT(*) AS trip_count,
                SUM(t.fare) AS revenue,
                AVG(t.distance_km) AS avg_distance_km
            FROM clean_trips t
            INNER JOIN zones z ON t.pickup_zone = z.zone_id
            GROUP BY z.district, CAST(t.pickup_ts AS DATE)
            """
        )
        if comparable_rows(broadcast_agg) != comparable_rows(sql_agg):
            raise AssertionError("DataFrame and Spark SQL aggregate results differ")
        logging.info("SQL_EQUIVALENCE result=PASS")

        zone_counts = clean.groupBy("pickup_zone").count().cache()
        _, skew_seconds = timed("zone_groupby_materialize", zone_counts.count)
        total_clean = zone_counts.agg(F.sum("count")).first()[0]
        hot_zone = zone_counts.orderBy(F.desc("count")).first()
        hot_share = 100.0 * hot_zone["count"] / total_clean
        logging.info(
            "SKEW zone=%s trips=%s total=%s share_percent=%.4f groupby_seconds=%.3f",
            hot_zone["pickup_zone"],
            hot_zone["count"],
            total_clean,
            hot_share,
            skew_seconds,
        )

        salt_buckets = 16
        salted_partial = (
            clean.withColumn(
                "salt",
                F.pmod(F.xxhash64("trip_id"), F.lit(salt_buckets)),
            )
            .groupBy("pickup_zone", "salt")
            .agg(
                F.count("*").alias("partial_count"),
                F.sum("fare").alias("partial_revenue"),
            )
        )
        salted = salted_partial.groupBy("pickup_zone").agg(
            F.sum("partial_count").alias("trip_count"),
            F.sum("partial_revenue").alias("revenue"),
        )
        unsalted = clean.groupBy("pickup_zone").agg(
            F.count("*").alias("trip_count"),
            F.sum("fare").alias("revenue"),
        )
        salted_rows, salted_seconds = timed(
            "salted_two_stage_aggregation", lambda: salted.orderBy("pickup_zone").collect()
        )
        unsalted_rows, _ = timed(
            "unsalted_zone_aggregation", lambda: unsalted.orderBy("pickup_zone").collect()
        )
        if [
            (r["pickup_zone"], r["trip_count"], round(r["revenue"], 5))
            for r in salted_rows
        ] != [
            (r["pickup_zone"], r["trip_count"], round(r["revenue"], 5))
            for r in unsalted_rows
        ]:
            raise AssertionError("Salted and unsalted results differ")
        logging.info("SALTING buckets=%s equality=PASS seconds=%.3f", salt_buckets, salted_seconds)
        zone_counts.unpersist()

        zone_agg = clean.groupBy("pickup_zone").agg(
            F.count("*").alias("trip_count"),
            F.sum("fare").alias("revenue"),
        )
        shuffle_times = {}
        for partitions in (200, 8):
            spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
            _, elapsed = timed(
                f"shuffle_partitions_{partitions}",
                lambda: zone_agg.collect(),
            )
            shuffle_times[partitions] = elapsed

        two_aggregations = lambda frame: (
            frame.groupBy("pickup_zone").count().collect(),
            frame.groupBy("payment").agg(F.sum("fare").alias("revenue")).collect(),
        )
        _, uncached_seconds = timed("two_aggregations_uncached", lambda: two_aggregations(clean))
        clean.cache()
        _, cache_fill_seconds = timed("cache_materialization", clean.count)
        _, cached_seconds = timed("two_aggregations_cached", lambda: two_aggregations(clean))
        clean.unpersist()
        logging.info(
            "PERFORMANCE shuffle_200=%.3f shuffle_8=%.3f uncached=%.3f "
            "cache_fill=%.3f cached_actions=%.3f",
            shuffle_times[200],
            shuffle_times[8],
            uncached_seconds,
            cache_fill_seconds,
            cached_seconds,
        )

        duckdb_connection = duckdb.connect(":memory:")
        duckdb_query = f"""
            SELECT pickup_zone, COUNT(*) AS trip_count, SUM(fare) AS revenue
            FROM read_parquet('{trips_dir.as_posix()}/*.parquet')
            WHERE fare >= 0
            GROUP BY pickup_zone
            ORDER BY pickup_zone
        """
        duck_rows, duckdb_seconds = timed(
            "duckdb_zone_aggregation",
            lambda: duckdb_connection.execute(duckdb_query).fetchall(),
        )
        if [
            (int(row["pickup_zone"]), int(row["trip_count"]), round(float(row["revenue"]), 5))
            for row in unsalted_rows
        ] != [
            (int(row[0]), int(row[1]), round(float(row[2]), 5))
            for row in duck_rows
        ]:
            raise AssertionError("Spark and DuckDB zone aggregates differ")
        logging.info(
            "DUCKDB_EQUIVALENCE result=PASS seconds=%.3f spark_unsalted_seconds=%.3f",
            duckdb_seconds,
            shuffle_times[8],
        )
        duckdb_connection.close()

        # Keep one small result row per district and day in the partitioned lake.
        spark.conf.set("spark.sql.shuffle.partitions", "8")
        lake_output = ROOT / "lake" / "district_day"
        (
            broadcast_agg.repartition(8, "pickup_day")
            .write.mode("overwrite")
            .partitionBy("pickup_day")
            .parquet(str(lake_output))
        )
        day_dirs = [p for p in lake_output.glob("pickup_day=*") if p.is_dir()]
        parquet_files = list(lake_output.rglob("*.parquet"))
        logging.info(
            "LAKE day_directories=%s parquet_files=%s output=%s",
            len(day_dirs),
            len(parquet_files),
            lake_output.relative_to(ROOT),
        )

        lake_df = spark.read.parquet(str(lake_output))
        one_day = lake_df.filter(F.col("pickup_day") == F.lit("2026-01-03"))
        log_plan("partition_pruning", one_day)
        pruning_count, _ = timed("partition_pruned_day_count", one_day.count)
        logging.info("PRUNING day=2026-01-03 rows=%s", pruning_count)
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", type=int, required=True)
    args = parser.parse_args()
    setup_logging()
    run(args.id)


if __name__ == "__main__":
    main()
