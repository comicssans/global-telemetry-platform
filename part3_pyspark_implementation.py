"""
Part 3 - PySpark Implementation & Resilience
=============================================

Historical batch processing of vehicle telemetry data for a 500,000-vehicle
logistics fleet. This script is self-contained and runnable with:

    spark-submit part3_pyspark_implementation.py

or directly with `python part3_pyspark_implementation.py` provided pyspark is
installed locally (it builds its own local[*] SparkSession below).

It reads data/sample_telemetry.csv, which was generated up front with an
intentional skew: vehicle_id "V0001" has roughly 1000x more log rows than any
other single vehicle, which is exactly the scenario Part 3.2 asks us to fix
with salting.

Sections are marked with "# --- 3.x: ... ---" banners so each requirement in
the assignment brief maps to an obvious block of code below.
"""

import os
import random
import shutil

from pyspark.sql import SparkSession, functions as F


# ---------------------------------------------------------------------------
# Spark session setup
# ---------------------------------------------------------------------------
spark = (
    SparkSession.builder
    .appName("FleetTelemetryBatchProcessing")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")  # small for a local/demo run
    .getOrCreate()
)
sc = spark.sparkContext
sc.setLogLevel("WARN")

# Resolve paths relative to this file so it runs the same way from any cwd.
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_PATH = os.path.join(BASE_DIR, "data", "sample_telemetry.csv")
CHECKPOINT_DIR = os.path.join(BASE_DIR, "spark_checkpoints")


# ---------------------------------------------------------------------------
# Data generation fallback: if data/sample_telemetry.csv is missing for any
# reason, regenerate a small synthetic dataset inline so the script is still
# runnable end to end without external input. The committed CSV under data/
# already contains this same shape of data (with the required 1000x skew).
# ---------------------------------------------------------------------------
def generate_synthetic_csv_if_missing(path: str) -> None:
    if os.path.exists(path):
        return

    os.makedirs(os.path.dirname(path), exist_ok=True)
    random.seed(42)
    models = ["Freightliner-X1", "Volvo-FH16", "Kenworth-T680", "Mack-Anthem", "Peterbilt-579"]

    rows = ["vehicle_id,vehicle_model,timestamp,engine_temp,speed,latitude,longitude,battery_efficiency"]

    # Skewed vehicle: 1000 rows, 1000x more than any single normal vehicle below.
    for i in range(1000):
        ts = f"2026-07-20T00:{(i * 30 // 60) % 60:02d}:{(i * 30) % 60:02d}"
        rows.append(
            f"V0001,{models[0]},{ts},{85 + random.random() * 25:.1f},"
            f"{random.random() * 80:.1f},{33.0 + random.random() * 8.0:.4f},"
            f"{-112.0 - random.random() * 8.0:.4f},{70 + random.random() * 28:.1f}"
        )

    # 30 normal vehicles, 1 row each.
    for v in range(2, 32):
        vid = f"V{v:04d}"
        model = models[v % len(models)]
        ts = f"2026-07-20T{(v % 24):02d}:{(v * 7) % 60:02d}:00"
        rows.append(
            f"{vid},{model},{ts},{75 + random.random() * 20:.1f},"
            f"{random.random() * 70:.1f},{25.0 + random.random() * 24.0:.4f},"
            f"{-125.0 + random.random() * 58.0:.4f},{60 + random.random() * 38:.1f}"
        )

    with open(path, "w") as f:
        f.write("\n".join(rows) + "\n")


generate_synthetic_csv_if_missing(DATA_PATH)


# ---------------------------------------------------------------------------
# --- 3.1: Transformations and Actions ---
# Ingest the data and calculate the average engine temperature per vehicle
# model. Narrow vs. wide dependencies are called out inline below.
# ---------------------------------------------------------------------------

# read.csv(...) triggers a job to infer the schema/read the header, but the
# resulting DataFrame itself is just a description of work (lazy) until an
# action is called further down. See Part 4.1 for the lazy-evaluation model.
telemetry_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(DATA_PATH)
)

# NARROW dependency: select() only touches columns within each partition,
# no data needs to move between partitions/executors to produce the output.
narrowed_df = telemetry_df.select(
    "vehicle_id", "vehicle_model", "engine_temp", "speed", "battery_efficiency"
)

# NARROW dependency: filter() (a WHERE clause) is also row-local -- each
# partition can decide independently whether a row passes, no shuffle needed.
valid_readings_df = narrowed_df.filter(F.col("engine_temp").isNotNull())

# NARROW dependency: withColumn() computes a new column per row using only
# that row's existing values -- still no cross-partition movement required.
flagged_df = valid_readings_df.withColumn(
    "is_overheating", F.col("engine_temp") > 100
)

# WIDE dependency: groupBy(...).agg(...) is a shuffle boundary. Spark must
# redistribute every row so that all rows sharing the same vehicle_model end
# up on the same executor/partition before the average can be computed --
# this is the direct DataFrame-API analogue of the MapReduce Shuffle+Reduce
# phases described in Part 2.1.
avg_temp_per_model_df = (
    flagged_df.groupBy("vehicle_model")
    .agg(
        F.round(F.avg("engine_temp"), 2).alias("avg_engine_temp"),
        F.count("*").alias("reading_count"),
    )
    # WIDE dependency: orderBy() also requires a global shuffle/sort across
    # partitions to produce a single, totally-ordered result.
    .orderBy(F.col("avg_engine_temp").desc())
)

# ACTION: show() is what actually triggers execution of everything built up
# above (the read, the narrow transformations, and the wide groupBy/orderBy).
# Nothing before this line has actually run against the full dataset yet.
print("\n=== 3.1: Average engine temperature per vehicle model ===")
avg_temp_per_model_df.show(truncate=False)


# ---------------------------------------------------------------------------
# --- 3.2: Optimization - Data Skew (Salting) ---
# Scenario: vehicle_id "V0001" produces ~1000x more rows than any other
# single vehicle (see data/sample_telemetry.csv), which would make a plain
# groupBy("vehicle_id") send a hugely disproportionate number of rows to one
# reducer/executor -- that executor becomes the straggler that the whole job
# waits on.
# ---------------------------------------------------------------------------

SALT_BUCKETS = 12  # number of salt values spread across the skewed key

print("\n=== 3.2: Row counts per vehicle_id BEFORE salting (shows the skew) ===")
telemetry_df.groupBy("vehicle_id").count().orderBy(F.col("count").desc()).show(5)

# Step 1: append a random salt (0..SALT_BUCKETS-1) to every key. This spreads
# what used to be one hot key (V0001) across SALT_BUCKETS distinct salted
# keys, so the shuffle for V0001's rows now fans out across many partitions
# instead of collapsing onto a single one.
salted_df = telemetry_df.withColumn(
    "salted_vehicle_id",
    F.concat(F.col("vehicle_id"), F.lit("_"), (F.rand() * SALT_BUCKETS).cast("int"))
)

# Step 2: partial aggregation on the salted key. Each salted partition of
# V0001's data (V0001_0, V0001_1, ... V0001_11) is aggregated independently
# and in parallel, instead of one executor processing all 1000 rows alone.
partial_agg_df = salted_df.groupBy("vehicle_id", "salted_vehicle_id").agg(
    F.sum("engine_temp").alias("partial_temp_sum"),
    F.count("*").alias("partial_count"),
)

# Step 3: strip the salt back off (group by the real vehicle_id only) and do
# the final, cheap aggregation over the much smaller set of partial results
# (SALT_BUCKETS partial rows per hot key instead of 1000 raw rows).
final_avg_by_vehicle_df = (
    partial_agg_df.groupBy("vehicle_id")
    .agg(
        F.round((F.sum("partial_temp_sum") / F.sum("partial_count")), 2).alias("avg_engine_temp"),
        F.sum("partial_count").alias("total_readings"),
    )
    .orderBy(F.col("total_readings").desc())
)

print("\n=== 3.2: Average engine temp per vehicle_id AFTER salted aggregation ===")
final_avg_by_vehicle_df.show(5)

# --- Partitioning strategy: Hash Partitioning vs. Range Partitioning ---
#
# Hash Partitioning assigns each key to a partition via hash(key) % num_partitions.
# It is cheap to compute and, for a UNIFORMLY distributed key space, spreads
# rows evenly across partitions. Its weakness is exactly this telemetry
# scenario: if one key (V0001) is wildly more frequent than the rest, every
# row for that key hashes to the SAME partition, so hash partitioning alone
# reproduces the skew rather than fixing it -- which is precisely why the
# salting step above is layered on top of it (salting artificially widens
# the effective key space so hash partitioning has more distinct keys to
# spread the hot vehicle across).
#
# Range Partitioning assigns contiguous ranges of a sort key to each
# partition (e.g. partition 0 gets vehicle_ids "A"-"F", partition 1 gets
# "G"-"M", etc.). It preserves ordering, which is valuable for range scans,
# but it is a poor fit here for the same reason plain hash partitioning is:
# if many of V0001's rows fall in the same lexical range, they still all
# land in one partition, and range partitioning also requires an extra
# sampling pass over the data up front to determine good range boundaries.
#
# Chosen strategy: HASH partitioning on the SALTED key (vehicle_id + random
# salt), not on the raw vehicle_id and not range partitioning. Hashing the
# salted key is what actually breaks up the hot key across many partitions;
# range partitioning would need per-key boundary tuning to achieve the same
# effect and still doesn't solve the "one key, many rows" problem the way
# salting + hash partitioning does.
repartitioned_df = salted_df.repartition(SALT_BUCKETS * 2, "salted_vehicle_id")
print(f"\n=== 3.2: Data repartitioned into {repartitioned_df.rdd.getNumPartitions()} "
      f"partitions via hash partitioning on the salted key ===")


# ---------------------------------------------------------------------------
# --- 3.3: Fault Tolerance (RDDs & Lineage) ---
# No executable code is strictly required for this sub-part (it is a
# conceptual explanation, expanded in part3_explanations.md), but the block
# below demonstrates the idea directly: Spark can always recompute a lost
# partition of `flagged_df` from its lineage (the recorded chain of
# read -> select -> filter -> withColumn transformations above) without
# Spark itself needing to keep 3 replicated copies of that data the way
# Hadoop's HDFS replicates raw blocks.
# ---------------------------------------------------------------------------
print("\n=== 3.3: Logical lineage plan for flagged_df (this IS the fault-tolerance mechanism) ===")
flagged_df.explain(mode="simple")


# ---------------------------------------------------------------------------
# --- 3.4: Checkpointing ---
# Scenario: simulate a lineage graph that grows excessively long by looping
# many times over the same DataFrame, applying a small transformation on
# each pass (as an iterative feature-engineering / gradient-descent-style
# workload on the telemetry data would do). Without intervention, Spark's
# logical plan for this DataFrame grows one layer deeper on every iteration,
# eventually risking a StackOverflowError when the plan is analyzed/optimized
# and creating unbounded recompute cost if a partition is lost late in the
# loop.
# ---------------------------------------------------------------------------
sc.setCheckpointDir(CHECKPOINT_DIR)  # required before .checkpoint() can be used

ITERATIONS = 150
CHECKPOINT_EVERY = 10  # truncate the lineage at a bounded interval

iterative_df = flagged_df.select("vehicle_id", "vehicle_model", "engine_temp")

print(f"\n=== 3.4: Simulating {ITERATIONS} iterative transformations with checkpointing "
      f"every {CHECKPOINT_EVERY} steps ===")

for i in range(1, ITERATIONS + 1):
    # A trivial per-iteration transformation standing in for e.g. one step
    # of an iterative numerical update on engine_temp. Each call to
    # withColumn adds one more node to the logical plan / lineage graph.
    iterative_df = iterative_df.withColumn(
        "engine_temp", F.col("engine_temp") + F.lit(0.001 * i) - F.lit(0.001 * i)
    )

    if i % CHECKPOINT_EVERY == 0:
        # .checkpoint() materializes the DataFrame to CHECKPOINT_DIR (reliable
        # storage) RIGHT NOW and returns a new DataFrame whose lineage starts
        # fresh from that checkpointed data -- everything before this point
        # in the loop is truncated out of the logical plan. This bounds both
        # the depth of the DAG the analyzer has to walk and the amount of
        # recomputation needed if a later partition is lost.
        iterative_df = iterative_df.checkpoint(eager=True)
        print(f"  checkpointed at iteration {i} -- lineage truncated")

print("\n=== 3.4: Final row count after 150 iterations with periodic checkpointing ===")
print(iterative_df.count())
print(
    "If we had NOT checkpointed, the logical plan above would carry all "
    f"{ITERATIONS} chained withColumn() calls, risking a StackOverflowError "
    "during plan analysis/optimization and forcing a full 150-step "
    "recomputation from the original read() on any failure. With "
    f"checkpointing every {CHECKPOINT_EVERY} steps, at most {CHECKPOINT_EVERY} "
    "steps ever need to be recomputed, and the plan depth stays bounded."
)


# ---------------------------------------------------------------------------
# Cleanup
# ---------------------------------------------------------------------------
spark.stop()

# Remove the local checkpoint directory created by this demo run so repeat
# runs of the script start from a clean state (this is a demo/local-run
# convenience only -- in a real cluster, CHECKPOINT_DIR would point at HDFS/S3
# and would typically be left in place / managed by a retention policy).
if os.path.exists(CHECKPOINT_DIR):
    shutil.rmtree(CHECKPOINT_DIR, ignore_errors=True)
