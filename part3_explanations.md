# Part 3 - PySpark Implementation & Resilience: Explanations

This document walks through the reasoning behind `part3_pyspark_implementation.py`.
The code itself carries `# --- 3.x: ... ---` banners that map directly onto the
section numbers below, so read them side by side.

## 3.1 Transformations and Actions

The script reads `data/sample_telemetry.csv` into a DataFrame and computes the
average `engine_temp` per `vehicle_model`. Along the way it applies a mix of
operations, and the code comments flag each one as narrow or wide:

- **Narrow dependencies** - `select()`, `filter()`, and `withColumn()`. Each of
  these can be computed purely from the data already sitting in a given
  partition; no row needs to be compared against, or combined with, a row that
  lives on a different executor. Spark can execute a whole chain of narrow
  transformations within a single stage, pipelined, without ever touching the
  network.
- **Wide dependencies** - `groupBy("vehicle_model").agg(...)` and
  `orderBy(...)`. Computing an average per model requires every row for a
  given model to be physically brought together on one executor, regardless
  of which partition it originally landed in after the CSV read. That
  requires a shuffle: data is written out, redistributed across the network,
  and read back in on the executor responsible for each key. `orderBy`
  similarly needs a global view across all partitions to produce one
  correctly-sorted result, so it too forces a shuffle.

Nothing actually executes until `avg_temp_per_model_df.show(...)` is called -
that's the **action** that triggers the whole chain (read, narrow
transformations, wide groupBy/orderBy) to run against the real data. This
lazy-evaluation behavior is expanded on in Part 4.1.

## 3.2 Optimization - Data Skew (Salting)

The sample dataset is deliberately built so that vehicle `V0001` accounts for
1000 of the roughly 1030 total rows, while every other vehicle contributes
exactly one row. A plain `groupBy("vehicle_id")` in that situation sends
~1000 rows to the single reducer task responsible for `V0001` and one row
each to every other reducer task - that one task becomes a straggler that the
whole job has to wait on, and the executor holding it may run out of memory
before the rest even finish.

The salting fix in the code works in three steps:

1. **Salt.** A random integer in `[0, SALT_BUCKETS)` is appended to every
   `vehicle_id`, producing a `salted_vehicle_id` column. `V0001`'s 1000 rows
   now scatter across `SALT_BUCKETS` (12) distinct keys - `V0001_0` through
   `V0001_11` - instead of all sharing one key.
2. **Partial aggregate.** Grouping by the salted key lets each of those 12
   buckets be summed independently and in parallel, so no single task ever
   has to process all 1000 rows alone.
3. **De-salt and finalize.** The 12 partial sums/counts per hot vehicle (a
   tiny amount of data compared to the original 1000 rows) are grouped again
   by the real `vehicle_id` and combined into the final per-vehicle average.
   This second aggregation is cheap because it's operating on partial
   results, not raw rows.

### Hash Partitioning vs. Range Partitioning

- **Hash Partitioning** sends each key to `hash(key) % num_partitions`.
  Cheap, and effective when keys are roughly uniform - but if one key
  dominates the dataset, plain hash partitioning on the raw key just puts
  all of that key's rows on one partition, reproducing the exact skew
  problem.
- **Range Partitioning** assigns contiguous sorted ranges of a key to each
  partition. It's useful when downstream consumers benefit from sorted
  output or range queries, but it requires an extra up-front sampling pass
  to pick good boundaries, and it has the same weakness as hash
  partitioning if many rows share one key or fall in the same range.

**Chosen strategy:** hash partitioning applied to the **salted** key
(`salted_vehicle_id`), via `repartition(SALT_BUCKETS * 2, "salted_vehicle_id")`
in the code. Salting is what actually solves the skew (it widens the
effective key space); hashing that wider key space is then enough to spread
the data evenly, with none of the sampling overhead range partitioning would
add. Range partitioning was not chosen because vehicle IDs have no
meaningful sort-order locality that this workload benefits from, and it
would not by itself resolve the hot-key problem.

## 3.3 Fault Tolerance

Spark's core abstraction, the **Resilient Distributed Dataset (RDD)** - and
DataFrames, which compile down to RDD operations under the hood - do not
store data multiple times for safety the way HDFS replicates each block
three times by default. Instead, every RDD/DataFrame remembers its
**lineage**: the exact sequence of transformations (read → select → filter →
withColumn → groupBy → ...) that produced it from the original source data.

If a partition is lost - an executor crashes, a node is reclaimed - Spark
does not need a replica of that exact partition sitting elsewhere. It simply
replays the recorded lineage for that partition's slice of the original
input, recomputing only what was lost. `flagged_df.explain(mode="simple")` in
the code prints exactly this recorded plan: it *is* the fault-tolerance
mechanism, not just documentation of it. This is significantly cheaper on
storage than Hadoop's replication model, at the cost of some recomputation
time when a failure actually occurs - a trade-off that works well as long as
lineage chains stay reasonably short, which is exactly the problem Part 3.4
addresses.

## 3.4 Checkpointing

The loop in the code applies 150 small `withColumn` transformations to the
same DataFrame in sequence, standing in for something like an iterative
feature-engineering pass or a gradient-descent-style update over telemetry
data. Without intervention, each iteration adds one more node to the logical
plan, so by iteration 150 the lineage graph is 150 layers deep.

Two problems follow directly from that:

- **StackOverflowError risk.** Spark's Catalyst optimizer and DAG scheduler
  walk the logical plan recursively when analyzing and executing it. A plan
  that is hundreds of levels deep can blow the JVM's call stack during that
  walk, independent of whether the cluster otherwise has enough resources to
  run the job.
- **Degraded recovery time.** If a partition is lost at iteration 148, lineage-based
  recovery (Part 3.3) means replaying all 148 preceding transformations from
  the original source data - the deeper the chain, the more expensive any
  single failure becomes.

`sc.setCheckpointDir(CHECKPOINT_DIR)` configures a reliable storage location
(HDFS or S3 in a real cluster; a local directory here for the demo), and
`iterative_df.checkpoint(eager=True)`, called every 10 iterations, writes the
current DataFrame's data out to that storage and returns a new DataFrame
whose lineage starts fresh from the checkpointed data. Everything before that
checkpoint is truncated out of the logical plan entirely.

The result: the plan the optimizer has to analyze never gets deeper than 10
steps, eliminating the StackOverflow risk, and if a failure happens after
checkpoint N, recovery only has to replay up to 10 steps from that
checkpoint rather than potentially hundreds of steps from the very
beginning - bounding recovery time regardless of how many total iterations
the job eventually runs.
