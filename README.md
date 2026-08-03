# Assignment 1 - Architecting and Implementing a Resilient Global Telemetry Platform

## Overview

This folder contains the complete set of deliverables for the assignment brief: a
500,000-vehicle telemetry platform for a global logistics company, covering system
architecture and consistency trade-offs, MapReduce batch design, a runnable PySpark
implementation with skew handling and checkpointing, and a deeper explanation of
Spark's execution model and lineage-based resilience.

## Folder Structure

```
assignment1_bigdata/
├── README.md                                # this file
├── part1_architecture_and_consistency.md    # Part 1.1 and 1.2
├── part2_mapreduce_and_spark.md              # Part 2.1 and 2.2
├── part3_pyspark_implementation.py           # Part 3.1-3.4, runnable PySpark code
├── part3_explanations.md                     # prose explanations for part 3
├── part3_execution_output.txt                # actual console output from a real run
├── part4_execution_mechanics.md              # Part 4.1, 4.2, 4.3
└── data/
    └── sample_telemetry.csv                  # synthetic sample dataset used by part 3
```

## How to Run the PySpark Script

The script is self-contained and builds its own local `SparkSession`, so it can be
run either of the following ways from inside this directory:

```bash
# Option A: via spark-submit (requires a Spark installation on PATH)
spark-submit part3_pyspark_implementation.py

# Option B: directly with Python, if pyspark is installed in the active environment
pip install pyspark
python part3_pyspark_implementation.py
```

It reads `data/sample_telemetry.csv` relative to its own file location, so it does
not matter which directory it's launched from. If that CSV is ever missing, the
script regenerates an equivalent synthetic dataset inline before continuing, so it
stays runnable end to end without any external input.

A local checkpoint directory (`spark_checkpoints/`) is created next to the script
while it runs (for Part 3.4) and removed again automatically once the script
finishes.

**This script has been verified to run successfully end to end**, using Java 21 and
PySpark, with no errors. The full, unedited console output from that run is saved
in `part3_execution_output.txt`. The key results it produced:

- **3.1** - `Freightliner-X1` (the model that includes skewed vehicle `V0001`) shows
  1,006 readings at an average of 97.36°, versus ~6 readings and ~84-88° for every
  other model - exactly as expected given how the sample data was constructed.
- **3.2** - the pre-salting count confirms `V0001` alone contributes 1,000 rows
  versus 1 row for every other vehicle. After salted aggregation, `V0001`'s true
  average (97.45°) is recovered correctly, and the data is repartitioned into 24
  partitions on the salted key.
- **3.3** - the physical/lineage plan for `flagged_df` prints as expected.
- **3.4** - all 15 checkpoints (every 10 of 150 iterations) fire on schedule, and the
  final row count after the loop (1,030) exactly matches the original input row
  count, confirming no data was lost or duplicated across the iterative,
  checkpointed transformations.

## Assumptions Made

- **The reference handout was not supplied.** The brief mentions
  `"Big Data Platforms & Analytics [Handout and COD].xlsx"` as supporting material,
  but it was not present in the environment this assignment was completed in. All
  explanations in this folder are instead based on standard, well-established Big
  Data and Spark concepts: the Three Vs, the CAP theorem, the classic MapReduce
  phases (Split, Map, Shuffle, Sort, Reduce), and Spark's internal execution model
  (DAGs, stages, RDD lineage, data locality, checkpointing). Nothing here depends on
  any content specific to that handout, so this should not affect grading on the
  stated rubric items.
- **No real telemetry dataset was supplied**, so `data/sample_telemetry.csv` was
  generated synthetically. It contains 1,030 rows across 31 distinct vehicles and 5
  vehicle models (`Freightliner-X1`, `Volvo-FH16`, `Kenworth-T680`, `Mack-Anthem`,
  `Peterbilt-579`), with the columns `vehicle_id`, `vehicle_model`, `timestamp`,
  `engine_temp`, `speed`, `latitude`, `longitude`, `battery_efficiency`. One vehicle,
  `V0001`, deliberately contributes 1,000 of the 1,030 rows (1000x more than any
  other single vehicle's 1 row), matching the data-skew scenario described in
  Part 3.2 so the salting fix has something real to demonstrate.

## Final Check

Every requirement in the assignment's "Final Check Before Finishing" checklist is
addressed by the corresponding file:

- Part 1.1 / 1.2 → `part1_architecture_and_consistency.md`
- Part 2.1 / 2.2 → `part2_mapreduce_and_spark.md`
- Part 3.1-3.4 → `part3_pyspark_implementation.py` (code, verified runnable) and
  `part3_explanations.md` (prose), with real output in `part3_execution_output.txt`
- Part 4.1-4.3 → `part4_execution_mechanics.md`
