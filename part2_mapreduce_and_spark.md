# Part 2 - Batch Processing & MapReduce

## 2.1 Logical Flow

**Goal:** aggregate total miles driven per vehicle model from raw telemetry logs.

Assume the raw logs are line-oriented records, one reading per line, already
containing a computed distance delta for that reading interval (in a real pipeline
this delta would itself be derived from consecutive GPS points, but for the MapReduce
job we treat it as an input field so the example stays readable):

```
vehicle_id, vehicle_model, timestamp, miles_delta
```

### 1. Split

The raw telemetry files sitting in HDFS (or S3) are broken into **input splits**,
typically aligned to HDFS block boundaries (e.g. 128 MB each). Each split is handed to
a separate **Map task**, which runs on the node that already holds that block of data
(data locality - see Part 4.2). For a fleet-wide log file, this might mean a single
day's telemetry file is broken into dozens or hundreds of splits, each processed in
parallel by a different mapper running on a different node.

### 2. Map

Each Map task reads its split line by line and emits an intermediate key-value pair
per record:

```
map(line):
    vehicle_id, vehicle_model, timestamp, miles_delta = parse(line)
    emit(key = vehicle_model, value = miles_delta)
```

The mapper does no aggregation itself - it purely re-shapes each raw record into a
`(vehicle_model, miles_delta)` pair, discarding fields that are not needed for this
particular job (vehicle_id and timestamp are dropped here since the aggregation is
only by model).

### 3. Shuffle

Once mappers finish emitting, the framework's **shuffle** phase takes over: every
intermediate pair produced anywhere in the cluster is transferred across the network
so that all pairs sharing the same key end up on the same reducer. This is the
expensive, network-bound part of the job - every `(vehicle_model, miles_delta)` pair
for, say, "Model-X" needs to leave whatever node produced it and land on the one
reducer instance responsible for "Model-X," no matter which mapper originally emitted
it. This is a **wide dependency**: the reducer cannot start until data from
potentially every mapper has arrived.

### 4. Sort

Before the reducer sees its data, the framework **sorts** the incoming key-value
pairs by key. In classic Hadoop MapReduce this sort is what makes the grouping in the
next step trivial - because all pairs are sorted by key, all values for a given key
are guaranteed to be contiguous, so the reducer can iterate through them in one linear
pass rather than searching. For our job, this means all `miles_delta` values for
"Model-X" arrive as one contiguous run, followed by all values for "Model-Y," and so
on, alphabetically or by whatever key ordering the framework uses.

### 5. Reduce

The Reduce task receives, for each unique key, an iterator over all the values that
share that key, and folds them into a single output value:

```
reduce(key = vehicle_model, values = [miles_delta, miles_delta, ...]):
    emit(key = vehicle_model, value = sum(values))
```

The output is one line per vehicle model: the total miles driven by every vehicle of
that model, across the entire fleet, for the period covered by the input files.

### Worked Example

**Sample raw input rows** (three vehicles, two models):

```
vehicle_id, vehicle_model, timestamp,           miles_delta
V001,       Model-X,       2026-07-26T08:00:00, 12.4
V002,       Model-X,       2026-07-26T08:00:00, 9.8
V003,       Model-Y,       2026-07-26T08:00:00, 15.1
V001,       Model-X,       2026-07-26T08:05:00, 11.9
V003,       Model-Y,       2026-07-26T08:05:00, 14.7
```

**After Map** (each row becomes a `(model, delta)` pair - order shown as emitted,
possibly from different mapper tasks running on different splits):

```
(Model-X, 12.4)
(Model-X, 9.8)
(Model-Y, 15.1)
(Model-X, 11.9)
(Model-Y, 14.7)
```

**After Shuffle + Sort** (grouped and ordered by key, ready for the reducer):

```
Model-X -> [12.4, 9.8, 11.9]
Model-Y -> [15.1, 14.7]
```

**After Reduce** (final output - total miles per vehicle model):

```
Model-X, 34.1
Model-Y, 29.8
```

That final two-line table is exactly the output a MapReduce job over the full fleet's
logs would produce, just scaled up from three vehicles and five readings to 500,000
vehicles and billions of readings - the logical flow does not change, only the number
of splits, mappers, and reducers involved.

---

## 2.2 Hadoop vs Spark for Iterative Machine Learning

Classic Hadoop MapReduce is fundamentally **disk-bound**: every job reads its input
from disk (HDFS), and every job's output - including the intermediate output between
a Map phase and a Reduce phase - is written back to disk before the next stage can
read it. For a single pass over a dataset (like the miles-per-model job in 2.1),
that overhead is acceptable - you pay the disk I/O cost once. But predictive
maintenance workloads are not single-pass. Training a model with gradient descent, or
running iterative clustering (k-means) over telemetry features like engine
temperature trends and battery-efficiency curves, means running dozens or hundreds of
passes over essentially the same dataset, updating a small amount of state (model
weights, cluster centroids) each time.

If each of those passes were a separate Hadoop MapReduce job, the same telemetry data
would be read from disk, processed, and written back to disk on every single
iteration. With hundreds of iterations, that disk I/O is paid hundreds of times over,
even though the underlying data being iterated on has not changed at all - only the
small amount of model state has. Disk I/O throughput (see Part 1.1) is orders of
magnitude slower than memory access, so this repeated round-trip becomes the dominant
cost of the entire training job, not the actual computation.

**Spark's in-memory computing model** removes that repeated cost. Spark represents
the dataset as an RDD or DataFrame that, once computed, can be explicitly cached
(`.cache()`/`.persist()`) in the cluster's collective RAM across all the executor
nodes. On the first pass, Spark reads the raw telemetry data from disk once and
materializes it in memory. On every subsequent iteration of the gradient descent loop
or clustering algorithm, Spark reuses that in-memory representation directly - no disk
read, no re-parsing of raw files - and only the small amount of new model state
generated by that iteration needs to be computed and (optionally) written out.

The practical effect for this telemetry platform: a predictive-maintenance model that
might take hours to train under a naive disk-bound MapReduce approach (dominated by
I/O wait, not computation) can train in a fraction of that time under Spark, simply
because the expensive part - moving the multi-gigabyte telemetry dataset between disk
and compute - happens once instead of once per iteration. This is precisely why Spark,
not Hadoop MapReduce, is the right engine for the iterative ML workloads this platform
will eventually run on top of the batch-processed telemetry data.
