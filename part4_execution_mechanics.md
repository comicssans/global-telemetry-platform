# Part 4 - Advanced Execution Mechanics & Resilience Strategies

## 4.1 The Execution Model & DAGs

### Lazy Evaluation

When code calls `spark.read.csv(...)`, then chains `.select(...)`,
`.filter(...)`, `.withColumn(...)`, and `.groupBy(...).agg(...)` on the
result, none of that telemetry data is actually read from disk or
transformed yet. Every one of those calls just adds a node to a **logical
plan** - a description of the work that would need to happen, not the work
itself. Spark only starts executing anything the moment an **action** is
called: `.show()`, `.count()`, `.collect()`, `.write(...)`, and so on.

This matters for performance in two concrete ways. First, Spark's Catalyst
optimizer gets to see the *entire* chain of transformations before deciding
how to run any of it, so it can reorder, combine, or eliminate steps (e.g.
pushing a `filter` down before a `select` that would otherwise process
columns that get filtered out anyway) in a way that would be impossible if
each transformation ran eagerly, one at a time. Second, no engine work is
wasted on intermediate results the program never actually asks for - if a
DataFrame is built up but never has an action called on it, Spark never
touches disk or the network for it at all.

### DAG Construction

Once an action is called, Spark's DAGScheduler takes the accumulated logical
plan for the telemetry pipeline and converts it into a **Directed Acyclic
Graph (DAG)** of RDD operations - a graph because one transformation's output
feeds into the next one's input, directed because data flows one way through
that chain, and acyclic because there are no loops: each RDD is derived from
earlier RDDs, never from itself. For the pipeline in Part 3.1
(`read → select → filter → withColumn → groupBy/agg → orderBy`), the DAG is a
straight chain of nodes representing each of those operations, feeding into
one another in order.

### Wide Dependencies as Stage Boundaries

The DAGScheduler does not execute the whole DAG as one monolithic block. It
walks the graph backward from the final action and cuts it into **Stages**
at every point where a **wide dependency** occurs. A narrow dependency
(`select`, `filter`, `withColumn`) can be pipelined directly into the next
operation within the same stage, because a task processing one partition
never needs to wait on, or exchange data with, tasks processing other
partitions. A wide dependency (`groupBy`, `join`, `orderBy` - anything that
needs a shuffle) cannot be pipelined that way: every task producing output
for the shuffle must finish before any task in the next stage can safely
start consuming that shuffled data, because a downstream partition may need
input scattered across every upstream task.

For the Part 3.1 pipeline, that means: `read → select → filter → withColumn`
all fall into **Stage 1** (pipelined, no shuffle needed between them), the
`groupBy/agg` marks the shuffle boundary into **Stage 2**, and the subsequent
`orderBy` marks another shuffle boundary into **Stage 3**. Each stage is only
submitted for execution once all of the stages it depends on have completed,
which is exactly why a data-skew straggler in one wide-dependency stage
(Part 3.2) can stall the entire job - the next stage simply cannot begin
until every task in the previous one, including the slow one, finishes.

---

## 4.2 Data Locality & Fault Tolerance

### "Don't Move Data, Move Code"

Telemetry data from 500,000 vehicles is far too large to shuttle across the
network to wherever compute happens to be free - moving multi-terabyte
datasets between nodes for every job would saturate network bandwidth long
before it saturated CPU. Spark instead follows the opposite principle:
schedule each task to run as close as possible to the data it needs,
shipping the (comparatively tiny) compiled task code to the node holding the
data, rather than shipping the data to the code.

Spark expresses "how close" as a locality level, checked in this order of
preference when the scheduler places a task:

- **PROCESS_LOCAL** - the data is already in the same executor JVM's memory
  (e.g. a cached DataFrame partition). No I/O at all is needed.
- **NODE_LOCAL** - the data is on the same physical machine (e.g. on local
  disk via HDFS), just not already loaded into this executor's memory. Fast
  local disk read, no network hop.
- **RACK_LOCAL** - the data is on a different machine but within the same
  rack, so it can be fetched over a fast top-of-rack network link rather
  than a slower cross-rack or cross-datacenter path.
- **ANY** - the data has to be fetched from somewhere else entirely, over
  whatever network path is available. This is the fallback Spark accepts
  only when nothing better is available, since it's the most expensive
  option.

For the telemetry pipeline, this means a task filtering and aggregating one
HDFS block of engine-temperature readings is scheduled, whenever possible, on
one of the specific nodes that actually stores that block. Multiply this
across the thousands of tasks needed to process a full day of fleet-wide
readings, and the aggregate effect of consistently preferring
PROCESS_LOCAL/NODE_LOCAL placement over ANY is a dramatic reduction in
cross-node network traffic - which is precisely the resource most likely to
become the bottleneck at 500,000-vehicle scale.

### Lineage-Based Recovery vs. Replication-Based Recovery

Hadoop's classic approach to fault tolerance is **replication**: HDFS writes
every block to (by default) three separate DataNodes up front, so that if
one node fails, the data is still available from another copy. This buys
resilience at a real, ongoing cost - every byte written is written three
times, permanently, whether or not a failure ever actually happens.

Spark's approach, described in Part 3.3, is **lineage-based recovery**: each
RDD/DataFrame partition just remembers the sequence of transformations that
produced it from source data, and if a partition is lost, Spark recomputes
it from that recorded lineage instead of reading a pre-made replica. This
means Spark does not need to pay the 3x storage and 3x initial-write network
cost that replication requires for every dataset it touches. The trade-off
is that recovery after an actual failure costs some recomputation time
instead of being an instant fetch from a spare copy - but as covered in Part
3.4, that recomputation cost can itself be bounded with periodic
checkpointing, so Spark gets most of replication's resilience without
paying its steady-state I/O bandwidth tax on every write.

---

## 4.3 Mitigating Lineage Liability

### The "Liability of Lineage"

Lineage-based recovery is cheap precisely because it defers cost: instead of
paying for extra storage and network bandwidth up front (replication), Spark
defers that cost to the moment a failure actually happens, and pays it in
recomputation time instead. For a short pipeline, that deferred cost is
small and the trade is clearly worth it. But for a highly iterative
calculation on telemetry data - an algorithm that updates its state hundreds
of times, each update depending on the previous one - that deferred cost
compounds with every iteration, and the "liability" comes due in two
specific ways:

- **StackOverflowError risk.** As covered in Part 3.4, Spark's plan
  analyzer and DAG scheduler process the logical plan recursively. A lineage
  graph hundreds of levels deep can exceed the JVM's call-stack depth during
  that recursive walk, causing the job to fail outright before it even
  starts executing meaningfully - a failure mode that has nothing to do with
  the cluster's actual compute capacity.
- **Degraded recovery time.** If a partition is lost at iteration 300 of a
  400-iteration calculation, lineage-based recovery means replaying all 300
  preceding transformations to reconstruct that partition. What was meant to
  be a cheap, deferred cost becomes a very real, very large one exactly when
  the system is least able to absorb it (mid-failure, under time pressure).

### How Checkpointing Breaks the Lineage

**Checkpointing** addresses this directly by periodically writing the
current, fully-materialized state of an RDD/DataFrame to reliable storage
(HDFS, S3, or equivalent) and then discarding the recorded lineage that
produced it. The next transformation in the chain now has, as its
"ancestor," the checkpointed data itself - not the 300-step chain that
originally produced it. This literally truncates the DAG, cutting off the
"family tree" the way a family record might start fresh from a grandparent
rather than tracing every ancestor back for generations.

It costs an extra write to reliable storage each time it happens, and
(without an accompanying `.cache()` first) Spark will typically compute the
checkpointed RDD twice - once for whatever action triggered it, and once
more specifically to perform the checkpoint write - which is why the code
in Part 3.4 checkpoints periodically (every 10 iterations) rather than on
every single step: it trades a small, regular, bounded cost for eliminating
an unbounded one.

### Checkpointing vs. Caching - Not the Same Thing

It's tempting to think `.cache()`/`.persist()` already solves this problem,
since both keep data around instead of recomputing it. They do not solve the
same problem, and the assignment's grading rubric specifically calls out the
distinction:

| | `.cache()` / `.persist()` | `.checkpoint()` |
|---|---|---|
| **Where data lives** | In-memory (and/or local disk, depending on storage level) on the executors | Reliable external storage (HDFS/S3) |
| **Lineage** | **Preserved.** The RDD still remembers how it was derived. | **Removed.** The RDD's lineage is truncated; downstream RDDs treat the checkpoint as a fresh source. |
| **What happens if the cached/checkpointed data is lost** | Cache eviction (e.g. memory pressure) → Spark falls back to lineage and **recomputes** from scratch. Caching is purely a performance optimization for reuse, not a fault-tolerance mechanism on its own. | Checkpointed data is durable on reliable storage, so it does **not** need lineage as a fallback - there is nothing to fall back to recompute, because the lineage was discarded on purpose. |
| **Primary purpose** | Speed up **repeated reuse** of the same RDD/DataFrame within a job (e.g. reusing it across multiple iterations or multiple actions) | Bound the **depth of the DAG** and the **cost of recovery** in long, iterative pipelines |

The short version: caching is a performance optimization that still leans on
lineage as its safety net; checkpointing removes the need for that safety
net for the checkpointed data by making the data itself durable, at the cost
of an extra write (and, without pre-caching, a redundant computation) to get
there. In a long iterative telemetry job, the two are often used together -
cache an RDD to avoid recomputing it repeatedly within a loop, and
checkpoint it periodically to keep the lineage graph itself from growing
without bound.
