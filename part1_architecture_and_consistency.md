# Part 1 - System Architecture & Data Paradigms

## 1.1 Scaling Strategy

### The "Wall" in Hardware

A single powerful server looks appealing at first: one machine, one operating system,
no network chatter between nodes. But every physical component in that machine runs
into a ceiling long before a fleet of 500,000 vehicles would need it to.

- **CPU clock-speed limits.** Chipmakers stopped pushing clock speeds much past the
  3-4 GHz range years ago because higher frequencies generate heat faster than it can
  be dissipated, and power draw rises roughly with the square of the voltage needed to
  sustain the clock. Adding more cores helps to a point, but a single chassis can only
  hold so many sockets before the board, power supply, and cooling system become the
  limiting factor.
- **Memory bandwidth ceilings.** RAM channels can only move so many gigabytes per
  second between memory and the CPU. Once telemetry ingestion, in-memory aggregation,
  and any concurrent model training are all competing for the same memory bus, the
  machine starts stalling on memory fetches no matter how many CPU cores are idle.
- **Disk I/O throughput limits.** Even fast NVMe drives cap out at a few gigabytes per
  second of sequential throughput, and far less for the random reads/writes typical of
  telemetry logs. Five hundred thousand vehicles reporting every few seconds produces a
  sustained write load that a handful of local disks cannot absorb, and RAID arrays
  only buy a modest multiple before hitting a controller bottleneck.
- **Cost of vertical scaling.** Scale-Up means buying a bigger box: more cores, more
  RAM, faster disks, a beefier motherboard. The price of hardware does not increase
  linearly with capacity, it increases super-linearly, because top-of-the-line servers
  are a small, low-volume market. Doubling a machine's RAM from 512 GB to 1 TB rarely
  doubles the price; it is usually a much larger jump, and eventually you hit a model
  that simply is not sold at any price because the physical wall (bus width, socket
  count, chassis size) has been reached.

Put together, a single node has a hard physical ceiling, and the price curve for
approaching that ceiling gets steep well before you reach it.

### Why Scale-Out Is Required for This Platform

The telemetry platform needs to keep ingesting, storing, and analyzing data from
500,000 vehicles indefinitely, with the fleet size only growing over time. That rules
out Scale-Up as a long-term strategy: there is no single machine on the market whose
CPU, memory, and disk I/O could sustain that workload indefinitely, and even if there
were, it would be a single point of failure - if that one box goes down, the entire
fleet stops being monitored.

Horizontal scaling (Scale-Out) solves both problems. Instead of one machine getting
bigger, many commodity machines work in parallel, and capacity grows by adding more
of them. The cluster's total CPU, memory, and disk throughput increase roughly linearly
with the number of nodes, using cheap, off-the-shelf hardware, and losing any single
node does not take the whole system down.

The case for Scale-Out becomes concrete once it is measured against the Three Vs of
Big Data, each of which maps directly onto this telemetry use case:

- **Volume.** 500,000 vehicles each streaming readings for engine heat, speed,
  location, and battery efficiency around the clock generates an enormous, constantly
  growing body of data - easily billions of readings per day. No single node has the
  disk capacity or memory to hold, let alone process, that volume. A distributed file
  system (e.g. HDFS or S3) spread across many nodes is the only realistic place to
  store it, and a distributed compute engine (e.g. Spark) is the only realistic way to
  process it.
- **Velocity.** The data does not arrive in a daily batch, it arrives continuously,
  24/7, from every vehicle at once. Sustaining that ingestion rate requires many
  parallel ingestion pipelines and many parallel writers, which is exactly what a
  Scale-Out cluster provides and a single node cannot.
- **Variety.** Engine temperature and battery efficiency are numeric time-series
  readings, GPS coordinates are geospatial data, and there may also be event logs,
  fault codes, or maintenance records mixed in. This variety of structured and
  semi-structured formats is normally handled by different specialized processing
  paths (streaming ingestion, geospatial indexing, batch analytics), and a distributed
  cluster lets those paths run on separate sets of nodes in parallel rather than
  competing for the resources of one machine.

Because Volume, Velocity, and Variety all independently exceed what a single machine
can absorb, and because the fleet cannot tolerate a single point of failure,
horizontal scaling is not just the more convenient option here, it is the only
strategy that actually works at this scale.

---

## 1.2 Consistency Models

### ACID vs. BASE for High-Velocity Coordinate Ingestion

**ACID** (Atomicity, Consistency, Isolation, Durability) is the consistency model
behind traditional relational databases. Every transaction either fully commits or
fully rolls back, all readers see the same up-to-date value at all times, and
concurrent transactions are isolated from each other as if they ran one at a time.
That level of rigor is valuable for something like a billing ledger, where an
inconsistent read is unacceptable. But it comes at a cost: locks, coordination between
replicas, and write latency, none of which scale gracefully when hundreds of thousands
of writers are hammering the system simultaneously.

**BASE** (Basically Available, Soft state, Eventually consistent) trades that
strictness for scale. Writes are accepted quickly and optimistically, the system
stays available even if some replicas are temporarily out of sync, and any given
node's state is allowed to be "soft" - it may not reflect the very latest write yet,
but it will converge to the correct value eventually.

For vehicle-coordinate ingestion specifically, BASE is the better fit. A GPS ping from
a truck ten seconds ago being visible instantly on every single downstream
dashboard is not actually a requirement - what matters is that the ingestion pipeline
never blocks or drops data because it is busy negotiating a strict transaction across
replicas. A vehicle's position updates constantly anyway, so a coordinate reading that
is a few seconds "stale" in one particular replica is functionally harmless: it will
be superseded by the next reading within moments. Enforcing ACID-level isolation and
immediate global consistency across every ingestion node for this stream would add
locking overhead that the system cannot afford at 500,000-vehicle write volume, for a
guarantee the use case does not actually need.

### Applying the CAP Theorem

The CAP theorem states that under a network partition (which is a "when," not an
"if," at this scale - nodes and links will fail), a distributed system can only
guarantee two of the following three: Consistency (every node sees the same data at
the same time), Availability (every request gets a response), and Partition
Tolerance (the system keeps working despite dropped or delayed messages between
nodes).

Partition Tolerance is not optional for a system spread across many nodes and data
centers - partitions will happen, so the real choice is between **CP** (Consistency
+ Partition Tolerance, sacrificing Availability) and **AP** (Availability +
Partition Tolerance, sacrificing strict Consistency).

For this telemetry platform, **AP** is the right choice, and by extension **BASE**
is the right consistency model:

- If a data-center link partitions the cluster for a few seconds, the ingestion
  pipeline must keep accepting incoming coordinate and sensor readings from every
  vehicle that can reach it. Refusing writes to preserve strict consistency (the CP
  choice) would mean losing telemetry data outright, or backing up hundreds of
  thousands of vehicles' worth of readings until the partition heals - neither is
  acceptable for a live monitoring system.
- A brief, eventually-resolved inconsistency between replicas (one replica showing a
  vehicle's last-known position as 3 seconds older than another) is a tolerable,
  low-cost side effect. A dropped or rejected sensor reading is not - historical
  predictive-maintenance models need as complete a record as possible, and real-time
  monitoring needs to keep functioning even in degraded network conditions.

So: **AP over CP, BASE over ACID**, for the high-velocity ingestion path. (Note that
downstream systems that require strict correctness, such as a billing or contract
system tied to fleet usage, could still use a CP/ACID store; the two models are not
mutually exclusive across the whole platform, but for the streaming telemetry
ingestion path specifically, AP/BASE is the correct trade-off.)
