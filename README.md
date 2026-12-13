# Data Spill in Apache Spark — Shuffle Partition Tuning

Hands-on Apache Spark performance tuning lab demonstrating how `spark.sql.shuffle.partitions` affects memory spill, disk spill, and task duration on a scaled ride-hailing dataset in Azure Databricks.

## Files Included
* `Data_Spill_Experiment.ipynb` — Jupyter/IPython notebook export with code and execution outputs.
* `Data_Spill_Experiment.dbc` — Databricks Archive export for direct import into a Databricks workspace.
* `Data_Spill_Experiment.html` — Static HTML export of the notebook for quick browser viewing without running code.
* `assets/spill-vs-no-spill.png` — Spark UI comparison screenshot contrasting `shuffle.partitions = 8` vs. `16`.

## Workload Overview
* **Dataset Scale:** Base ride-hailing trips scaled by `1024` to **256,000,000 rows** across **64 partitions** (~4,000,000 rows per partition), with shifted timestamps and padded `payload` strings to create realistic memory pressure.
* **Query:** `groupBy("trip_ts")` computing `count`, `round(sum("base_fare"), 2)`, and `round(avg("base_fare"), 2)`, followed by `.orderBy(F.col("Count").desc())`.
* **Cluster Context:** Azure Databricks single-node cluster (`Standard_D4ds_v4`, 16 GB memory, 4 cores) with AQE enabled.

## Spark UI Findings

| Shuffle Partitions | Completed Tasks | Shuffle Read / Task | Spill (Memory) | Spill (Disk) | Task Duration |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `8` | `8` | ~638 MiB (5.0 GiB total) | `14.8 GiB` total (`1.8 GiB` median/task) | `3.5 GiB` total (`~442 MiB` median/task) | ~1.1 min |
| `16` | `16` | ~319 MiB (5.0 GiB total) | `0 B` | `0 B` | ~19–25 s |

![Spark UI Spill vs No Spill Comparison]
<img width="6144" height="3456" alt="1000364474" src="https://github.com/user-attachments/assets/8f3cec6c-4c6b-452e-8ab2-a3999f71267c" />


## Key Takeaway
Adaptive Query Execution (AQE) can coalesce small post-shuffle partitions, but it does not prevent an oversized partition from spilling when a task's sort or aggregation buffer exceeds execution memory. Sizing `spark.sql.shuffle.partitions` to match data volume and available memory per task keeps tasks from spilling and speeds up execution—and in production workloads, tuning may require fewer or more than the default `200` partitions depending on the workload.

## Walkthrough Video
* YouTube: [Spark Performance Tuning: How Shuffle Partitions Eliminate Memory & Disk Spill](https://youtu.be/5uynhIZ03WI)
