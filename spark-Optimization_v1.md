Complete Optimization Summary for Our Query (Corrected)
text

OPTIMIZATION                  WHAT IT DID                        WHAT IT SAVED
──────────────────────────────────────────────────────────────────────────────────────────

1. PREDICATE PUSHDOWN
   ─────────────────────────────────────────────────────────────────────────────────────
   What it is:
     Moving filter conditions as close to the data source as possible
     Instead of loading ALL data then filtering,
     filter BEFORE or DURING data loading

   Our Query filters:
     .filter(col("year") == 2023)   → Pushed down
     .filter(col("age") > 25)       → Pushed down

   How it manifests in THREE different levels:

   LEVEL 1 → PartitionFilters (Directory Level)
   ┌─────────────────────────────────────────────────────────┐
   │ filter: year = 2023                                     │
   │                                                         │
   │ /data/employees/                                        │
   │   year=2021/ → ENTIRE FOLDER SKIPPED (no files opened) │
   │   year=2022/ → ENTIRE FOLDER SKIPPED (no files opened) │
   │   year=2023/ → READ (matches filter)                   │
   │                                                         │
   │ Saved: Opening and reading 2 years worth of data        │
   │        ~66% of total data skipped at filesystem level   │
   └─────────────────────────────────────────────────────────┘

   LEVEL 2 → PushedFilters (Row Group Level inside Parquet)
   ┌─────────────────────────────────────────────────────────┐
   │ filter: age > 25                                        │
   │                                                         │
   │ part-0001.parquet                                       │
   │   Row Group 1: min_age=15, max_age=22 → SKIPPED        │
   │                (max_age=22 is NOT > 25, skip whole RG!) │
   │   Row Group 2: min_age=26, max_age=55 → READ           │
   │                (could have rows where age > 25)         │
   │   Row Group 3: min_age=18, max_age=24 → SKIPPED        │
   │                (max_age=24 is NOT > 25, skip whole RG!) │
   │                                                         │
   │ Saved: Reading ~30-40% of row groups skipped            │
   │        These bytes never loaded into memory             │
   └─────────────────────────────────────────────────────────┘

   LEVEL 3 → Filter Node (In-Memory Level - Double Filtering)
   ┌─────────────────────────────────────────────────────────┐
   │ filter: age > 25 (applied AGAIN in memory)              │
   │                                                         │
   │ WHY AGAIN?                                              │
   │   Row Group 2 was READ (min=26, max=55)                 │
   │   But Row Group 2 might still contain:                  │
   │   age=26 → PASS (26 > 25 ✓)                            │
   │   age=30 → PASS (30 > 25 ✓)                            │
   │   age=20 → FAIL (20 > 25 ✗) ← This row exists!        │
   │                                                         │
   │   PushedFilters = Best effort (reduces I/O)             │
   │   Filter Node   = Guarantee correctness                 │
   │                                                         │
   │ Saved: Correctness guarantee without extra I/O          │
   └─────────────────────────────────────────────────────────┘

   In Physical Plan you see:
   ┌─────────────────────────────────────────────────────────┐
   │ *(2) Filter (isnotnull(dept_id) AND age > 25)           │← Level 3
   │ +- *(2) FileScan parquet employees                      │
   │         PartitionFilters: [year = 2023]                 │← Level 1
   │         PushedFilters: [GreaterThan(age, 25)]           │← Level 2
   │         ReadSchema: struct<emp_id, age, salary, dept_id>│
   └─────────────────────────────────────────────────────────┘

   Total Saved by Predicate Pushdown:
     Level 1 (Partition) → ~66% of files never opened
     Level 2 (PushedFilter) → ~30-40% of row groups skipped
     Level 3 (Filter) → Correctness (no extra cost)
     Combined → Reading maybe 20% of what a naive scan would read!

──────────────────────────────────────────────────────────────────────────────────────────

2. COLUMN PRUNING (Projection Pushdown)
   ─────────────────────────────────────────────────────────────────────────────────────
   Original Schema:  [emp_id, name, age, salary, dept_id, year, month]
   ReadSchema:       [emp_id,      age, salary, dept_id            ]

   Columns Dropped:
     name  → Not used in query
     year  → Only used for partition filter (not needed in data)
     month → Not used in query

   Saved: 3 columns × 100M rows worth of disk I/O
          In Parquet (columnar), unused columns
          are NEVER read from disk at all!

──────────────────────────────────────────────────────────────────────────────────────────

3. BROADCAST HASH JOIN
   ─────────────────────────────────────────────────────────────────────────────────────
   departments = 3KB  → Broadcast to all executors
   employees   = 5GB  → Stays in place, no shuffle!

   Saved: 5GB of network shuffle traffic avoided

──────────────────────────────────────────────────────────────────────────────────────────

4. TWO-PHASE AGGREGATION
   ─────────────────────────────────────────────────────────────────────────────────────
   Phase 1 (partial): Each executor aggregates locally
                      500 tasks × 20 depts = 10,000 rows shuffled

   Without this:      100M rows would be shuffled!

   Saved: Shuffle reduced from 100M rows to ~10,000 rows

──────────────────────────────────────────────────────────────────────────────────────────

5. TAKE ORDERED AND PROJECT
   ─────────────────────────────────────────────────────────────────────────────────────
   Instead of Sort all 20 results then Limit 10
   Uses a min-heap of size 10

   Saved: Full sort of 20 rows avoided
          (minor here but huge with millions of rows)

──────────────────────────────────────────────────────────────────────────────────────────

6. VECTORIZED READING (Batched: true)
   ─────────────────────────────────────────────────────────────────────────────────────
   Reads 4096 rows at a time in columnar format
   Better CPU cache utilization

   Saved: Significant CPU overhead vs row-by-row reading

──────────────────────────────────────────────────────────────────────────────────────────

7. WHOLE-STAGE CODE GENERATION (WSCG)
   ─────────────────────────────────────────────────────────────────────────────────────
   Fused into ONE compiled Java function:
   Scan → Filter → BroadcastHashJoin → partial HashAggregate

   Saved: Virtual function call overhead eliminated
          Better CPU register usage
          No per-row object creation

──────────────────────────────────────────────────────────────────────────────────────────

8. AQE PARTITION COALESCING
   ─────────────────────────────────────────────────────────────────────────────────────
   After Stage 1 shuffle:
   200 shuffle partitions → only 20 had data
   AQE merged empty/tiny partitions

   Saved: 180 empty tasks never scheduled
          Task scheduling overhead reduced

──────────────────────────────────────────────────────────────────────────────────────────

FINAL COMBINED IMPACT SUMMARY
──────────────────────────────────────────────────────────────────────────────────────────

  Optimization             Layer            Impact
  ─────────────────────────────────────────────────────────────
  Predicate Pushdown
    PartitionFilters      Filesystem        66% files skipped
    PushedFilters         Parquet RG Level  30-40% RGs skipped
    Filter Node           In-Memory         Correctness guarantee
  Column Pruning          Parquet Column    3 columns never read
  BroadcastHashJoin       Network           5GB shuffle avoided
  Two-Phase Aggregation   Network           100M→10K rows shuffled
  TakeOrderedAndProject   CPU               Full sort avoided
  Vectorized Reading      CPU               Batch columnar reads
  WSCG                    CPU               Compiled tight loop
  AQE Coalescing          Scheduling        180 empty tasks avoided
  ─────────────────────────────────────────────────────────────

  WITHOUT all optimizations:
    Read:    15GB  (3 years of data, all 7 columns)
    Shuffle: 5GB   (all employee rows for join)
    Tasks:   200+  (many empty)

  WITH all optimizations:
    Read:    ~1GB  (1 year, 4 columns, skipped row groups)
    Shuffle: ~1MB  (only partial aggregates)
    Tasks:   ~20   (only non-empty partitions)
──────────────────────────────────────────────────────────────────────────────────────────
