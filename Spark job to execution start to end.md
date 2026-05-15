Our Sample Dataset and Query
Python

# Dataset: E-commerce Orders
# employees.parquet  (Large table - 100M rows, partitioned by year)
# departments.parquet (Small table - 100 rows)

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, avg, count, col

spark = SparkSession.builder \
    .appName("FullOptimizationDemo") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.cbo.enabled", "true") \
    .config("spark.sql.autoBroadcastJoinThreshold", "10mb") \
    .getOrCreate()

# Load tables
employees = spark.read.parquet("/data/employees/")
# Partitioned as /data/employees/year=2023/month=01/part-00001.parquet
#
# Schema:
# emp_id    INT
# name      STRING
# age       INT
# salary    DOUBLE
# dept_id   INT
# year      INT   (partition column)
# month     INT   (partition column)

departments = spark.read.parquet("/data/departments/")
# Schema:
# dept_id   INT
# dept_name STRING
# location  STRING

# -----------------------------------------------
# THE QUERY
# -----------------------------------------------
result = employees \
    .filter(col("year") == 2023) \
    .filter(col("age") > 25) \
    .join(departments, "dept_id", "inner") \
    .groupBy("dept_name") \
    .agg(
        sum("salary").alias("total_salary"),
        avg("salary").alias("avg_salary"),
        count("emp_id").alias("emp_count")
    ) \
    .orderBy(col("total_salary").desc()) \
    .limit(10)

result.show()

# See the full physical plan
result.explain(mode="formatted")
Step 1: Unresolved Logical Plan
When you write the above code, Spark first creates an Unresolved Logical Plan. Column names and table references are NOT yet validated.

text

== Unresolved Logical Plan ==

GlobalLimit 10
+- LocalLimit 10
   +- Sort [total_salary DESC]
      +- Aggregate [dept_name], [dept_name, sum(salary), avg(salary), count(emp_id)]
         +- Join Inner, (dept_id = dept_id)
            :- Filter (year = 2023 AND age > 25)
            :  +- UnresolvedRelation employees   ← Not yet validated
            +- UnresolvedRelation departments     ← Not yet validated
What happens here:

Spark just builds a tree of operations from your code
Column names like salary, dept_id are unresolved (just strings)
No validation has happened yet
No optimization has happened yet
Step 2: Analysis Phase (Resolved Logical Plan)
Spark's Analyzer looks up the Catalog to validate tables and columns.

text

== Resolved Logical Plan ==

GlobalLimit 10
+- LocalLimit 10
   +- Sort [total_salary#10 DESC NULLS LAST]
      +- Aggregate [dept_name#5], [
             dept_name#5,
             sum(salary#3) AS total_salary#10,
             avg(salary#3) AS avg_salary#11,
             count(emp_id#0) AS emp_count#12
         ]
         +- Join Inner, (dept_id#4 = dept_id#6)
            :- Filter ((year#7 = 2023) AND (age#2 > 25))
            :  +- Relation employees [
            :       emp_id#0, name#1, age#2,
            :       salary#3, dept_id#4, year#7, month#8
            :     ] parquet
            +- Relation departments [
                  dept_id#6, dept_name#5, location#9
               ] parquet
What the Analyzer does:

Resolves employees → actual parquet file paths and schema
Assigns unique IDs to columns (salary → salary#3)
Validates column names exist in the schema
Resolves functions (sum, avg) to actual implementations
Checks data types are compatible for operations
Step 3: Logical Optimization (Catalyst Rules)
Now Catalyst applies rule-based optimizations one by one. Let me show each rule:

Rule 1: Predicate Pushdown
text

BEFORE:
Filter ((year = 2023) AND (age > 25))
+- Relation employees

AFTER:
Filter (age > 25)                    ← Non-partition filter stays (pushed to file)
+- Relation employees
   [PartitionFilter: year = 2023]    ← Partition filter pushed to file system level
year = 2023 → Pushed to partition level (skips entire directories)
age > 25 → Pushed to file level (skips row groups inside Parquet)
Rule 2: Column Pruning
text

BEFORE:
Relation employees [emp_id, name, age, salary, dept_id, year, month]

AFTER:
Relation employees [emp_id, age, salary, dept_id]
← name, year, month are NOT needed → pruned!
name is not used in query → dropped
year is only used for partition filtering → not read from file
month is not used → dropped
Rule 3: Constant Folding
text

BEFORE:
Filter (year = 2022 + 1)   ← If someone wrote it this way

AFTER:
Filter (year = 2023)        ← Computed at plan time, not per row
Rule 4: Boolean Simplification
text

BEFORE:
Filter ((age > 25) AND (age IS NOT NULL) AND true)

AFTER:
Filter (age > 25)    ← 'AND true' removed, isNotNull inferred from > operator
Rule 5: Combine Filters
text

BEFORE:
Filter (age > 25)
+- Filter (year = 2023)
   +- Relation employees

AFTER:
Filter (age > 25 AND year = 2023)   ← Combined into single filter node
+- Relation employees
Rule 6: Limit Pushdown
text

BEFORE:
GlobalLimit 10
+- LocalLimit 10
   +- Sort [total_salary DESC]
      +- Aggregate ...

AFTER:
GlobalLimit 10
+- LocalLimit 10
   +- Sort [total_salary DESC]
      +- Aggregate ...
         (Limit is noted but can't be pushed past Aggregate — stops here)
Rule 7: CBO — Join Strategy Selection
text

employees  → 100M rows × ~50 bytes = ~5GB   (too large to broadcast)
departments → 100 rows  × ~30 bytes = ~3KB  (VERY small → broadcast!)

Decision: Use BroadcastHashJoin
          Broadcast 'departments' to all executors
          No shuffle needed for employees!
Optimized Logical Plan (After All Rules)
text

== Optimized Logical Plan ==

GlobalLimit 10
+- LocalLimit 10
   +- Sort [total_salary#10 DESC]
      +- Aggregate [dept_name#5], [
             dept_name#5,
             sum(salary#3) AS total_salary#10,
             avg(salary#3) AS avg_salary#11,
             count(emp_id#0) AS emp_count#12
         ]
         +- Join Inner, (dept_id#4 = dept_id#6)   ← Will become BroadcastHashJoin
            :- Filter (age#2 > 25)
            :  +- Relation employees [emp_id#0, age#2, salary#3, dept_id#4] parquet
            :     [PartitionFilter: year = 2023]
            +- Relation departments [dept_id#6, dept_name#5] parquet
Step 4: Physical Planning
Catalyst converts the Optimized Logical Plan into a Physical Plan by selecting specific algorithms.

text

== Physical Plan (Before Code Gen) ==

GlobalLimit 10
+- LocalLimit 10
   +- Sort [total_salary DESC]
      +- Exchange rangepartitioning(total_salary DESC, 200)
         +- HashAggregate(keys=[dept_name], functions=[sum(salary), avg(salary), count(emp_id)])
            +- Exchange hashpartitioning(dept_name, 200)
               +- HashAggregate(keys=[dept_name], functions=[partial_sum, partial_avg, partial_count])
                  +- BroadcastHashJoin [dept_id], [dept_id], Inner
                     :- Filter (age > 25)
                     :  +- FileScan parquet employees
                     :        PartitionFilters: [year = 2023]
                     :        PushedFilters: [GreaterThan(age, 25)]
                     :        ReadSchema: struct<emp_id, age, salary, dept_id>
                     :        Batched: true
                     +- BroadcastExchange HashedRelationBroadcastMode
                        +- FileScan parquet departments
                              ReadSchema: struct<dept_id, dept_name>
                              Batched: true
Step 5: Full Physical Plan with All Optimizations Visible
Let me show the actual output you would see from result.explain(mode="formatted"):

text

== Physical Plan ==

TakeOrderedAndProject(limit=10, orderBy=[total_salary DESC], output=[dept_name, total_salary, avg_salary, emp_count])
+- *(3) HashAggregate(
       keys=[dept_name#5],
       functions=[
           sum(salary#3),
           avg(salary#3),
           count(emp_id#0)
       ],
       output=[dept_name#5, total_salary#10, avg_salary#11, emp_count#12]
   )
   +- Exchange hashpartitioning(dept_name#5, 200), ENSURE_REQUIREMENTS, [id=#45]
      +- *(2) HashAggregate(
             keys=[dept_name#5],
             functions=[
                 partial_sum(salary#3),
                 partial_avg(salary#3),
                 partial_count(emp_id#0)
             ],
             output=[dept_name#5, sum#20, sum#21, count#22, count#23]
         )
         +- *(2) BroadcastHashJoin [dept_id#4], [dept_id#6], Inner, BuildRight
            :- *(2) Filter (isnotnull(dept_id#4) AND (age#2 > 25))
            :  +- *(2) FileScan parquet employees [emp_id#0, age#2, salary#3, dept_id#4]
            :         Location: /data/employees/year=2023/
            :         PartitionFilters: [isnotnull(year#7), (year#7 = 2023)]
            :         PushedFilters: [IsNotNull(dept_id), GreaterThan(age, 25)]
            :         ReadSchema: struct<emp_id:int, age:int, salary:double, dept_id:int>
            :         Batched: true
            :         Format: Parquet
            +- BroadcastExchange HashedRelationBroadcastMode(List(cast(dept_id#6 as bigint))), [id=#38]
               +- *(1) FileScan parquet departments [dept_id#6, dept_name#5]
                       Location: /data/departments/
                       PartitionFilters: []
                       PushedFilters: [IsNotNull(dept_id)]
                       ReadSchema: struct<dept_id:int, dept_name:string>
                       Batched: true
                       Format: Parquet
Step 6: Decoding Every Single Part of the Physical Plan
Part A: TakeOrderedAndProject
text

TakeOrderedAndProject(limit=10, orderBy=[total_salary DESC])
Why this instead of Sort + Limit?

text

Normal approach (INEFFICIENT):
Sort all 1000 dept results → Take top 10

TakeOrderedAndProject (EFFICIENT):
Use a heap/priority queue of size 10
Process rows one by one → keep only top 10
Never sorts the full dataset!

Saves: Sorting 990 unnecessary rows
Part B: *(3) HashAggregate — Final Aggregation
text

*(3) HashAggregate(
    keys=[dept_name],
    functions=[sum(salary), avg(salary), count(emp_id)]
)
Breaking this down:

text

*    → Whole-Stage Code Generation is ACTIVE
(3)  → This is WSCG Stage 3 (compiled together as one function)

HashAggregate uses an in-memory HashMap:
{
  "Engineering" → [sum=5000000, count=150, sumForAvg=5000000],
  "Marketing"   → [sum=2000000, count=80,  sumForAvg=2000000],
  ...
}

This is the FINAL aggregation — merges partial results
received from shuffle
Part C: Exchange hashpartitioning
text

Exchange hashpartitioning(dept_name#5, 200), ENSURE_REQUIREMENTS
What happens here:

text

SHUFFLE PROCESS:

Before Shuffle (each executor has partial results):
  Executor 1: {Engineering: sum=1M}, {Marketing: sum=500K}
  Executor 2: {Engineering: sum=4M}, {Marketing: sum=1.5M}
  Executor 3: {Engineering: sum=2M}, {HR: sum=300K}

hashpartitioning(dept_name, 200):
  hash("Engineering") % 200 = 45  → All go to partition 45
  hash("Marketing")   % 200 = 123 → All go to partition 123
  hash("HR")          % 200 = 67  → All go to partition 67

After Shuffle:
  Partition 45  → All Engineering rows (executor receiving these adds them up)
  Partition 123 → All Marketing rows
  Partition 67  → All HR rows

200 → default number of shuffle partitions
      (spark.sql.shuffle.partitions = 200)

ENSURE_REQUIREMENTS → Spark verifies data distribution
                      matches what next operator needs
Part D: *(2) HashAggregate — Partial Aggregation
text

*(2) HashAggregate(
    keys=[dept_name],
    functions=[
        partial_sum(salary),
        partial_avg(salary),
        partial_count(emp_id)
    ]
)
Two-Phase Aggregation explained:

text

WHY TWO PHASES?

Phase 1 (Map Side - Before Shuffle):
  Each executor aggregates its OWN data first
  
  Executor 1 has 10M employee rows
  Instead of shuffling 10M rows...
  It first groups locally:
  {Engineering: partial_sum=1M, partial_count=50}
  {Marketing:   partial_sum=500K, partial_count=30}
  
  Now only ~100 rows need to be shuffled (one per dept per executor)
  HUGE reduction in shuffle data!

Phase 2 (Reduce Side - After Shuffle):
  Final HashAggregate merges the partial results:
  Engineering: 1M + 4M + 2M = 7M total

partial_avg is special:
  Can't average averages directly!
  So Spark keeps partial_sum AND partial_count
  Final avg = total_sum / total_count
Part E: *(2) BroadcastHashJoin
text

*(2) BroadcastHashJoin [dept_id#4], [dept_id#6], Inner, BuildRight
What happens step by step:

text

BuildRight = Build hash table from RIGHT side (departments)

STEP 1: Driver broadcasts departments table
┌──────────────────────────────────────┐
│ departments (3KB - fits in memory!)  │
│ dept_id | dept_name                  │
│    1    | Engineering                │
│    2    | Marketing                  │
│    3    | HR                         │
└──────────────────────────────────────┘
        ↓ Broadcast to ALL executors
   [Executor 1]  [Executor 2]  [Executor 3]
   Copy of dept  Copy of dept  Copy of dept

STEP 2: Build HashMap from departments
HashMap = {
  1 → "Engineering",
  2 → "Marketing",
  3 → "HR"
}

STEP 3: Each executor scans its employees partition
For each employee row:
  dept_name = HashMap.get(dept_id)  ← O(1) lookup!
  No network call needed!

RESULT: NO SHUFFLE for employees table!
        Employees table never moves across network.
        Only departments (3KB) was sent.

COMPARE with SortMergeJoin:
  Would require shuffling ALL 100M employee rows!
  100M × 50 bytes = 5GB of network traffic avoided!
Part F: *(2) Filter
text

*(2) Filter (isnotnull(dept_id#4) AND (age#2 > 25))
Two filters combined:

text

isnotnull(dept_id) → Added by Spark automatically!
                     Because INNER JOIN on dept_id...
                     any row with NULL dept_id can NEVER match
                     → safe to filter early and save work

age > 25 → Your original filter
           This was also pushed to PushedFilters in the scan
           but Spark applies it AGAIN here for safety
           (Double Filtering - guarantees correctness)

WHY DOUBLE FILTERING?
  Parquet PushedFilters work at Row Group level:
  
  Row Group stats: min_age=20, max_age=60
  Filter: age > 25
  Row Group NOT skipped (because max=60 > 25)
  But this row group MIGHT contain rows with age 20,21,22,23,24,25
  
  So Spark applies Filter node in memory to catch these rows
  PushedFilters = Best effort optimization (reduce I/O)
  Filter node   = Correctness guarantee
Part G: FileScan parquet employees — Every Property Explained
text

*(2) FileScan parquet employees [emp_id#0, age#2, salary#3, dept_id#4]
     Location: /data/employees/year=2023/
     PartitionFilters: [isnotnull(year#7), (year#7 = 2023)]
     PushedFilters: [IsNotNull(dept_id), GreaterThan(age, 25)]
     ReadSchema: struct<emp_id:int, age:int, salary:double, dept_id:int>
     Batched: true
     Format: Parquet
Visualizing what each property eliminates:

text

/data/employees/
├── year=2021/        ← SKIPPED by PartitionFilters (entire folder!)
│   ├── month=01/
│   └── month=12/
├── year=2022/        ← SKIPPED by PartitionFilters (entire folder!)
│   ├── month=01/
│   └── month=12/
└── year=2023/        ← READ (matches partition filter)
    ├── month=01/
    │   ├── part-0001.parquet
    │   │   ├── Row Group 1: min_age=15, max_age=22 → SKIPPED (PushedFilter: age>25)
    │   │   ├── Row Group 2: min_age=26, max_age=55 → READ
    │   │   └── Row Group 3: min_age=18, max_age=24 → SKIPPED
    │   └── part-0002.parquet
    │       └── ...
    └── month=12/
        └── ...

Inside each READ Row Group:
  Columns in file:  [emp_id, name, age, salary, dept_id, year, month]
  ReadSchema reads: [emp_id,      age, salary, dept_id           ]
                                ↑
                         name, year, month columns
                         are NOT read from disk at all!
                         (Column Pruning)

Batched: true means:
  Instead of reading row by row:
  Row 1: emp_id=1, age=30, salary=50000, dept_id=2
  Row 2: emp_id=2, age=35, salary=60000, dept_id=1
  
  Reads in columnar batches of 4096 rows (Arrow format):
  emp_id batch:  [1, 2, 3, 4, ... 4096]
  age batch:     [30, 35, 28, 45, ... ]
  salary batch:  [50000, 60000, 45000, ...]
  dept_id batch: [2, 1, 3, 1, ...]
  
  Much better CPU cache utilization!
Part H: BroadcastExchange
text

BroadcastExchange HashedRelationBroadcastMode(List(cast(dept_id#6 as bigint))), [id=#38]
What happens:

text

HashedRelationBroadcastMode:
  Build a HashMap keyed by dept_id
  cast(dept_id as bigint) → type casting for matching
  
  Process:
  1. Executor reads departments parquet (tiny: 100 rows)
  2. Builds HashMap in memory on executor
  3. Sends HashMap to Driver
  4. Driver broadcasts HashMap to ALL executors
  5. Each executor stores copy in its memory
  
  Memory usage: ~3KB per executor
  Network: 3KB × number_of_executors (negligible!)
  
  [id=#38] → Internal plan ID for tracking
              Used by AQE to reference this exchange
              Used by ReusedExchange if same data needed again
Part I: FileScan parquet departments
text

*(1) FileScan parquet departments [dept_id#6, dept_name#5]
     Location: /data/departments/
     PushedFilters: [IsNotNull(dept_id)]
     ReadSchema: struct<dept_id:int, dept_name:string>
     Batched: true
Notice:

text

ReadSchema only has dept_id and dept_name
  location column → NOT READ (column pruning!)
  We never used location in our query

PushedFilters: [IsNotNull(dept_id)]
  Even for tiny tables Spark adds this optimization
  Any department with NULL dept_id can't join → skip it

*(1) → WSCG Stage 1 
        Separate from employees scan (*(2))
        because BroadcastExchange separates them
Step 7: Whole-Stage Code Generation Deep Dive
text

WSCG Groups in our plan:

*(1) → departments scan
       [FileScan departments → BroadcastExchange]

*(2) → employees pipeline (all fused into ONE function!)
       [FileScan employees → Filter → BroadcastHashJoin → partial HashAggregate]

*(3) → final aggregation
       [Final HashAggregate]
What WSCG actually generates (simplified Java):

Java

// WITHOUT WSCG (normal volcano model):
// Each operator is a separate object with a next() method
// LOTS of virtual function calls
for each row:
    row = scan.next()           // virtual call
    row = filter.process(row)   // virtual call
    row = join.process(row)     // virtual call
    row = aggregate.process(row) // virtual call

// ─────────────────────────────────────────────

// WITH WSCG:
// All operators compiled into ONE tight loop
// No virtual calls, stays in CPU registers
void processPartition(ColumnarBatch batch) {
    for (int i = 0; i < batch.numRows(); i++) {
        // SCAN: read directly from columnar batch
        int emp_id  = emp_id_column[i];
        int age     = age_column[i];
        double sal  = salary_column[i];
        int dept_id = dept_id_column[i];
        
        // FILTER: inline check (no function call!)
        if (dept_id == null || age <= 25) continue;
        
        // JOIN: HashMap lookup (inlined!)
        String dept_name = broadcastHashMap.get(dept_id);
        if (dept_name == null) continue;
        
        // AGGREGATE: update accumulators (inlined!)
        aggMap.get(dept_name).sum   += sal;
        aggMap.get(dept_name).count += 1;
    }
}
// Everything runs in tight loop
// CPU prefetches data efficiently
// No object creation per row
Step 8: Stage Breakdown and DAG
text

JOB: result.show()
│
├── STAGE 0 (departments scan + broadcast)
│   │  Trigger: BroadcastExchange
│   │  Partitions: 1 (small table, 1 task)
│   │  Tasks: 1
│   │
│   │  Task 1:
│   │    1. Read /data/departments/*.parquet
│   │    2. Apply IsNotNull(dept_id) filter
│   │    3. Project [dept_id, dept_name]
│   │    4. Build HashMap {dept_id → dept_name}
│   │    5. Send to Driver → Driver broadcasts to all executors
│   │
│   └── OUTPUT: HashMap in memory on all executors
│
├── STAGE 1 (employees scan + join + partial aggregate)
│   │  Trigger: Exchange hashpartitioning(dept_name, 200)
│   │  Partitions: number of parquet files in year=2023/
│   │  Tasks: One per partition (e.g., 500 tasks)
│   │
│   │  Each Task does:
│   │    1. Read ONE parquet file from year=2023/
│   │    2. Apply PartitionFilters (already at right directory)
│   │    3. Apply PushedFilters: GreaterThan(age,25) (Parquet row group skip)
│   │    4. Read only ReadSchema columns (emp_id, age, salary, dept_id)
│   │    5. Vectorized read in batches of 4096 rows
│   │    6. Apply Filter: isnotnull(dept_id) AND age > 25 (in-memory)
│   │    7. BroadcastHashJoin: lookup dept_name from HashMap
│   │    8. partial HashAggregate: local grouping by dept_name
│   │    9. Write shuffle output partitioned by hash(dept_name) % 200
│   │
│   └── OUTPUT: Shuffle files (partial aggregates)
│               Each file has rows for one hash partition of dept_name
│
├── STAGE 2 (final aggregate + sort + limit)
│   │  Trigger: TakeOrderedAndProject (action)
│   │  Partitions: 200 (one per shuffle partition)
│   │  Tasks: 200 tasks (but AQE may reduce this!)
│   │
│   │  Each Task does:
│   │    1. Read shuffle files for its partition
│   │       (all partial results for its dept_names)
│   │    2. Final HashAggregate: merge partial sums/counts
│   │    3. Compute avg = sum/count
│   │    4. Keep only top rows needed for limit
│   │
│   └── OUTPUT: Partial top-10 results from each partition
│
└── STAGE 3 (collect and final limit)
    │  Final collection at driver
    │  Tasks: 1
    │
    │  1. Collect top results from all 200 partitions
    │  2. Merge and pick global top 10 by total_salary DESC
    │  3. Return to driver
    │
    └── OUTPUT: Final 10 rows → displayed by show()
Step 9: AQE Changes at Runtime
Since we enabled spark.sql.adaptive.enabled = true, watch what AQE does:

text

AFTER Stage 1 completes, AQE examines shuffle stats:

Shuffle partition sizes:
  Partition 0:   0 bytes   (no data)
  Partition 1:   0 bytes   (no data)
  Partition 45:  2 KB      (Engineering partial results)
  Partition 67:  1 KB      (HR partial results)
  Partition 123: 1.5 KB    (Marketing partial results)
  ... (most partitions are empty or tiny)

AQE Decision 1: Coalesce Shuffle Partitions
  Original: 200 partitions → 200 tasks for Stage 2
  Most are empty (we only have ~20 departments)
  
  AQE merges small/empty partitions:
  200 partitions → 20 partitions (one per department)
  Stage 2 now runs only 20 tasks instead of 200!
  
  Config: spark.sql.adaptive.coalescePartitions.enabled = true
  Config: spark.sql.adaptive.advisoryPartitionSizeInBytes = 64MB

AQE Decision 2: Join Strategy (already optimal here)
  departments was broadcast before Stage 1
  BroadcastHashJoin was already chosen
  No change needed

AQE Decision 3: Skew Join Detection
  If one dept had 80% of employees (skew!):
  
  WITHOUT AQE:
    Partition 45 (Engineering): 4GB  ← one task takes forever
    All other partitions: < 100MB each
  
  WITH AQE Skew Handling:
    Detects partition 45 is 4GB (> skewFactor × median)
    Splits Engineering partition into 8 sub-partitions:
    45a: 500MB, 45b: 500MB, ... 45h: 500MB
    Reads corresponding departments partition 8 times
    Now 8 tasks instead of 1 → parallel execution!
  
  Config: spark.sql.adaptive.skewJoin.enabled = true
  Config: spark.sql.adaptive.skewJoin.skewedPartitionFactor = 5
Step 10: Complete Optimization Summary for Our Query
text

OPTIMIZATION                  WHAT IT SAVED
─────────────────────────────────────────────────────────────────
PartitionFilters year=2023    Skipped year=2021, year=2022 folders
                              Reduced files to read by ~66%

PushedFilters age > 25        Skipped Parquet row groups
                              where max_age ≤ 25
                              ~30% row groups skipped (estimate)

Column Pruning                name, year, month NOT read from disk
                              Saved ~3 columns × 100M rows of I/O

BroadcastHashJoin             Avoided shuffling 5GB of employee data
                              Only 3KB of departments was broadcast

Two-Phase Aggregation         Reduced shuffle from millions of rows
                              to ~20 rows per executor
                              (one partial result per department)

TakeOrderedAndProject         Avoided sorting all 20 dept results
                              Used heap of size 10 instead

Vectorized Reading            Read parquet in columnar batches
(Batched: true)               Better CPU cache usage

WSCG Stage 2                  Fused scan+filter+join+partial-agg
                              into ONE compiled Java function
                              No virtual function call overhead

AQE Partition Coalescing      Reduced Stage 2 from 200 tasks
                              to 20 tasks (180 empty tasks avoided)

Column Pruning (departments)  location column not read
                              (minor saving for small table)
─────────────────────────────────────────────────────────────────
Quick Diagnostic: How to Read Any Physical Plan
text

When you see .explain() output, read it BOTTOM-UP:

STEP 1: Find the SCAN nodes (bottom)
  → Check PartitionFilters  (are directories being skipped?)
  → Check PushedFilters     (are row groups being skipped?)
  → Check ReadSchema        (are unnecessary columns pruned?)
  → Check Batched: true     (vectorized reading active?)

STEP 2: Look at JOIN nodes
  → BroadcastHashJoin?      (good! no shuffle for one side)
  → SortMergeJoin?          (check if broadcast threshold is too low)
  → Check BuildRight/Left   (which side is broadcast/hashed?)

STEP 3: Count Exchange nodes
  → Fewer exchanges = less shuffle = faster
  → Check partitioning type (hash/range/roundrobin)
  → Check partition count   (200 default, may need tuning)

STEP 4: Check Aggregate nodes
  → Two HashAggregates?     (good! two-phase aggregation)
  → SortAggregate?          (may indicate memory pressure)

STEP 5: Check for * prefix
  → All hot operators have *? (WSCG working)
  → UDF breaking the chain?  (Python/Scala UDFs break WSCG)

STEP 6: Check AQE nodes
  → AdaptiveSparkPlan?       (AQE is enabled)
  → isFinalPlan=true?        (execution complete, final plan shown)
  → CustomShuffleReader?     (AQE coalesced partitions)
This is the complete picture of everything Spark does from the moment you write your query to when the final result appears!
