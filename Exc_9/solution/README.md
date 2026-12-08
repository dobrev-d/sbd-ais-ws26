# Exercise 9 - The dashboard, on demand
**Done by:** Deyan Dobrev - S2510929006


# Part 1

## 1. Run the example.

After running the code cells from sections 1 to 3 in the notebook, the output from the `check_all()` function is:
```
tables logs created; Pinot reads the topic `logs` (2,000,000 records) into them
  ...   0 s  records read: logs: starting
  ...  15 s  records read: logs: 400,000
  ...  31 s  records read: logs: 800,000
  ...  46 s  records read: logs: starting
  ...  61 s  records read: logs: 1,776,052
  ... all of the topic read after 71 s
   97 s  writing 2,000 live records/s into `logs` for 60 s; from 5 s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)
  110 s  the dashboard cannot keep up (queries pile up): load stopped after 8 s; waiting for the queries still running
  158 s  120,000 live records written (6,019 late); waiting until Pinot has read them

THE CHECK: Pinot read the topic (2,000,000 records before the check) into logs in 71 s;
           then 120,000 live records in 60 s, 6,019 of them late (by up to 30 s),
           while 50 screens refreshed the dashboard every 5 s (10 refreshes/s, both panels).
THE TRUTH: counted over every live record written, late ones included, in 5 complete 10-second intervals:
           143 problems (crash report) and 15 rows (error rate).

FAST: each panel answers in at most 100 ms (p95), at 10 refreshes/s
  crash report: time per answer, 50 screens refreshing      p50 5,000 ms · p95 5,000 ms       NOT MET
    time per answer alone (one query, nothing else running) 3,070 ms
    answers that failed or took over 5 s                    80 of 81
  error rate: time per answer, 50 screens refreshing        p50 5,000 ms · p95 5,000 ms       NOT MET
    time per answer alone (one query, nothing else running) 133 ms
    answers that failed or took over 5 s                    73 of 81
    the screens stopped after 8 s of 45 s                   queries piled up

SCALES: each panel touches at most 1,000,000 records per query (scanned to find the rows + read),
        so that it stays fast when the log grows
  crash report: records touched per query                   2,039,996                         NOT MET
    values scanned to find the rows (filter)                2,033,264
    records read (the rows found)                           6,732
    values read to count them (aggregate)                   13,464
  error rate: records touched per query                     2,000,000                         NOT MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           2,000,000
    values read to count them (aggregate)                   4,000,000

FRESH: a record counts on the dashboard at most 5 s after it was written (p95)
  delay until a live record counts (error rate)             p50 0.1 s · p95 0.1 s             MET

CORRECT: at least 99 % of the rows of each panel right, late records included
  crash report: rows right                                  143 of 143 (100.0 %)              MET
  error rate: rows right                                    15 of 15 (100.0 %)                MET

NEW QUESTIONS: answered from the table `logs` within 5 s, without changing any table
  what happened to one user? (their last 20 failures)       13 ms                             MET
  which IP addresses caused the most vulnerability alerts?  1,673 ms                          MET

COST: what the tables store
  logs: rows                                                2,120,000
  logs: size of its sealed segments                         428 MB

RESULT: NOT fast · NOT scales · fresh · correct · new questions answered
```

Here we can see, that only the **FRESH, CORRECT and NEW QUESTIONS** requirements are satisfied, while **FAST and SCALES** requirements are not. The reason is, because:

- **FAST:** The limit for the panels was 100ms for p95, but we can see, that here this limit has been exceeded - 5000ms for p95. Also the screens stopped after 8s of 45s, because the queries piled up.
- **SCALES:** For this requirement each panel must touch at most 1000000 records per query, but we can see from the output, that `crash report` touched 2039996 records and `error rate` touched 2000000 records. The `crash report` panel scans all the 2033264 records to find 6732 matching records. However the `error rate` has no filter, so it scans all the 2000000 records and reads 4000000 values to count them.

## 2. Design.

For my design I decided to keep the raw logs table with the ingestion transforms, the text index and the inverted index. I added a rollup table, which is second real-time table, which precomputes the records for a 10-seconds interval. So both panels would read from the rollup table and will not scan all of the records for every screen refresh. Unplanned questions would be queried on the logs without changing tables. And also ingestion transforms make filtering and lookups on logs cheaper and at the same time it perserves raw records. The cost for my design is, that Apache Pinot uses more memory for the rollup table and the indexes.

In the default design the work for both of the panels happens at query time on the logs table. For my new design the work happens mostly at write time(filtering and counting) and the rest at query time(grouping and summation).

The work for the `crash report` for the default design was mostly spent on scanning raw content across millions of rows only to find a severe crash. Using the rollup table in the new design, it computes and rolls up counts at write time. Also the `error rate` in the default design has no filter and reads every record in the logs in order to count, which makes it work grow linearly with the size of the log. In the new design, using the rollup table moves aggregation to ingestion time. This reduces the numbers of rows scanned per query and the latency is kept fast.

The thing, that I rejected is the `star-tree index`, because the unsealed segments are still scanned record by record and also there should be a strict match-up between the star-tree's dimension layout and the expressions. Even though the `star-tree index` doesn't use a second Kafka consumer and stores the pre-aggregated counts only when the segments seal, the rollup table is a better option in terms of consistent pre-aggregation for the incoming records.

## 3. Implement it.

My implementation for the design is:
```python
schema = copy.deepcopy(SCHEMA)
schema["dimensionFieldSpecs"].extend([copy.deepcopy(INTERVAL_START), copy.deepcopy(SEVERE_CRASH)])

logs = realtime_table(schema)
logs["ingestionConfig"] = {"transformConfigs": copy.deepcopy(TRANSFORMS)}
logs["tableIndexConfig"].update(copy.deepcopy(INVERTED_INDEX))
logs["tableIndexConfig"].update(copy.deepcopy(RAW_CONTENT))
logs["fieldConfigList"] = copy.deepcopy(TEXT_INDEX)

rollup_schema = copy.deepcopy(ROLLUP_SCHEMA)
logs_rollup = realtime_table(rollup_schema, "interval_start")
logs_rollup["ingestionConfig"] = copy.deepcopy(ROLLUP_INGESTION)
logs_rollup["tableIndexConfig"]["noDictionaryColumns"] = ["records"]

TABLES = [
    (schema, logs),
    (rollup_schema, logs_rollup),
]

CRASH_REPORT = """
SELECT interval_start, crash_user, SUM(records) AS crash_count
FROM logs_rollup
WHERE crash_user <> ''
GROUP BY interval_start, crash_user
HAVING SUM(records) > 2
LIMIT 100000"""

ERROR_RATE = """
SELECT interval_start, status, SUM(records) AS records
FROM logs_rollup
GROUP BY interval_start, status
LIMIT 100000"""
```

So with my implementation I create two tables, which are consuming the logs topic from Kafka so the dashboard queries don't scan all of the row records on every refresh. The first table(the log table) keeps the raw records for unplanned queries using also inverted indexes, ingestion transforms and text indexes. The second table(the rollup table) computes the **interval_start** and **crash_user** in advance at write time and rolls up record counts into **records**. The `crash report` query filters the rollup table for non-empty **crash_user** values, sums the **records** and keeps groups with more than two crashes. The `error rate` query sums the pre-aggregated **records** and **status** from the rollup table, which helps with the speed and scalability of the refreshing of the dashboard.
 

## 4. Check it.

When I run the `check_all()` function one more time, the output is:
```
tables logs, logs_rollup created; Pinot reads the topic `logs` (2,240,000 records) into them
  ...   1 s  records read: logs: 757, logs_rollup: starting
  ...  17 s  records read: logs: 74,826, logs_rollup: 246,692
  ...  32 s  records read: logs: 277,208, logs_rollup: 707,855
  ...  47 s  records read: logs: 400,000, logs_rollup: 1,318,670
  ...  63 s  records read: logs: 466,815, logs_rollup: 2,010,562
  ...  79 s  records read: logs: 800,000, logs_rollup: 2,240,000
  ...  95 s  records read: logs: 1,194,547, logs_rollup: 2,240,000
  ... 110 s  records read: logs: 1,445,560, logs_rollup: 2,240,000
  ... 126 s  records read: logs: 1,657,879, logs_rollup: 2,240,000
  ... 141 s  records read: logs: 2,000,000, logs_rollup: 2,240,000
  ... all of the topic read after 159 s
  165 s  writing 2,000 live records/s into `logs` for 60 s; from 5 s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)
  215 s  450 dashboard refreshes done; waiting for the last answers
  225 s  120,000 live records written (6,019 late); waiting until Pinot has read them

THE CHECK: Pinot read the topic (2,240,000 records before the check) into logs, logs_rollup in 159 s;
           then 120,000 live records in 60 s, 6,019 of them late (by up to 30 s),
           while 50 screens refreshed the dashboard every 5 s (10 refreshes/s, both panels).
THE TRUTH: counted over every live record written, late ones included, in 5 complete 10-second intervals:
           145 problems (crash report) and 15 rows (error rate).

FAST: each panel answers in at most 100 ms (p95), at 10 refreshes/s
  crash report: time per answer, 50 screens refreshing      p50 15 ms · p95 37 ms             MET
    time per answer alone (one query, nothing else running) 29 ms
  error rate: time per answer, 50 screens refreshing        p50 7 ms · p95 22 ms              MET
    time per answer alone (one query, nothing else running) 11 ms

SCALES: each panel touches at most 1,000,000 records per query (scanned to find the rows + read),
        so that it stays fast when the log grows
  crash report: records touched per query                   27,718                            MET
    values scanned to find the rows (filter)                14,009
    records read (the rows found)                           13,709
    values read to count them (aggregate)                   41,127
  error rate: records touched per query                     14,009                            MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           14,009
    values read to count them (aggregate)                   42,027

FRESH: a record counts on the dashboard at most 5 s after it was written (p95)
  delay until a live record counts (error rate)             p50 0.0 s · p95 0.0 s             MET

CORRECT: at least 99 % of the rows of each panel right, late records included
  crash report: rows right                                  145 of 145 (100.0 %)              MET
  error rate: rows right                                    15 of 15 (100.0 %)                MET

NEW QUESTIONS: answered from the table `logs` within 5 s, without changing any table
  what happened to one user? (their last 20 failures)       13 ms                             MET
  which IP addresses caused the most vulnerability alerts?  408 ms                            MET

COST: what the tables store
  logs: rows                                                2,360,000
  logs: size of its sealed segments                         230 MB
  logs_rollup: rows                                         17,825
  logs_rollup: size of its sealed segments                  none sealed yet

RESULT: fast · scales · fresh · correct · new questions answered
```

Here we can see, that the **FAST** requirement is met - the p95 limit for both panels is within the 100ms, unlike in the begining(37ms and 22ms compared to 5000ms). Also the **SCALE** requirement is met - the panels touch on a lot less records compared to the ones in the beginning.

## 5. Look inside:

- **ui-stats.png:**

![image](ui-stats.png)

From the statistics we can see, that the `error rate` panel now touches on 14009 records instead of 2000000, which makes it significantly faster. 

- **ui-plan.png:**

![image](ui-plan.png)

The operator, that does the counting here is **GROUP_BY()**. It operates on the pre-rolled records in the rollup table instead of counting raw rows(like before the update). Also here the **FILTER_MATCH_ENTIRE_SEGMENT()** is used, because it uses the rollup table, which already filtered the records.

- **ui-segment.png:**

![image](ui-segment.png)