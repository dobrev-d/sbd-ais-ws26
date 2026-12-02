# Exercise 8 - The crash report, live
**Done by:** Deyan Dobrev - S2510929006


# Part 1

## 1. Read and run the example.

In this task I run all the code cells from section 1 to 5, which read, write and generate the data. The output from the `check_all()` function is:

```
6 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   46 s  the query stopped right after writing alerts (simulated crash)
   48 s  query restarted from its checkpoint
  136 s  260,000 records written (13,014 late); waiting until the query has processed them

THE CHECK: 260,000 log records in 130 s, 13,014 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 647 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.

ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 7.3 s · p95 8.6 s         MET
  problems paged                                        590 of 647 (91.2 %)
  messages in crash_alerts → pages                      664 → 590
    ignored: repeats (written again after the restart)  74
    ignored: updates (a new count, same problem)        0

OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             565 of 647 (87.3 %)           NOT MET
    missing: a problem not in the report                57
    wrong count                                         25
    extra: in the report, but not a problem             0
    for example (interval in UTC):
      user_1239  12:32:50-12:33:00   report: 3     truth: 4     1 of its crashes arrived 21 s late
      user_1879  12:32:50-12:33:00   report: 4     truth: 5     2 of its crashes arrived late: 1 s, 22 s
      user_1523  12:32:50-12:33:00   report: none  truth: 3     1 of its crashes arrived 12 s late
  read from                                             ops_view(messages)

RESULT: on-call engineer served (p95 8.6 s, needs ≤ 20 s) · operations team NOT served (87.3 % correct, needs ≥ 99 %)
```

From this output we can see, that the **on-call engineer** are served, because their reqirement was, that 95% of the records should have a delay at most 20s and the result is, that 95% of the records have 8.6s delay. This means, that this requirement was met.

However the **operation team** was not served - their requirement is, that at least 99% of the records should be accurate and complete. This was not the case here, because out of 647 correct problems only 565 records had the right problem and the exact crash count. This is only 87.3% and doesn't meet the requirement of at least 99% accuracy.

The reasons for this are:

- The `write_alerts()` function in section 5 uses **append output mode**, which  emitts the records once the window is complete and never updates them if there are late records.
- Again in section 5 the `start_query()` function uses a 5-seconds watermark, which doesn't allow for the late records(5% are up to 30s late) to be emitted and they are dropped once the 10-seconds window advances.
- Because of these two reasons there are 57 missing problems and 25 problems, which don't have the right crash count.

## 2. Choose an architecture:

In this task we have to choose which architecture are we going to implement. We have 3 options:

- **A - Wait:** This architecture uses a **30-second watermark** and an **append output mode**. It reads record continuously and maintains the crash count for each 10-seconds window in its state store. It does that until the watermark passes the window's end time, because **append output mode** emits records only when it is guaranteed, that its window won't change. This makes the requirement for the **operation team** to be met. But the problem is, that the requirement for the **on-call engineers**(p95<20s) won't be satisfied, because every window should wait for the late events. 

- **B - Alert early, correct later:** This architecture uses a **30-seconds watermark** and an **update output mode**. As soon as there is a crash count, which is more than 2, the architecture writes the alert immediately. If more crashes happen and even late ones, which are within the watermark, Spark will update the state for the crash count. Then this window is removed from the state once the watermark passes the end of the window.

- **C - Stream for speed, batch for correctnes(Lambda):** This architecture uses two-part working path, in order to provide fast stream for the **on-call engineer** and also accurate results for the **operation team**. It uses a fast streaming query with a short watermark, which helps for the low-latency. And also it uses a batch job and the lake, which helps for the completeness and the accuracy. In this ways, both requirements are satisfied, but there is a operational and computational overhead, because unlike **architectures A and B**, here we have to maintain both the streaming query and also the batch job. Also after time the information between reports and alerts may be inconsistent, because of the late records. 

**My choice would be `Architecture B`**:
- When we compare the architectures, **architecture B** has all the qualities, which are needed for easily resolving the problem. For example **architecture A** doesn't satisfy the two requirements unlike **architecture B**. Also **architecture C** satisfies both requirements, but it is more complex in terms of architecture and operations, again unlike **architecture B**.

## 3. Implement.

My query for the third task is:

```python
def start_query():
    records = read_stream().withWatermark("event_time", "30 seconds")
    return write_alerts(crash_report(records), mode="update")
```

It uses **operational update mode**, which updates the crash count immediately after it becomes more than 2 within the 10-seconds window. And also it uses **30-seconds watermark**, so the state can be kept longer, in order for late records to be catched.

The **pager** plays a very important role in the code. It acts as a de-duplicator for the alerts, which are sended to the on-call engineer. The **if-statement** in the `pager()` function checks if the **key**((interval+user_id)) is already in the `paged` dictionary - if this problem already caused a page. If it is not in the dictionary, it gets recorded in it and the on-call engineer gets alerted. If it was already recorded, then it is skipped, which prevents duplication.

## 4. Check it.

The output for the `check_all()` function is:

```
1 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   46 s  the query stopped right after writing alerts (simulated crash)
   48 s  query restarted from its checkpoint
  131 s  260,000 records written (13,015 late); waiting until the query has processed them

THE CHECK: 260,000 log records in 130 s, 13,015 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 668 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.

ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 -0.8 s · p95 17.7 s       MET
    (negative: paged before the interval was over)
  problems paged                                        668 of 668 (100.0 %)
  messages in crash_alerts → pages                      860 → 668
    ignored: repeats (written again after the restart)  9
    ignored: updates (a new count, same problem)        183

OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             668 of 668 (100.0 %)          MET
    missing: a problem not in the report                0
    wrong count                                         0
    extra: in the report, but not a problem             0
  read from                                             ops_view(messages)

RESULT: on-call engineer served (p95 17.7 s, needs ≤ 20 s) · operations team served (100.0 % correct, needs ≥ 99 %)
```

We can see, that now both the **on-call engineer** and the **operation team** are served. The **p95** delay is 17.7s, which is less than the required  time(<20s). And also all of the records are complete and accurate(668 out of 668).

## 5. Look inside.

- **ui-runs.png:**

![image](ui-runs.png)

We can see, that the first two and the last two runs have the same query `ID`, but different `Run ID`s. As we already know, the run with a status `FAILED` is the simulated crash. The fact, that they have the same query `ID`, but different `Run ID`s proves, that this is continuation of the same streaming query and not a different one.

- **ui-delays.png:**

![image](ui-delays.png)

Here we can see, that the micro-batches are completed in around 500 to 1000ms and the watermark gap is consistent: around 30s. This means, that Spark holds the window open until the event time goes beyond the window boundary. 

- **ui-state.png:**

![image](ui-state.png)

Here the query keeps the window state active(within the watermark window), then evicts old state and doesn't lose late records, because of an expiration of the watermark.