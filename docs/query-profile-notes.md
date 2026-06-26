# Reading the cost / health of a job (Query Profile)

The number of tasks is **neither good nor bad** — it equals the number of partitions
(= parallel work); more rows → more tasks. Health and cost are measured by five
signals, all visible in the **Query Profile** ("See performance") or the Spark UI.

1. **Time vs size.** Is it proportional to the data? 800k rows in seconds = good. A
   trivial query taking minutes = bad.
2. **Spill to disk.** If "spill" appears, a partition didn't fit in memory → slow.
   The #1 "costs too much" signal. Fix: more partitions / reduce data earlier.
3. **Skew.** Look at task durations in a stage: if max ≫ median, there's a straggler
   (a concentrated key). AQE usually fixes it; if not, salting.
4. **Shuffle size (bytes).** The expensive part. Fewer bytes moved = better. Filter
   and project **before** the shuffle.
5. **Data read vs needed.** Is it doing pruning / file skipping, or reading everything?

**Framework:** don't optimize the task count; aim for **no spill, no skew, small
shuffle, time proportional to data**. If that holds, leave it (don't optimize before
you have a problem).

**Cost in €:** in Free Edition there is no bill. On paid = DBUs × time + VMs (Query
History). The proxy you always control: time, spill, skew, shuffle.
