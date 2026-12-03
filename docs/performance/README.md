# Performance results

Each run of `python -m experiments.performance ...` (or dashboard option 7) saves three files here with the same name:

- `<scenario>_w<min>-<max>_<isolation levels>_lock-<lock modes>_c<contention %>_<timestamp>.png`: the chart.
- `.csv`: one row per (isolation level, lock mode, worker count): median throughput (and min/max), mean and p95 latency,
  commits, rejections, retries, commits lost to aborts, and integrity violations.
- `.json`: the same rows plus the full configuration (workers, total transactions, contention, seed, retries, PostgreSQL
  version, CPU count, timestamp) so the run can be reproduced.

Numbers come from the machine they were run on, with the client and the database sharing it. Compare the shapes and ratios
between lines on a chart; do not read the absolute values as the capacity of PostgreSQL.
