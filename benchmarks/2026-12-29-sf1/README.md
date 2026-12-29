# Local Delta Lake at SF1 · 29 December 2026

On AWS Graviton, Iceblood with Delta Blood took **1.817 s** across 22 queries on their second execution. That gives a **2.41× speedup over DuckDB + Delta** and **3.19× over delta-rs + DataFusion** for the configurations below.

These results cover a **pre-release adapter** that used counts and pruning bounds from the Delta log automatically. The [public release](../../README.md#supported-tables) makes this behavior opt-in through `trust_log_stats`. The timed DataFusion configuration used its default Parquet row filtering setting, which was off. The follow-up below checks the effect of enabling it on scan output only.

Download [Iceblood-SF1.html](Iceblood-SF1.html) and open it locally to switch between machines and execution modes, compare individual queries and inspect the optimization experiments. The report works offline.

## Results

| Machine | Execution | Iceblood + Delta Blood | DuckDB + Delta | delta-rs + DataFusion |
| --- | --- | ---: | ---: | ---: |
| Graviton c7g.xlarge | Second | 1.817 s | 4.385 s | 5.797 s |
| Graviton c7g.xlarge | Fresh | 4.916 s | 10.744 s | 9.800 s |
| Shared AMD EPYC 9V74 | Second | 2.973 s | 7.437 s | 15.008 s |
| Shared AMD EPYC 9V74 | Fresh | 10.998 s | 26.674 s | 28.914 s |

Each total sums the 22 per-query medians over six timed rounds. **Fresh** starts before a new worker launches and includes imports, registration, execution and delivery of the first Arrow table. **Second** repeats that same query in the same session after the caller receives and checks the first result. Both modes use a warmed OS cache.

An interleaved repeat with identical Iceblood settings changed the second-execution total by **+0.47% on Graviton** and **+9.89% on shared x86-64**. Use the x86 run as a cross-check. The machines had different resource limits and background load.

## How much did join filtering help?

On Graviton, running Iceblood with `--without keys` increased the second-execution total from 1.817 to 2.730 seconds (**+50.3%**). It was slower in 126 of 132 query and round pairs. This switch affects key propagation, join elimination and the remaining plan. The change measures their combined effect within Iceblood. It cannot tell us how much of the difference between engines comes from any one optimization or from the implementation language.

### Q8 up close

Q8 selected 1,451 distinct part IDs ranging from 157 to 199,949. A minimum-to-maximum range kept nearly every line item. Checking exact membership kept only 43,693. Both Iceblood scans examined 6,001,215 candidate rows.

| Graviton configuration | Rows emitted by the lineitem scan | Separate join to part | Median second execution |
| --- | ---: | --- | ---: |
| Iceblood | 43,693 | No | 115.5 ms |
| Iceblood `--without keys` | 6,001,215 | Yes | 355.5 ms |
| DuckDB + Delta | 5,995,043 | Yes | 267.7 ms |
| delta-rs + DataFusion | ~6 million | Yes | 308.9 ms |

Iceblood could [eliminate the join](https://github.com/nicosuave/iceblood/blob/f957a57f699d321d243e10ee6c9c202257911a1b/pkg/engine/region.blood#L662-L711) because the matching part IDs were unique, the scan could enforce exact membership and no other part columns were needed. With keys disabled, Iceblood materialized all line items before the join. Separate diagnostic plans report the rows passed downstream. These counts do not measure disk traffic.

### Follow-up on local x86-64

Both comparison engines support runtime join filters. The [selected Q8 profile fields](q8-profiles.json) show how much work remained in these specific plans.

- **DuckDB 1.4.0** emitted 5,995,043 line items, exactly the count within the key range. Disabling `join_filter_pushdown` raised that to 6,001,215. Raising `dynamic_or_filter_threshold` from 50 to 2,000 left the original count unchanged.
- **DataFusion 55.3.0** showed dynamic hash lookups for both order and part keys. Setting `datafusion.execution.parquet.pushdown_filters=true` reduced scan output from about 6 million to about 13,390 rows. Both joins remained. The scan used information from both tables, so its output reflects more than the part filter alone.

The follow-up measured plan behavior. We did not time a full Graviton suite with Parquet row filtering enabled.

## Workload and evidence

- **Queries.** The [pinned lakehouse benchmark SQL](https://github.com/djouallah/lakehouse_benchmark/blob/b66480c74dd84b979aef300172277d9b4d5529fd/sql/tpch.sql) is TPC-H-derived. This is an unaudited experiment. All 22 queries passed result checks on both hosts. Nine had independent reference calculations. The other thirteen used a separate DuckDB session over the underlying Parquet files.
- **Data.** DuckDB `dbgen` generated fresh SF1 data. The Delta writer produced eight unpartitioned version 0 tables with 8,661,245 rows in nine Parquet files. Both hosts used the same files. The earlier benchmark's original snapshots were unavailable.
- **Versions.** [Iceblood f957a57f](https://github.com/nicosuave/iceblood/tree/f957a57f699d321d243e10ee6c9c202257911a1b) with the pre-release Delta Blood adapter, combined Git tree `8cb5ac9a0846e5514a4bd1d118850ea571d5d055`, built in release mode with Blood 0.0.19. DuckDB 1.4.0 with Delta extension `fa84724`. Python `deltalake` 1.7.0 with DataFusion 55.3.0. All used PyArrow 25.0.1.
- **Resources.** Four CPUs per host were available to the run. Iceblood used two workers, DuckDB two threads and DataFusion two target partitions. Iceblood and DuckDB used their respective 512 MB settings. Iceblood reserved 32 MB for its cache. DataFusion had no equivalent engine cap. The Graviton service had a 6 GiB memory limit and no swap.
- **Schedule.** Each query and configuration had one untimed warm-up. Trials ran sequentially. The three baseline engines appeared in all six possible orders for each query. A single worker supplied the fresh and second results for each trial.

### Check the numbers

[samples.csv](samples.csv) contains the six measured times per row in nanoseconds. Group by host, mode and label, take each query's median and sum the 22 medians. Divide the comparison total by the `base` total before rounding.

| CSV label | Configuration |
| --- | --- |
| `base`, `AA` | Iceblood defaults and an independently scheduled repeat |
| `duckdb`, `delta-rs` | Comparison engines |
| `keys`, `share`, `early-groups`, `screen` | Iceblood with `--without` followed by the label |
| `cache0` | Iceblood with `--cache-memory 0`, which also frees memory for operators |
| `payload-early` | Iceblood with `--payload early` |

The CSV modes are `fresh` and `open` (second execution). The profile extracts retain DataFusion's rounded row counts. Profiling runs contribute no timing samples.
