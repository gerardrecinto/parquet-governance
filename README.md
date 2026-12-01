# parquet-governance

**Live site:** [https://gerardrecinto.github.io/parquet-governance/](https://gerardrecinto.github.io/parquet-governance/)

`pq-gov` is a Rust CLI on Apache DataFusion and arrow-rs for Parquet datasets. It reports file layout, runs SQL with filter pushdown, and removes people's rows across every file with a verified, hash-linked lineage record.

## Commands

```bash
cargo build --release
pq=target/release/pq-gov

$pq gen /tmp/demo/src --files 8 --rows 200000 --users 10000 --row-group-rows 20000
$pq layout /tmp/demo/src --target-mb 128
$pq query /tmp/demo/src "SELECT brand, count(*) AS n FROM t WHERE user_id < 100 GROUP BY brand"
$pq query /tmp/demo/src --explain "SELECT doc FROM t WHERE user_id = 5"
$pq forget /tmp/demo/src --out /tmp/demo/out --ids 5,42,777 --lineage /tmp/demo/lineage.json
```

## What each one does

- **layout** reads only the Parquet footers. It lists size, rows, row groups and compression per file, then advises on compaction (many files far below the target size mean many S3 requests and slow listings) and on row groups under 10,000 rows.
- **query** registers the directory as table `t` in DataFusion. `--explain` prints the physical plan, which shows the predicate pushed into the Parquet scan and the columns read.
- **forget** deletes every row for the given ids in an integer column, in each file.
  - Files with no match are copied byte for byte, so untouched data keeps its SHA-256.
  - Files with some matches are rewritten through a temp file and renamed, so a half-written file never has its final name.
  - Files where every row matches are dropped.
  - It re-scans the output and fails if any matching row remains.
  - The lineage JSON ties each output to its input by SHA-256 and records rows in, removed and out. It stores a count and hash of the ids, not the ids.

## Result on a generated dataset

Run on 2026-11-30 on a laptop: 8 files, 1,600,000 rows, 26,256,044 bytes, 10 row groups per file.

| Step | Result |
|---|---|
| `layout` | all 8 files flagged as under a quarter of the 128 MiB target, compaction advised |
| `query` group by brand with `user_id < 100` | 4 brands, 4,000 rows each |
| `forget --ids 5,42,777` | 480 rows removed across 8 files, verified, 0.34 s |

## Tests

`cargo test` runs 6 integration tests: only the requested ids are removed and other users are unchanged; lineage hashes and counts line up and the ids are absent from the record; files without a match are copied byte for byte; a file where every row matches is dropped; a column name carrying SQL is rejected; layout advice triggers on small files and small row groups; and `EXPLAIN` shows the pushed-down predicate. CI runs `cargo fmt --check`, `cargo clippy -D warnings` and the tests.

## Roadmap

- Read and write through `object_store` so the same commands work on S3.
- Compaction command that follows the layout advice.
- Lineage across multiple transforms, not only deletes.

Site: https://gerardrecinto.github.io/parquet-governance/

MIT licensed.
