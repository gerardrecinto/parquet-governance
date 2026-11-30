use std::path::Path;

use anyhow::Result;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::*;

/// Register every Parquet file under `dir` as table `t` and run `sql`.
/// With `explain`, return the physical plan instead; it shows the pushed-down predicate
/// and the columns actually read.
pub async fn run(dir: &Path, sql: &str, explain: bool) -> Result<String> {
    let ctx = SessionContext::new();
    ctx.register_parquet("t", dir.to_str().unwrap(), ParquetReadOptions::default())
        .await?;
    let sql = if explain {
        format!("EXPLAIN {sql}")
    } else {
        sql.to_string()
    };
    let batches = ctx.sql(&sql).await?.collect().await?;
    Ok(pretty_format_batches(&batches)?.to_string())
}

/// Row count of `dir` matching `predicate` (a SQL boolean expression, or `true`).
pub async fn count(dir: &Path, predicate: &str) -> Result<i64> {
    let ctx = SessionContext::new();
    ctx.register_parquet("t", dir.to_str().unwrap(), ParquetReadOptions::default())
        .await?;
    let batches = ctx
        .sql(&format!("SELECT count(*) FROM t WHERE {predicate}"))
        .await?
        .collect()
        .await?;
    let col = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap();
    Ok(col.value(0))
}
