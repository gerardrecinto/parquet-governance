use std::{
    fs::File,
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, Result};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::Compression;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::prelude::*;
use serde::Serialize;
use sha2::{Digest, Sha256};

#[derive(Debug, Serialize)]
pub struct Entry {
    pub input: String,
    pub input_sha256: String,
    pub rows_in: i64,
    pub rows_removed: i64,
    /// `copied` (no match), `rewritten` (some rows removed) or `dropped` (every row removed).
    pub action: String,
    pub output: Option<String>,
    pub output_sha256: Option<String>,
    pub rows_out: i64,
}

#[derive(Debug, Serialize)]
pub struct Lineage {
    pub operation: String,
    pub column: String,
    /// Count and hash of the subject ids. The ids themselves are not stored in the record.
    pub subjects: usize,
    pub subjects_sha256: String,
    pub unix_time: u64,
    pub entries: Vec<Entry>,
    pub rows_removed_total: i64,
}

fn sha256_file(p: &Path) -> Result<String> {
    let mut h = Sha256::new();
    std::io::copy(&mut File::open(p)?, &mut h)?;
    Ok(format!("{:x}", h.finalize()))
}

/// Remove every row whose `column` is in `values` from each file in `input`, write the result
/// to `output`, verify no matching row remains, and return a lineage record.
/// Files with no match are copied byte for byte, so untouched data keeps its hash.
pub async fn forget(input: &Path, output: &Path, column: &str, values: &[i64]) -> Result<Lineage> {
    if values.is_empty() {
        bail!("no values to forget");
    }
    if !column
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        bail!("column name must be alphanumeric or underscore");
    }
    std::fs::create_dir_all(output)?;
    let list = values
        .iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut entries = Vec::new();

    for path in crate::parquet_files(input)? {
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        let ctx = SessionContext::new();
        ctx.register_parquet("f", path.to_str().unwrap(), ParquetReadOptions::default())
            .await?;

        let rows_in = scalar(&ctx, "SELECT count(*) FROM f").await?;
        let hit = scalar(
            &ctx,
            &format!("SELECT count(*) FROM f WHERE \"{column}\" IN ({list})"),
        )
        .await?;
        let input_sha256 = sha256_file(&path)?;
        let dest = output.join(&name);

        let (action, output_name, output_sha, rows_out) = if hit == 0 {
            std::fs::copy(&path, &dest)?;
            (
                "copied",
                Some(name.clone()),
                Some(sha256_file(&dest)?),
                rows_in,
            )
        } else if hit == rows_in {
            ("dropped", None, None, 0)
        } else {
            let df = ctx
                .sql(&format!(
                    "SELECT * FROM f WHERE \"{column}\" NOT IN ({list})"
                ))
                .await?;
            let schema = df.schema().as_arrow().clone();
            let batches = df.collect().await?;
            let tmp = output.join(format!(".{name}.tmp"));
            let mut w =
                ArrowWriter::try_new(File::create(&tmp)?, schema.into(), Some(props.clone()))?;
            for b in &batches {
                w.write(b)?;
            }
            w.close()?;
            std::fs::rename(&tmp, &dest)?; // never leave a half-written file under its final name
            (
                "rewritten",
                Some(name.clone()),
                Some(sha256_file(&dest)?),
                rows_in - hit,
            )
        };

        entries.push(Entry {
            input: name,
            input_sha256,
            rows_in,
            rows_removed: hit,
            action: action.into(),
            output: output_name,
            output_sha256: output_sha,
            rows_out,
        });
    }

    // Verify before reporting success.
    let remaining = if crate::parquet_files(output)?.is_empty() {
        0 // every file was dropped; nothing left to scan
    } else {
        crate::query::count(output, &format!("\"{column}\" IN ({list})")).await?
    };
    if remaining != 0 {
        bail!(
            "verification failed: {remaining} matching rows remain in {}",
            output.display()
        );
    }

    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let rows_removed_total = entries.iter().map(|e| e.rows_removed).sum();
    Ok(Lineage {
        operation: "forget".into(),
        column: column.into(),
        subjects: values.len(),
        subjects_sha256: format!("{:x}", Sha256::digest(format!("{sorted:?}").as_bytes())),
        unix_time: SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
        entries,
        rows_removed_total,
    })
}

async fn scalar(ctx: &SessionContext, sql: &str) -> Result<i64> {
    let b = ctx.sql(sql).await?.collect().await?;
    Ok(b[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap()
        .value(0))
}
