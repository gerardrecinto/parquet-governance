use std::{fs::File, path::Path, sync::Arc};

use anyhow::Result;
use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::Compression;
use datafusion::parquet::file::properties::WriterProperties;

const BRANDS: [&str; 4] = ["scribd", "slideshare", "everand", "fable"];

pub fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("brand", DataType::Utf8, false),
        Field::new("event_ts", DataType::Int64, false),
        Field::new("doc", DataType::Utf8, false),
    ]))
}

/// Write `files` Parquet files of `rows_per_file` rows each. `user_id` cycles through
/// `users` ids, so every file holds a mix of users. Row groups hold `row_group_rows` rows.
pub fn generate(
    dir: &Path,
    files: usize,
    rows_per_file: usize,
    users: i64,
    row_group_rows: usize,
) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_row_count(Some(row_group_rows))
        .build();
    for f in 0..files {
        let base = (f * rows_per_file) as i64;
        let ids: Vec<i64> = (0..rows_per_file as i64)
            .map(|i| (base + i) % users)
            .collect();
        let brands: Vec<&str> = (0..rows_per_file)
            .map(|i| BRANDS[i % BRANDS.len()])
            .collect();
        let ts: Vec<i64> = (0..rows_per_file as i64)
            .map(|i| 1_700_000_000 + base + i)
            .collect();
        let docs: Vec<String> = (0..rows_per_file)
            .map(|i| format!("doc-{}", base as usize + i))
            .collect();
        let cols: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(brands)),
            Arc::new(Int64Array::from(ts)),
            Arc::new(StringArray::from(docs)),
        ];
        let batch = RecordBatch::try_new(schema(), cols)?;
        let mut w = ArrowWriter::try_new(
            File::create(dir.join(format!("part-{f:04}.parquet")))?,
            schema(),
            Some(props.clone()),
        )?;
        w.write(&batch)?;
        w.close()?;
    }
    Ok(())
}
