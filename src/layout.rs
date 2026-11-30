use std::{fs::File, path::Path};

use anyhow::Result;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct FileLayout {
    pub file: String,
    pub bytes: u64,
    pub rows: i64,
    pub row_groups: usize,
    pub compression: String,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub files: Vec<FileLayout>,
    pub total_bytes: u64,
    pub total_rows: i64,
    pub small_files: usize,
    pub advice: Vec<String>,
}

/// Read footers only (no data pages) and flag layouts that cost money or time:
/// many small files mean many S3 requests, and tiny row groups defeat column pruning.
pub fn analyze(dir: &Path, target_bytes: u64) -> Result<Report> {
    let mut files = Vec::new();
    for p in crate::parquet_files(dir)? {
        let bytes = std::fs::metadata(&p)?.len();
        let reader = SerializedFileReader::new(File::open(&p)?)?;
        let md = reader.metadata();
        let compression = if md.num_row_groups() > 0 && md.row_group(0).num_columns() > 0 {
            format!("{:?}", md.row_group(0).column(0).compression())
        } else {
            "none".into()
        };
        files.push(FileLayout {
            file: p.file_name().unwrap().to_string_lossy().into(),
            bytes,
            rows: md.file_metadata().num_rows(),
            row_groups: md.num_row_groups(),
            compression,
        });
    }
    let total_bytes: u64 = files.iter().map(|f| f.bytes).sum();
    let total_rows: i64 = files.iter().map(|f| f.rows).sum();
    let small_files = files.iter().filter(|f| f.bytes < target_bytes / 4).count();

    let mut advice = Vec::new();
    if small_files * 2 > files.len() && files.len() > 1 {
        let ideal = (total_bytes / target_bytes).max(1);
        advice.push(format!(
            "{small_files} of {} files are under a quarter of the {} byte target. Compact into about {ideal} file(s) to cut per-object requests and listing time.",
            files.len(),
            target_bytes
        ));
    }
    let tiny_groups = files
        .iter()
        .filter(|f| f.row_groups > 0 && f.rows / (f.row_groups as i64) < 10_000)
        .count();
    if tiny_groups > 0 {
        advice.push(format!(
            "{tiny_groups} file(s) average under 10,000 rows per row group. Larger row groups give better compression and cheaper column reads."
        ));
    }
    Ok(Report {
        files,
        total_bytes,
        total_rows,
        small_files,
        advice,
    })
}
