//! Parquet dataset tooling: sample data, layout report, SQL, and deletion propagation.

pub mod forget;
pub mod gen;
pub mod layout;
pub mod query;

use std::path::{Path, PathBuf};

/// All `.parquet` files directly inside `dir`, sorted by name.
pub fn parquet_files(dir: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
        .collect();
    files.sort();
    Ok(files)
}
