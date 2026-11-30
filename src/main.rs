use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use parquet_governance::{forget, gen, layout, query};

#[derive(Parser)]
#[command(
    name = "pq-gov",
    version,
    about = "Layout, query and deletion propagation for Parquet datasets"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Write a sample dataset.
    Gen {
        dir: PathBuf,
        #[arg(long, default_value_t = 8)]
        files: usize,
        #[arg(long, default_value_t = 50_000)]
        rows: usize,
        #[arg(long, default_value_t = 1_000)]
        users: i64,
        #[arg(long, default_value_t = 10_000)]
        row_group_rows: usize,
    },
    /// Report file and row group layout from the footers, with advice.
    Layout {
        dir: PathBuf,
        /// Target file size in MiB.
        #[arg(long, default_value_t = 128)]
        target_mb: u64,
        #[arg(long)]
        json: bool,
    },
    /// Run SQL against the dataset (table name: t).
    Query {
        dir: PathBuf,
        sql: String,
        /// Print the physical plan: pushed-down filters and columns read.
        #[arg(long)]
        explain: bool,
    },
    /// Remove rows for given ids, verify, and write a lineage record.
    Forget {
        dir: PathBuf,
        #[arg(long)]
        out: PathBuf,
        #[arg(long, default_value = "user_id")]
        column: String,
        /// Comma-separated integer ids.
        #[arg(long, value_delimiter = ',')]
        ids: Vec<i64>,
        #[arg(long, default_value = "lineage.json")]
        lineage: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().cmd {
        Cmd::Gen {
            dir,
            files,
            rows,
            users,
            row_group_rows,
        } => {
            gen::generate(&dir, files, rows, users, row_group_rows)?;
            println!("wrote {files} files x {rows} rows to {}", dir.display());
        }
        Cmd::Layout {
            dir,
            target_mb,
            json,
        } => {
            let r = layout::analyze(&dir, target_mb * 1024 * 1024)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&r)?);
            } else {
                for f in &r.files {
                    println!(
                        "{:<16} {:>10} B {:>9} rows {:>3} row groups  {}",
                        f.file, f.bytes, f.rows, f.row_groups, f.compression
                    );
                }
                println!(
                    "total: {} files, {} rows, {} B",
                    r.files.len(),
                    r.total_rows,
                    r.total_bytes
                );
                for a in &r.advice {
                    println!("advice: {a}");
                }
            }
        }
        Cmd::Query { dir, sql, explain } => println!("{}", query::run(&dir, &sql, explain).await?),
        Cmd::Forget {
            dir,
            out,
            column,
            ids,
            lineage,
        } => {
            let l = forget::forget(&dir, &out, &column, &ids).await?;
            std::fs::write(&lineage, serde_json::to_string_pretty(&l)?)?;
            println!(
                "removed {} rows across {} files; verified; lineage in {}",
                l.rows_removed_total,
                l.entries.len(),
                lineage.display()
            );
        }
    }
    Ok(())
}
