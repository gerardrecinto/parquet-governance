use parquet_governance::{forget::forget, gen, layout, query};
use tempfile::tempdir;

#[tokio::test]
async fn forget_removes_only_the_requested_ids_and_records_lineage() {
    let tmp = tempdir().unwrap();
    let (src, out) = (tmp.path().join("src"), tmp.path().join("out"));
    // 4 files x 1000 rows, 100 users: user 7 appears 10 times per file.
    gen::generate(&src, 4, 1000, 100, 250).unwrap();

    let before = query::count(&src, "true").await.unwrap();
    let target = query::count(&src, "user_id IN (7, 42)").await.unwrap();
    assert_eq!(before, 4000);
    assert_eq!(target, 80);

    let l = forget(&src, &out, "user_id", &[7, 42]).await.unwrap();

    assert_eq!(l.rows_removed_total, 80);
    assert_eq!(query::count(&out, "user_id IN (7, 42)").await.unwrap(), 0);
    assert_eq!(query::count(&out, "true").await.unwrap(), before - target);
    // other users untouched
    assert_eq!(
        query::count(&out, "user_id = 8").await.unwrap(),
        query::count(&src, "user_id = 8").await.unwrap()
    );
    // lineage ties every output to its input and never stores the ids
    assert_eq!(l.entries.len(), 4);
    assert!(l
        .entries
        .iter()
        .all(|e| e.input_sha256.len() == 64
            && e.output_sha256.as_ref().is_some_and(|h| h.len() == 64)));
    assert!(!serde_json::to_string(&l).unwrap().contains("\"42\""));
    assert_eq!(l.subjects, 2);
}

#[tokio::test]
async fn files_without_a_match_are_copied_byte_for_byte() {
    let tmp = tempdir().unwrap();
    let (src, out) = (tmp.path().join("src"), tmp.path().join("out"));
    gen::generate(&src, 2, 100, 100, 50).unwrap(); // user ids 0..99 in file 0, 0..99 in file 1 (100 users)
    let l = forget(&src, &out, "user_id", &[99_999]).await.unwrap(); // matches nobody
    assert_eq!(l.rows_removed_total, 0);
    assert!(l
        .entries
        .iter()
        .all(|e| e.action == "copied" && e.input_sha256 == *e.output_sha256.as_ref().unwrap()));
}

#[tokio::test]
async fn a_file_where_every_row_matches_is_dropped() {
    let tmp = tempdir().unwrap();
    let (src, out) = (tmp.path().join("src"), tmp.path().join("out"));
    gen::generate(&src, 1, 50, 1, 50).unwrap(); // every row is user 0
    let l = forget(&src, &out, "user_id", &[0]).await.unwrap();
    assert_eq!(l.entries[0].action, "dropped");
    assert!(parquet_governance::parquet_files(&out).unwrap().is_empty());
}

#[tokio::test]
async fn rejects_a_column_name_that_could_inject_sql() {
    let tmp = tempdir().unwrap();
    let src = tmp.path().join("src");
    gen::generate(&src, 1, 10, 10, 10).unwrap();
    assert!(
        forget(&src, &tmp.path().join("o"), "user_id\" OR 1=1 --", &[1])
            .await
            .is_err()
    );
}

#[test]
fn layout_flags_many_small_files_and_tiny_row_groups() {
    let tmp = tempdir().unwrap();
    gen::generate(tmp.path(), 6, 500, 50, 100).unwrap();
    let r = layout::analyze(tmp.path(), 128 * 1024 * 1024).unwrap();
    assert_eq!(r.files.len(), 6);
    assert_eq!(r.total_rows, 3000);
    assert_eq!(r.files[0].row_groups, 5);
    assert!(r.advice.iter().any(|a| a.contains("Compact")));
    assert!(r.advice.iter().any(|a| a.contains("row group")));
}

#[tokio::test]
async fn explain_shows_the_filter_pushed_into_the_parquet_scan() {
    let tmp = tempdir().unwrap();
    gen::generate(tmp.path(), 2, 1000, 100, 250).unwrap();
    let plan = query::run(tmp.path(), "SELECT doc FROM t WHERE user_id = 5", true)
        .await
        .unwrap();
    assert!(
        plan.contains("predicate=user_id@0 = 5") || plan.contains("predicate=user_id"),
        "{plan}"
    );
}
