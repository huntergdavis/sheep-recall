//! `memory::ingest` tests, ported from `tests/test_dunk_memory.py` (queue/lease/partial
//! cases) plus the pure helpers. The harness parsers are not in this slice.

use std::io::Write;

use serde_json::json;

use super::*;

fn store() -> (tempfile::TempDir, Connection) {
    let dir = tempfile::tempdir().expect("tempdir");
    let connection = crate::db::open_writer(&dir.path().join("memory.db")).expect("writer");
    apply_full_schema(&connection).expect("schema");
    (dir, connection)
}

fn sample(dir: &tempfile::TempDir, name: &str) -> String {
    let path = dir.path().join(name);
    let mut file = std::fs::File::create(&path).expect("create");
    writeln!(file, "{{\"type\":\"user\"}}").expect("write");
    path.to_string_lossy().into_owned()
}

fn count(connection: &Connection, table: &str, state: &str) -> i64 {
    connection
        .query_row(
            &format!("SELECT COUNT(*) FROM {table} WHERE state=?"),
            [state],
            |row| row.get(0),
        )
        .expect("count")
}

#[test]
fn enqueue_queues_a_pending_source() {
    let (dir, mut db) = store();
    let path = sample(&dir, "q.jsonl");
    enqueue(&mut db, &path, Some("generic"), Some("demo")).expect("enqueue");
    assert_eq!(1, count(&db, "ingest_queue", "queued"));
    assert_eq!(1, count(&db, "sources", "pending"));
    assert!(enqueue(&mut db, "/no/such/file.jsonl", None, None).is_err());
}

#[test]
fn failed_queue_quarantine_and_restore_preserve_source_and_audit() {
    let (dir, mut db) = store();
    let path = sample(&dir, "q.jsonl");
    enqueue(&mut db, &path, Some("generic"), Some("demo")).unwrap();
    db.execute(
        "UPDATE ingest_queue SET state='failed',error='bad format',attempts=3",
        [],
    )
    .unwrap();
    assert!(queue_disposition(&mut db, 1, "/wrong", "triage", "%1", "quarantine").is_err());
    assert!(queue_disposition(&mut db, 1, &path, " ", "%1", "quarantine").is_err());
    queue_disposition(&mut db, 1, &path, "unsupported input", "%1", "quarantine").unwrap();
    assert_eq!(count(&db, "ingest_queue", "quarantined"), 1);
    assert!(claim_next(&mut db, 30.0).unwrap().is_none());
    assert_eq!(count(&db, "sources", "pending"), 1);
    assert!(queue_disposition(&mut db, 1, &path, "duplicate", "%1", "quarantine").is_err());
    assert!(queue_disposition(&mut db, 1, "/wrong", "resolve", "%1", "resolve").is_err());
    queue_disposition(&mut db, 1, &path, "unsupported, retained", "%1", "resolve").unwrap();
    assert_eq!(count(&db, "ingest_queue", "resolved"), 1);
    assert!(claim_next(&mut db, 30.0).unwrap().is_none());
    assert_eq!(count(&db, "sources", "pending"), 1);
    assert!(queue_disposition(&mut db, 1, &path, "retry", "%1", "restore").is_err());
    db.execute("UPDATE ingest_queue SET state='quarantined'", [])
        .unwrap();
    queue_disposition(&mut db, 1, &path, "retry after correction", "%1", "restore").unwrap();
    assert_eq!(count(&db, "ingest_queue", "failed"), 1);
    let (attempts, error): (i64, String) = db
        .query_row(
            "SELECT attempts,error FROM ingest_queue WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((attempts, error), (3, "bad format".into()));
    let events: i64 = db.query_row("SELECT count(*) FROM memory_events WHERE event IN ('queue_quarantine','queue_restore','queue_resolve')", [], |r| r.get(0)).unwrap();
    assert_eq!(events, 3);
}

#[test]
fn stopped_ingest_is_skipped_not_failed() {
    let (dir, mut db) = store();
    let path = sample(&dir, "stop.jsonl");
    enqueue(&mut db, &path, Some("generic"), Some("demo")).expect("enqueue");
    let lease = claim_next(&mut db, 120.0).expect("claim").expect("lease");
    finish(
        &mut db,
        &lease,
        Outcome::Skipped("stopped by operator"),
        &json!({}),
    )
    .expect("finish");
    assert_eq!(1, count(&db, "ingest_queue", "skipped"));
    assert_eq!(0, count(&db, "ingest_queue", "failed"));
    assert_eq!(1, count(&db, "sources", "partial"));
    enqueue(&mut db, &path, Some("generic"), Some("demo")).expect("resume");
    assert_eq!(1, count(&db, "ingest_queue", "queued"));
}

#[test]
fn recover_leases_requeues_an_expired_ingest() {
    let (dir, mut db) = store();
    let path = sample(&dir, "lease.jsonl");
    enqueue(&mut db, &path, Some("generic"), Some("demo")).expect("enqueue");
    claim_next(&mut db, 0.01).expect("claim").expect("lease");
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert_eq!(1, recover_leases(&mut db).expect("recover"));
    assert_eq!(1, count(&db, "ingest_queue", "queued"));
}

#[test]
fn recover_requeues_a_partial_source_from_a_stop() {
    let (dir, mut db) = store();
    let path = sample(&dir, "partial.jsonl");
    enqueue(&mut db, &path, Some("generic"), Some("demo")).expect("enqueue");
    let lease = claim_next(&mut db, 120.0).expect("claim").expect("lease");
    finish(
        &mut db,
        &lease,
        Outcome::Skipped("stopped by operator"),
        &json!({}),
    )
    .expect("finish");
    assert_eq!(1, requeue_partial(&mut db).expect("requeue"));
    assert_eq!(1, count(&db, "ingest_queue", "queued"));
}

#[test]
fn repeated_enqueue_of_one_source_keeps_one_waiting_row() {
    let (dir, mut db) = store();
    let path = sample(&dir, "live.jsonl");
    for _ in 0..5 {
        enqueue(&mut db, &path, None, None).expect("enqueue");
    }
    assert_eq!(1, count(&db, "ingest_queue", "queued"));
}

#[test]
fn claiming_a_source_covers_its_other_waiting_rows() {
    let (dir, mut db) = store();
    let path = sample(&dir, "dup.jsonl");
    enqueue(&mut db, &path, None, None).expect("enqueue");
    // Rows left by an older build without enqueue coalescing.
    db.execute(
        "INSERT INTO ingest_queue(source_id, state, next_at, created_at) \
         SELECT source_id, 'queued', 0, 0 FROM ingest_queue LIMIT 1",
        [],
    )
    .expect("dup");
    db.execute(
        "INSERT INTO ingest_queue(source_id, state, next_at, created_at) \
         SELECT source_id, 'queued', 0, 0 FROM ingest_queue LIMIT 1",
        [],
    )
    .expect("dup");
    assert_eq!(3, count(&db, "ingest_queue", "queued"));
    let lease = claim_next(&mut db, 120.0).expect("claim").expect("lease");
    assert_eq!(0, count(&db, "ingest_queue", "queued"));
    assert_eq!(2, count(&db, "ingest_queue", "skipped"));
    finish(&mut db, &lease, Outcome::Ok, &json!({})).expect("ok");
    assert!(claim_next(&mut db, 120.0).expect("claim").is_none());
}

#[test]
fn queued_work_is_claimed_before_failed_retries() {
    let (dir, mut db) = store();
    let old = sample(&dir, "old.jsonl");
    let new = sample(&dir, "new.jsonl");
    enqueue(&mut db, &old, None, None).expect("enqueue");
    let lease = claim_next(&mut db, 120.0).expect("claim").expect("lease");
    finish(&mut db, &lease, Outcome::Failed("boom"), &json!({})).expect("fail");
    db.execute("UPDATE ingest_queue SET next_at=0 WHERE state='failed'", [])
        .expect("age");
    enqueue(&mut db, &new, None, None).expect("enqueue");
    let next = claim_next(&mut db, 120.0).expect("claim").expect("lease");
    assert_eq!(new, next.path);
}

#[test]
fn a_row_is_quarantined_at_the_retry_limit() {
    let (dir, mut db) = store();
    let path = sample(&dir, "bad.jsonl");
    enqueue(&mut db, &path, None, None).expect("enqueue");
    for _ in 0..MAX_ATTEMPTS {
        db.execute("UPDATE ingest_queue SET next_at=0", [])
            .expect("age");
        let lease = claim_next(&mut db, 120.0).expect("claim").expect("lease");
        finish(&mut db, &lease, Outcome::Failed("boom"), &json!({})).expect("fail");
    }
    assert_eq!(1, count(&db, "ingest_queue", "quarantined"));
    assert_eq!(0, count(&db, "ingest_queue", "failed"));
    db.execute("UPDATE ingest_queue SET next_at=0", [])
        .expect("age");
    assert!(claim_next(&mut db, 120.0).expect("claim").is_none());
    let events: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM memory_events WHERE event='queue_quarantine' AND actor='ingestor'",
            [],
            |r| r.get(0),
        )
        .expect("events");
    assert_eq!(1, events);
}

#[test]
fn failure_backs_off_and_success_records_an_event() {
    let (dir, mut db) = store();
    let path = sample(&dir, "f.jsonl");
    enqueue(&mut db, &path, None, None).expect("enqueue");
    let lease = claim_next(&mut db, 120.0).expect("claim").expect("lease");
    finish(&mut db, &lease, Outcome::Failed("boom"), &json!({})).expect("finish");
    assert_eq!(1, count(&db, "ingest_queue", "failed"));
    // next_at is ~10s out (5 * 2^1), so nothing is claimable yet
    assert!(claim_next(&mut db, 120.0).expect("claim").is_none());
    db.execute("UPDATE ingest_queue SET next_at=0", [])
        .expect("age");
    let lease = claim_next(&mut db, 120.0).expect("claim").expect("again");
    assert_eq!(1, lease.attempts);
    finish(&mut db, &lease, Outcome::Ok, &json!({"chunks": 3})).expect("ok");
    let hits: i64 = db
        .query_row(
            "SELECT hits FROM memory_events WHERE event='ingest'",
            [],
            |r| r.get(0),
        )
        .expect("event");
    assert_eq!(3, hits);
}

#[test]
fn chunks_are_redacted_deduped_and_searchable() {
    let (_dir, mut db) = store();
    upsert_session(
        &db,
        "s1",
        "generic",
        Some("demo"),
        None,
        None,
        None,
        None,
        None,
    )
    .expect("session");
    let chunks = vec!["flux capacitor token sk-abcdefghijklmnopqrstuvwxyz123456".to_string()];
    assert_eq!(
        1,
        insert_chunks(&mut db, "s1", &chunks, Some("user"), None, None, None).expect("insert")
    );
    assert_eq!(
        0,
        insert_chunks(&mut db, "s1", &chunks, Some("user"), None, None, None).expect("dupe")
    );
    let text: String = db
        .query_row("SELECT text FROM chunks", [], |r| r.get(0))
        .expect("text");
    assert!(!text.contains("sk-abcdefghijkl"), "{text}");
    let hits: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM chunks_fts WHERE chunks_fts MATCH 'capacitor'",
            [],
            |r| r.get(0),
        )
        .expect("fts");
    assert_eq!(1, hits);
}

#[test]
fn helpers_match_the_python() {
    assert_eq!(
        "codex",
        harness_from_path("/home/x/.codex/sessions/a.jsonl")
    );
    assert_eq!(
        "claude",
        harness_from_path("/home/x/.claude/projects/a.jsonl")
    );
    assert_eq!("opencode", harness_from_path("/x/opencode.db"));
    assert_eq!("generic", harness_from_path("/tmp/a.jsonl"));
    assert_eq!(Some("proj".to_string()), project_from_cwd(Some("/a/proj/")));
    assert_eq!(None, project_from_cwd(None));
    let content = json!([{"type":"thinking","text":"hmm"},{"text":"a"},"b",{"content":"c"}]);
    assert_eq!("a\nb\nc", text_from_content(&content));
}
