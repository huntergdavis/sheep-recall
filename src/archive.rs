//! Consistent SQLite backups and portable, streaming JSONL archives.
use crate::{
    db::{map_sqlite, open_reader, open_writer},
    error::DunkError,
    memory::ingest::apply_full_schema,
};
use serde_json::{json, Value};
use std::os::unix::fs::OpenOptionsExt;
use std::{
    fs::OpenOptions,
    io::{BufRead, BufReader, BufWriter, Write},
    path::Path,
    time::Duration,
};
const TABLES: &[&str] = &[
    "sessions",
    "chunks",
    "sources",
    "ingest_queue",
    "memory_events",
];
pub fn backup(source: &Path, destination: &Path) -> Result<(), DunkError> {
    let reservation = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(destination)?;
    drop(reservation);
    let result = (|| {
        let source = open_reader(source)?;
        let mut target = open_writer(destination)?;
        let copy = rusqlite::backup::Backup::new(&source, &mut target).map_err(map_sqlite)?;
        copy.run_to_completion(128, Duration::from_millis(10), None)
            .map_err(map_sqlite)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(destination);
    }
    result
}
pub fn export(source: &Path, destination: &Path) -> Result<(), DunkError> {
    let db = open_reader(source)?;
    db.execute_batch("BEGIN").map_err(map_sqlite)?;
    let mut out = BufWriter::new(
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(destination)?,
    );
    writeln!(out, "{}", json!({"format":"sheep-recall","version":1}))?;
    let mut total = 0u64;
    for table in TABLES {
        let mut stmt = db
            .prepare(&format!("SELECT * FROM {table}"))
            .map_err(map_sqlite)?;
        let columns: Vec<String> = stmt.column_names().iter().map(|s| s.to_string()).collect();
        let mut rows = stmt.query([]).map_err(map_sqlite)?;
        while let Some(row) = rows.next().map_err(map_sqlite)? {
            total += 1;
            let mut values = Vec::new();
            for i in 0..columns.len() {
                use rusqlite::types::ValueRef;
                values.push(match row.get_ref(i).map_err(map_sqlite)? {
                    ValueRef::Null => Value::Null,
                    ValueRef::Integer(n) => json!(n),
                    ValueRef::Real(n) => json!(n),
                    ValueRef::Text(s) => {
                        json!(std::str::from_utf8(s)
                            .map_err(|e| DunkError::Refused(e.to_string()))?)
                    }
                    ValueRef::Blob(_) => return Err("unsupported archive blob".into()),
                });
            }
            writeln!(
                out,
                "{}",
                json!({"table":table,"columns":columns,"values":values})
            )?;
        }
    }
    writeln!(out, "{}", json!({"end":true,"rows":total}))?;
    out.flush()?;
    out.get_ref().sync_all()?;
    db.execute_batch("COMMIT").map_err(map_sqlite)?;
    Ok(())
}
pub fn import(source: &Path, destination: &Path) -> Result<(), DunkError> {
    let reservation = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(destination)?;
    drop(reservation);
    let result = (|| {
        let mut db = open_writer(destination)?;
        apply_full_schema(&db)?;
        let mut lines = BufReader::new(std::fs::File::open(source)?).lines();
        let header: Value = serde_json::from_str(&lines.next().ok_or("empty archive")??)?;
        if header != json!({"format":"sheep-recall","version":1}) {
            return Err("unsupported archive format".into());
        }
        let tx = db.transaction().map_err(map_sqlite)?;
        let mut total = 0u64;
        let mut complete = false;
        for line in lines {
            if complete {
                return Err("trailing archive data".into());
            }
            let v: Value = serde_json::from_str(&line?)?;
            if v.get("end") == Some(&Value::Bool(true)) {
                if v["rows"].as_u64() != Some(total) {
                    return Err("archive row count mismatch".into());
                }
                complete = true;
                continue;
            }
            total += 1;
            let table = v["table"].as_str().ok_or("missing table")?;
            if !TABLES.contains(&table) {
                return Err("unknown archive table".into());
            }
            let columns: Vec<String> = tx
                .prepare(&format!("SELECT * FROM {table} LIMIT 0"))
                .map_err(map_sqlite)?
                .column_names()
                .iter()
                .map(|s| s.to_string())
                .collect();
            if v["columns"] != json!(columns) {
                return Err("archive columns mismatch".into());
            }
            let values = v["values"].as_array().ok_or("missing values")?;
            if values.len() != columns.len() {
                return Err("archive values mismatch".into());
            }
            let values: Result<Vec<rusqlite::types::Value>, DunkError> = values
                .iter()
                .map(|v| {
                    Ok(match v {
                        Value::Null => rusqlite::types::Value::Null,
                        Value::String(s) => s.clone().into(),
                        Value::Number(n) => {
                            if let Some(n) = n.as_i64() {
                                n.into()
                            } else {
                                n.as_f64().ok_or("invalid archive number")?.into()
                            }
                        }
                        _ => return Err("invalid archive value".into()),
                    })
                })
                .collect();
            let placeholders = vec!["?"; columns.len()].join(",");
            tx.execute(
                &format!("INSERT INTO {table} VALUES ({placeholders})"),
                rusqlite::params_from_iter(values?),
            )
            .map_err(map_sqlite)?;
        }
        if !complete {
            return Err("truncated archive: missing end record".into());
        }
        let violations: i64 = tx
            .query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| {
                r.get(0)
            })
            .map_err(map_sqlite)?;
        if violations != 0 {
            return Err("archive foreign key violation".into());
        }
        tx.commit().map_err(map_sqlite)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(destination);
    }
    result
}
