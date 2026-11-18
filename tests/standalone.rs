use serde_json::{json, Value};
use sheep_recall::{api::Engine, archive};
use std::time::{Duration, Instant};
fn wait(e: &Engine) {
    let start = Instant::now();
    loop {
        let s = e.service().stats().unwrap();
        if s["queue"]["queued"] == 0 && s["queue"]["leased"] == 0 {
            assert_eq!(s["queue"]["failed"], 0);
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(10), "{s}");
        std::thread::sleep(Duration::from_millis(10));
    }
}
#[test]
fn ingest_browse_export_restore_and_single_owner() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("memory.db");
    let source = dir.path().join("fixture.jsonl");
    std::fs::write(&source,format!("{}\n{}\n",json!({"session_id":"retry-history","role":"user","text":"flux capacitor failed before retry","cwd":"/workspace/demo","timestamp":1700000000}),json!({"session_id":"retry-history","role":"assistant","text":"flux capacitor fixed after replacing cable","cwd":"/workspace/demo","timestamp":1700000001}))).unwrap();
    let e = Engine::open(&db).unwrap();
    assert!(Engine::open(&db).is_err());
    e.dispatch(
        "ingest",
        &json!({"path":source,"harness":"generic","project":"demo"}),
    )
    .unwrap();
    wait(&e);
    let result = e
        .dispatch(
            "search",
            &json!({"query":"flux capacitor","project":"demo"}),
        )
        .unwrap();
    assert!(!result["hits"].as_array().unwrap().is_empty());
    let id = result["hits"][0]["chunk_id"].as_i64().unwrap();
    let citation = result["hits"][0]["citation"].clone();
    let passage = e.dispatch("passage", &json!({"chunk_id":id})).unwrap();
    assert_eq!(passage["chunks"].as_array().unwrap().len(), 2);
    assert_eq!(
        e.dispatch(
            "session",
            &json!({"session_id":"retry-history","limit":1,"offset":1})
        )
        .unwrap()["chunks"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    e.dispatch(
        "ingest",
        &json!({"path":source,"harness":"generic","project":"demo"}),
    )
    .unwrap();
    wait(&e);
    assert_eq!(e.service().stats().unwrap()["chunks"], 2);
    let snapshot = dir.path().join("snapshot.db");
    archive::backup(&db, &snapshot).unwrap();
    assert!(archive::backup(&db, &snapshot).is_err());
    let export = dir.path().join("export.jsonl");
    archive::export(&db, &export).unwrap();
    let restored = dir.path().join("restored.db");
    archive::import(&export, &restored).unwrap();
    let restored = Engine::open(&restored).unwrap();
    assert_eq!(
        restored
            .dispatch("passage", &json!({"chunk_id":id}))
            .unwrap(),
        passage
    );
    assert_eq!(
        restored
            .dispatch("search", &json!({"query":"flux capacitor"}))
            .unwrap()["hits"][0]["citation"],
        citation
    );
    drop(e);
    let reopened = Engine::open(&db).unwrap();
    assert_eq!(reopened.service().stats().unwrap()["chunks"], 2);
}
#[test]
fn import_rejects_invalid_tables_without_publishing_a_database() {
    let d = tempfile::tempdir().unwrap();
    let archive = d.path().join("bad.jsonl");
    std::fs::write(&archive,"{\"format\":\"sheep-recall\",\"version\":1}\n{\"table\":\"sessions; DROP TABLE chunks\"}\n").unwrap();
    let db = d.path().join("bad.db");
    assert!(archive::import(&archive, &db).is_err());
    assert!(!db.exists());
}
#[test]
fn mcp_initialize_discover_search_and_notifications() {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let d = tempfile::tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_sheep-recall"))
        .args(["--db", d.path().join("memory.db").to_str().unwrap(), "mcp"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    for v in [
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
        json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"memory_search","arguments":{"query":"past failure"}}}),
    ] {
        writeln!(input, "{v}").unwrap();
    }
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let values: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(values.len(), 3);
    assert_eq!(values[0]["result"]["serverInfo"]["name"], "sheep-recall");
    assert_eq!(values[1]["result"]["tools"].as_array().unwrap().len(), 9);
    assert_eq!(values[2]["result"]["isError"], false);
}

#[test]
fn http_auth_remote_cli_and_restart() {
    use std::process::{Command, Stdio};
    struct Child(std::process::Child);
    impl Drop for Child {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("http.db");
    let reservation = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    drop(reservation);
    let token = "test-only-not-a-production-secret-12345678";
    let mut child = Child(
        Command::new(env!("CARGO_BIN_EXE_sheep-recall"))
            .args([
                "--db",
                db.to_str().unwrap(),
                "serve",
                "--listen",
                &address.to_string(),
            ])
            .env("SHEEP_RECALL_TOKEN", token)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let http = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let base = format!("http://{address}");
    let start = Instant::now();
    loop {
        if let Ok(r) = http
            .post(format!("{base}/v1/status"))
            .json(&json!({}))
            .send()
        {
            assert_eq!(r.status(), 401);
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(30));
    }
    assert_eq!(
        http.post(format!("{base}/v1/status"))
            .bearer_auth("wrong")
            .json(&json!({}))
            .send()
            .unwrap()
            .status(),
        401
    );
    let source = dir.path().join("pilot.jsonl");
    std::fs::write(
        &source,
        format!(
            "{}\n",
            json!({"session_id":"pilot","role":"user","text":"pilot narwhal","cwd":"/workspace/pilot"})
        ),
    )
    .unwrap();
    let receipt: Value = http
        .post(format!("{base}/v1/ingest"))
        .bearer_auth(token)
        .json(&json!({"harness":"generic","path":source,"project":"pilot"}))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert!(receipt["queue_id"].is_number());
    let started = Instant::now();
    loop {
        let status: Value = http
            .post(format!("{base}/v1/status"))
            .bearer_auth(token)
            .json(&json!({}))
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .unwrap();
        if status["chunks"].as_u64().unwrap() > 0 {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(10), "{status}");
        std::thread::sleep(Duration::from_millis(30));
    }
    let result: Value = http
        .post(format!("{base}/v1/search"))
        .bearer_auth(token)
        .json(&json!({"query":"narwhal","project":"pilot"}))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert!(!result["hits"].as_array().unwrap().is_empty(), "{result}");
    let status: Value = http
        .post(format!("{base}/v1/status"))
        .bearer_auth(token)
        .json(&json!({}))
        .send()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(status["ok"], true);
    let output = Command::new(env!("CARGO_BIN_EXE_sheep-recall"))
        .args(["--server", &base, "status"])
        .env("SHEEP_RECALL_TOKEN", token)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(Engine::open(&db).is_err());
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let e = Engine::open(&db).unwrap();
    e.service().start().unwrap();
    assert_eq!(e.service().status().unwrap()["ok"], true);
}

#[test]
fn truncated_archive_is_not_accepted_as_a_successful_empty_import() {
    let d = tempfile::tempdir().unwrap();
    let source = d.path().join("truncated.jsonl");
    let target = d.path().join("target.db");
    std::fs::write(&source, "{\"format\":\"sheep-recall\",\"version\":1}\n").unwrap();
    assert!(archive::import(&source, &target)
        .unwrap_err()
        .to_string()
        .contains("truncated"));
    assert!(!target.exists());
}

#[test]
fn exclusive_new_owner_recovers_even_unexpired_crash_lease() {
    use sheep_recall::{db::open_writer, memory::ingest};
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("restart.db");
    let source = d.path().join("source.jsonl");
    std::fs::write(
        &source,
        format!(
            "{}\n",
            json!({"session_id":"crash","role":"user","text":"remember the crash recovery"})
        ),
    )
    .unwrap();
    {
        let mut db = open_writer(&path).unwrap();
        ingest::apply_full_schema(&db).unwrap();
        ingest::enqueue(&mut db, source.to_str().unwrap(), Some("generic"), None).unwrap();
        ingest::claim_next(&mut db, 3600.0).unwrap().unwrap();
    }
    let e = Engine::open(&path).unwrap();
    e.service().start().unwrap();
    wait(&e);
    assert_eq!(e.service().stats().unwrap()["chunks"], 1);
}
