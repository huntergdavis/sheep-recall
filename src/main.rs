use clap::{Parser, Subcommand};
use serde_json::{json, Value};
use sheep_recall::{api::Engine, archive, error::DunkError, memory::backfill};
use std::{
    io::{BufRead, Write},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

#[derive(Parser)]
#[command(version, about = "Fast local shared memory for coding agents")]
struct Args {
    #[arg(long, env = "SHEEP_RECALL_DB", global = true)]
    db: Option<PathBuf>,
    #[arg(long, env = "SHEEP_RECALL_SERVER", global = true)]
    server: Option<String>,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Serve authenticated v1 HTTP; only loopback listeners are allowed.
    Serve {
        #[arg(long, default_value = "127.0.0.1:7433")]
        listen: std::net::SocketAddr,
        #[arg(long)]
        discover_home: Option<PathBuf>,
    },
    /// Serve MCP over stdin/stdout. Use --server for a shared running service.
    Mcp,
    Search {
        query: String,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        harness: Option<String>,
        #[arg(long)]
        since: Option<f64>,
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    Recall {
        query: String,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        harness: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    Context {
        query: String,
        #[arg(long, default_value_t = 5)]
        sessions: usize,
    },
    Status,
    Projects,
    Sessions {
        #[arg(long)]
        project: Option<String>,
        #[arg(long, default_value_t = 0)]
        offset: usize,
    },
    Session {
        session_id: String,
        #[arg(long, default_value_t = 0)]
        offset: usize,
    },
    Passage {
        chunk_id: i64,
        #[arg(long, default_value_t = 2)]
        around: usize,
    },
    Ingest {
        path: PathBuf,
        #[arg(long)]
        harness: Option<String>,
        #[arg(long)]
        project: Option<String>,
    },
    /// Discover and enqueue supported histories; local mode waits for ingestion.
    Discover {
        home: PathBuf,
    },
    /// Copy a SQLite snapshot, including committed WAL data. Destination must not exist.
    Backup {
        destination: PathBuf,
    },
    /// Export a portable v1 JSONL snapshot. Destination must not exist.
    Export {
        destination: PathBuf,
    },
    /// Import a portable archive into a NEW database selected with --db.
    Import {
        source: PathBuf,
    },
}
#[derive(Clone)]
enum Client {
    Local(Arc<Engine>),
    Remote {
        url: String,
        token: String,
        client: reqwest::blocking::Client,
    },
}
impl Client {
    fn call(&self, op: &str, p: Value) -> Result<Value, DunkError> {
        match self {
            Self::Local(e) => e.dispatch(op, &p),
            Self::Remote { url, token, client } => {
                let r = client
                    .post(format!("{}/v1/{op}", url.trim_end_matches('/')))
                    .bearer_auth(token)
                    .json(&p)
                    .send()
                    .map_err(|e| DunkError::Unavailable(e.to_string()))?;
                let status = r.status();
                let value: Value = r
                    .json()
                    .map_err(|e| DunkError::Unavailable(e.to_string()))?;
                if !status.is_success() {
                    return Err(DunkError::Refused(
                        value["error"]
                            .as_str()
                            .unwrap_or("server refused request")
                            .into(),
                    ));
                }
                Ok(value)
            }
        }
    }
}
fn token() -> Result<String, DunkError> {
    let t = std::env::var("SHEEP_RECALL_TOKEN")
        .map_err(|_| DunkError::Refused("SHEEP_RECALL_TOKEN is required for HTTP".into()))?;
    if t.len() < 32 {
        return Err("SHEEP_RECALL_TOKEN must have at least 32 characters".into());
    }
    Ok(t)
}
fn database(args: &Args) -> PathBuf {
    args.db.clone().unwrap_or_else(|| {
        PathBuf::from(std::env::var("XDG_DATA_HOME").unwrap_or_else(|_| {
            format!(
                "{}/.local/share",
                std::env::var("HOME").unwrap_or_else(|_| ".".into())
            )
        }))
        .join("sheep-recall/memory.db")
    })
}
fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(e.exit_code());
    }
}
fn run() -> Result<(), DunkError> {
    let args = Args::parse();
    let db = database(&args);
    match &args.command {
        Command::Backup { destination } => return archive::backup(&db, destination),
        Command::Export { destination } => return archive::export(&db, destination),
        Command::Import { source } => return archive::import(source, &db),
        _ => {}
    }
    let client = if let Some(url) = &args.server {
        if matches!(args.command, Command::Serve { .. }) {
            return Err("serve cannot use --server".into());
        }
        let parsed = reqwest::Url::parse(url)
            .map_err(|_| DunkError::Refused("invalid server URL".into()))?;
        if parsed.scheme() != "https"
            && !(parsed.scheme() == "http"
                && matches!(parsed.host_str(), Some("127.0.0.1" | "localhost" | "[::1]")))
        {
            return Err(
                "remote connections require HTTPS; HTTP is allowed only on loopback".into(),
            );
        }
        Client::Remote {
            url: url.clone(),
            token: token()?,
            client: reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(60))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|e| DunkError::Unavailable(e.to_string()))?,
        }
    } else {
        Client::Local(Arc::new(Engine::open(&db)?))
    };
    let (op, p) = match args.command {
        Command::Serve {
            listen,
            discover_home,
        } => {
            if let Client::Local(e) = client {
                return serve(e, listen, discover_home);
            }
            unreachable!()
        }
        Command::Mcp => return mcp(client),
        Command::Search {
            query,
            project,
            harness,
            since,
            limit,
        } => (
            "search",
            json!({"query":query,"project":project,"harness":harness,"since":since,"limit":limit}),
        ),
        Command::Recall {
            query,
            project,
            harness,
            limit,
        } => (
            "recall",
            json!({"query":query,"project":project,"harness":harness,"limit":limit}),
        ),
        Command::Context { query, sessions } => {
            ("context", json!({"query":query,"sessions":sessions}))
        }
        Command::Status => ("status", json!({})),
        Command::Projects => ("projects", json!({})),
        Command::Sessions { project, offset } => {
            ("sessions", json!({"project":project,"offset":offset}))
        }
        Command::Session { session_id, offset } => {
            ("session", json!({"session_id":session_id,"offset":offset}))
        }
        Command::Passage { chunk_id, around } => {
            ("passage", json!({"chunk_id":chunk_id,"around":around}))
        }
        Command::Ingest {
            path,
            harness,
            project,
        } => (
            "ingest",
            json!({"path":path,"harness":harness,"project":project}),
        ),
        Command::Discover { home } => {
            let mut receipts = Vec::new();
            for p in backfill::memory_sources(&home)? {
                receipts.push(client.call("ingest", json!({"path":p}))?);
            }
            wait_local(&client)?;
            println!("{}", json!({"receipts":receipts}));
            return Ok(());
        }
        _ => unreachable!(),
    };
    let result = client.call(op, p)?;
    if op == "ingest" {
        wait_local(&client)?;
    }
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}
fn wait_local(client: &Client) -> Result<(), DunkError> {
    if let Client::Local(e) = client {
        loop {
            let s = e.service().stats()?;
            if s["queue"]["queued"].as_i64().unwrap_or(0)
                + s["queue"]["leased"].as_i64().unwrap_or(0)
                == 0
            {
                if s["queue"]["failed"].as_i64().unwrap_or(0) > 0 {
                    return Err("ingestion has failed sources; inspect status".into());
                }
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    Ok(())
}

type IngestRequest = (
    Value,
    tokio::sync::oneshot::Sender<Result<Value, DunkError>>,
);

#[derive(Clone)]
struct HttpState {
    ingest: tokio::sync::mpsc::Sender<IngestRequest>,
    engine: Arc<Engine>,
    token: String,
}
async fn handle(
    axum::extract::State(state): axum::extract::State<HttpState>,
    axum::extract::Path(op): axum::extract::Path<String>,
    headers: axum::http::HeaderMap,
    axum::Json(p): axum::Json<Value>,
) -> (axum::http::StatusCode, axum::Json<Value>) {
    use axum::http::StatusCode;
    // No cookie auth and no CORS: browsers cannot silently submit ambient credentials.
    if headers.get("authorization").and_then(|v| v.to_str().ok())
        != Some(format!("Bearer {}", state.token).as_str())
    {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({"error":"unauthorized"})),
        );
    }
    let result = if op == "ingest" {
        let (reply, result) = tokio::sync::oneshot::channel();
        if state.ingest.send((p, reply)).await.is_err() {
            Err(())
        } else {
            result.await.map_err(|_| ())
        }
    } else {
        tokio::task::spawn_blocking(move || state.engine.dispatch(&op, &p))
            .await
            .map_err(|_| ())
    };
    match result {
        Ok(Ok(v)) => (StatusCode::OK, axum::Json(v)),
        Ok(Err(e)) => (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"error":e.to_string(),"retryable":e.retryable()})),
        ),
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"error":"worker failed"})),
        ),
    }
}
fn serve(
    engine: Arc<Engine>,
    listen: std::net::SocketAddr,
    home: Option<PathBuf>,
) -> Result<(), DunkError> {
    if !listen.ip().is_loopback() {
        return Err(
            "bind to loopback and use an authenticated TLS reverse proxy for remote access".into(),
        );
    }
    let token = token()?;
    engine.service().start()?;
    let stop = Arc::new(AtomicBool::new(false));
    let scanner=home.map(|home|{let e=engine.clone();let stop=stop.clone();std::thread::spawn(move||{let mut seen=std::collections::HashMap::new();while !stop.load(Ordering::Relaxed){match backfill::memory_sources(&home){Ok(paths)=>for path in paths{if stop.load(Ordering::Relaxed){break;}let signature=source_signature(&path);
                if seen.get(&path)==Some(&signature){continue;}
                let pending=e.service().read_pool().with(|db|db.query_row("SELECT COUNT(*) FROM ingest_queue q JOIN sources s ON s.id=q.source_id WHERE s.path=? AND q.state IN ('queued','leased')",[path.to_string_lossy().as_ref()],|r|r.get::<_,i64>(0)).map_err(sheep_recall::db::map_sqlite));
                if !matches!(pending,Ok(0)){continue;}
                match e.service().enqueue_discovered(&path.to_string_lossy()){Ok(_)=>{seen.insert(path,signature);},Err(err)=>eprintln!("discovery: {err}")}
            },Err(err)=>eprintln!("discovery: {err}")};for _ in 0..300{if stop.load(Ordering::Relaxed){break;}std::thread::sleep(Duration::from_millis(100));}}})});
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    // The SQLite writer requires a standard thread outside every Tokio runtime,
    // including Tokio's blocking pool. Read requests keep their existing parallelism.
    let (ingest, mut requests) = tokio::sync::mpsc::channel::<IngestRequest>(32);
    let ingest_engine = engine.clone();
    let writer = std::thread::spawn(move || {
        while let Some((input, reply)) = requests.blocking_recv() {
            let _ = reply.send(ingest_engine.dispatch("ingest", &input));
        }
    });
    let result = runtime.block_on(async {
        let app = axum::Router::new()
            .route("/v1/{operation}", axum::routing::post(handle))
            .layer(axum::extract::DefaultBodyLimit::max(1024 * 1024))
            .with_state(HttpState {
                engine: engine.clone(),
                token,
                ingest,
            });
        let listener = tokio::net::TcpListener::bind(listen).await?;
        eprintln!("sheep-recall listening on {listen}");
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let mut term =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                        .expect("signal handler");
                tokio::select! {_=tokio::signal::ctrl_c()=>{},_=term.recv()=>{}}
            })
            .await
    });
    let writer_result = writer.join();
    stop.store(true, Ordering::Relaxed);
    if let Some(thread) = scanner {
        let _ = thread.join();
    }
    engine.service().stop_and_join()?;
    writer_result
        .map_err(|_| DunkError::Unavailable("ingest thread stopped unexpectedly".into()))?;
    result.map_err(Into::into)
}
fn mcp(client: Client) -> Result<(), DunkError> {
    if let Client::Local(engine) = &client {
        engine.service().start()?;
    }
    let mut out = std::io::stdout().lock();
    for line in std::io::stdin().lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let request: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(_) => {
                writeln!(
                    out,
                    "{}",
                    json!({"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}})
                )?;
                out.flush()?;
                continue;
            }
        };
        let Some(id) = request.get("id") else {
            continue;
        };
        let method = request["method"].as_str().unwrap_or("");
        let result = match method {
            "initialize" => Ok(
                json!({"protocolVersion":"2024-11-05","capabilities":{"tools":{}},"serverInfo":{"name":"sheep-recall","version":env!("CARGO_PKG_VERSION")}}),
            ),
            "ping" => Ok(json!({})),
            "tools/list" => Ok(json!({"tools":tools()})),
            "tools/call" => {
                let name = request["params"]["name"].as_str().unwrap_or("");
                let op = name.strip_prefix("memory_").unwrap_or("");
                if ![
                    "search", "recall", "context", "status", "projects", "sessions", "session",
                    "passage", "ingest",
                ]
                .contains(&op)
                {
                    Err((-32602, "Unknown tool".to_owned()))
                } else {
                    let args = request["params"]
                        .get("arguments")
                        .cloned()
                        .unwrap_or(json!({}));
                    match client.call(op, args) {
                        Ok(v) => Ok(
                            json!({"content":[{"type":"text","text":serde_json::to_string(&v)?}],"isError":false}),
                        ),
                        Err(e) => Ok(
                            json!({"content":[{"type":"text","text":e.to_string()}],"isError":true}),
                        ),
                    }
                }
            }
            _ => Err((-32601, "Method not found".into())),
        };
        let response = match result {
            Ok(v) => json!({"jsonrpc":"2.0","id":id,"result":v}),
            Err((code, message)) => {
                json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
            }
        };
        writeln!(out, "{response}")?;
        out.flush()?;
    }
    Ok(())
}
fn tools() -> Vec<Value> {
    let schema = json!({"type":"object","properties":{"query":{"type":"string"},"project":{"type":"string"},"harness":{"type":"string"},"since":{"type":"number"},"limit":{"type":"integer","minimum":1,"maximum":200},"offset":{"type":"integer","minimum":0},"sessions":{"type":"integer","minimum":1,"maximum":50},"session_id":{"type":"string"},"chunk_id":{"type":"integer"},"around":{"type":"integer","minimum":0,"maximum":20},"path":{"type":"string"}},"additionalProperties":false});
    [("search","Search historical agent sessions; cite results and inspect surrounding passages before reuse."),("recall","Search history with project, harness and time filters."),("context","Get compact historical context before debugging or retrying work."),("status","Inspect memory ingestion health and freshness."),("projects","Browse indexed projects."),("sessions","Browse sessions by project or harness."),("session","Read a session page."),("passage","Read a citation with surrounding context."),("ingest","Queue a local session source for indexing.")].into_iter().map(|(name,description)|{let mut schema=schema.clone();let required=match name{"search"|"recall"|"context"=>vec!["query"],"session"=>vec!["session_id"],"passage"=>vec!["chunk_id"],"ingest"=>vec!["path"],_=>vec![]};schema["required"]=json!(required);json!({"name":format!("memory_{name}"),"description":description,"inputSchema":schema,"annotations":{"readOnlyHint":name!="ingest","destructiveHint":false,"openWorldHint":false}})}).collect()
}

fn source_signature(path: &std::path::Path) -> Vec<(u64, Option<std::time::SystemTime>)> {
    [
        path.to_path_buf(),
        PathBuf::from(format!("{}-wal", path.display())),
    ]
    .iter()
    .map(|p| {
        std::fs::metadata(p)
            .map(|m| (m.len(), m.modified().ok()))
            .unwrap_or((0, None))
    })
    .collect()
}
