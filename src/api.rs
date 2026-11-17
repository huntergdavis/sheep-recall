//! Stable v1 API shared by CLI, HTTP and MCP. No DS daemon dependency.
use crate::{
    db::map_sqlite,
    error::DunkError,
    memory::{recall::Filters, service::MemoryService},
};
use fs2::FileExt;
use serde_json::{json, Value};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::{
    fs::{File, OpenOptions},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

pub struct Engine {
    service: Arc<MemoryService>,
    _lock: File,
}
impl Engine {
    /// Borrow the service without allowing its writer to outlive the owner lock.
    pub fn service(&self) -> &MemoryService {
        &self.service
    }
    pub fn open(path: &Path) -> Result<Self, DunkError> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::create_dir_all(parent)?;
        let path = if path.exists() {
            path.canonicalize()?
        } else {
            parent
                .canonicalize()?
                .join(path.file_name().ok_or("database filename required")?)
        };
        // Never attach a second writer to the production DS database.
        if let Ok(home) = std::env::var("HOME") {
            let production = PathBuf::from(home).join(".config/dunkingsheep/memory.db");
            if production.canonicalize().ok().as_ref() == Some(&path) {
                return Err(
                    "Use a backup of DS memory.db; direct production access is refused".into(),
                );
            }
        }
        let lock = OpenOptions::new()
            .create(true)
            .mode(0o600)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.with_extension("owner.lock"))?;
        lock.try_lock_exclusive().map_err(|_| {
            DunkError::Refused(
                "database already owned; use --server to connect to its service".into(),
            )
        })?;
        let service = Arc::new(MemoryService::create_at_start(
            &path,
            4,
            Duration::from_millis(100),
            Duration::from_millis(100),
        )?);
        service.recover_orphaned_at_start()?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
        Ok(Self {
            service,
            _lock: lock,
        })
    }
    pub fn dispatch(&self, method: &str, p: &Value) -> Result<Value, DunkError> {
        let limit = p
            .get("limit")
            .and_then(Value::as_u64)
            .unwrap_or(20)
            .clamp(1, 200) as usize;
        let offset = p
            .get("offset")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            .min((i64::MAX - 200) as u64) as i64;
        let string = |key: &str| p.get(key).and_then(Value::as_str);
        match method {
            "search"|"recall" => {
                let query=string("query").ok_or("query required")?;
                let hits=self.service.recall_typed(query,limit,&Filters{project:string("project").map(str::to_owned),harness:string("harness").map(str::to_owned),since:p.get("since").and_then(Value::as_f64)},1200)?;
                let hits:Vec<Value>=hits.into_iter().map(|h|{ let id=h.chunk_id; let mut v=serde_json::to_value(h).expect("hit");v["citation"]=json!(format!("sheep-recall:chunk:{id}"));v }).collect();
                Ok(json!({"api_version":1,"hits":hits}))
            }
            "context" => self.service.context(string("query").ok_or("query required")?,p.get("sessions").and_then(Value::as_i64).unwrap_or(5).clamp(1,50),2),
            "status"|"stats" => self.service.status(),
            "ingest" => { let r=self.service.enqueue_receipt(string("path").ok_or("path required")?,string("harness"),string("project"))?; self.service.start()?; Ok(json!({"source_id":r.source_id,"queue_id":r.queue_id,"path":r.path,"harness":r.harness,"project":r.project})) }
            "projects" => self.service.read_pool().with(|db| {
                let mut s=db.prepare("SELECT project,COUNT(*),MAX(updated_at) FROM sessions GROUP BY project ORDER BY project LIMIT ? OFFSET ?").map_err(map_sqlite)?;
                let rows=s.query_map([limit as i64,offset],|r|Ok(json!({"project":r.get::<_,Option<String>>(0)?,"sessions":r.get::<_,i64>(1)?,"updated_at":r.get::<_,Option<f64>>(2)?}))).map_err(map_sqlite)?.collect::<Result<Vec<_>,_>>().map_err(map_sqlite)?;
                Ok(json!({"projects":rows,"offset":offset}))
            }),
            "sessions" => self.service.read_pool().with(|db| {
                let mut s=db.prepare("SELECT id,harness,project,cwd,title,started_at,updated_at FROM sessions WHERE (?1 IS NULL OR project=?1) AND (?2 IS NULL OR harness=?2) ORDER BY updated_at DESC,id LIMIT ?3 OFFSET ?4").map_err(map_sqlite)?;
                let rows=s.query_map(rusqlite::params![string("project"),string("harness"),limit as i64,offset],|r|Ok(json!({"id":r.get::<_,String>(0)?,"harness":r.get::<_,String>(1)?,"project":r.get::<_,Option<String>>(2)?,"cwd":r.get::<_,Option<String>>(3)?,"title":r.get::<_,Option<String>>(4)?,"started_at":r.get::<_,Option<f64>>(5)?,"updated_at":r.get::<_,Option<f64>>(6)?}))).map_err(map_sqlite)?.collect::<Result<Vec<_>,_>>().map_err(map_sqlite)?;
                Ok(json!({"sessions":rows,"offset":offset}))
            }),
            "session"|"passage" => self.service.read_pool().with(|db| {
                let (id,start,end)=if method=="passage" {
                    let id=p.get("chunk_id").and_then(Value::as_i64).ok_or("chunk_id required")?;
                    let (sid,ordinal):(String,i64)=db.query_row("SELECT session_id,(SELECT COUNT(*) FROM chunks c WHERE c.session_id=chunks.session_id AND c.id<chunks.id) FROM chunks WHERE id=?",[id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(map_sqlite)?;
                    let around=p.get("around").and_then(Value::as_i64).unwrap_or(2).clamp(0,20);
                    (sid,(ordinal-around).max(0),ordinal+around+1)
                } else { (string("session_id").ok_or("session_id required")?.to_owned(),offset,offset+limit as i64) };
                let mut s=db.prepare("SELECT id,ordinal,role,kind,text,created_at,metadata FROM chunks WHERE session_id=?1 ORDER BY id LIMIT ?3 OFFSET ?2").map_err(map_sqlite)?;
                let rows=s.query_map(rusqlite::params![id,start,(end-start).min(200)],|r|{let cid:i64=r.get(0)?;Ok(json!({"chunk_id":cid,"citation":format!("sheep-recall:chunk:{cid}"),"ordinal":r.get::<_,i64>(1)?,"role":r.get::<_,Option<String>>(2)?,"kind":r.get::<_,Option<String>>(3)?,"text":r.get::<_,String>(4)?,"created_at":r.get::<_,Option<f64>>(5)?,"metadata":r.get::<_,Option<String>>(6)?}))}).map_err(map_sqlite)?.collect::<Result<Vec<_>,_>>().map_err(map_sqlite)?;
                Ok(json!({"session_id":id,"chunks":rows,"start":start,"end":end}))
            }),
            _=>Err(format!("unknown operation: {method}").into()),
        }
    }
}
