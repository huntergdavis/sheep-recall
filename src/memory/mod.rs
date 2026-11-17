//! Extracted historical-session memory engine. See ORIGIN for provenance.

pub mod ingest;
pub mod ingestor;
pub mod jsonl;
pub mod pure;
pub mod queries;
pub mod recall;
pub mod service;
pub mod sources;

pub use pure::{
    chunk_text, fts_query, fts_tokens, make_snippet, redact, DEFAULT_CHUNK_CHARS,
    DEFAULT_OVERLAP_CHARS,
};

#[cfg(test)]
mod behaviour_tests;

pub mod backfill;
