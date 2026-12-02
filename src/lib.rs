//! siltdb: a single-node, vectorized OLAP SQL engine over Parquet files on
//! local disk or S3-compatible object storage, built on Apache DataFusion.

pub mod bench;
pub mod cache;
pub mod config;
pub mod engine;
pub mod server;
pub mod storage;
