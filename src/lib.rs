//! siltdb: a single-node, vectorized OLAP SQL engine over Parquet files and
//! Iceberg tables on local disk or in object storage, built on Apache
//! DataFusion.

pub mod bench;
pub mod cache;
pub mod config;
pub mod engine;
pub mod iceberg;
pub mod server;
pub mod storage;
