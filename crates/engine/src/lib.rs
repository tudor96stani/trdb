//! Main relational engine crate

/// Provides functions for encoding & decoding a row to/from binary
pub mod row_interpreter;

/// In memory catalog of all database objects
pub mod catalog;
/// In memory representations of catalog objects (databases, tables)
pub mod catalog_entries;
/// Errors exposed by the engine crate
pub mod errors;
