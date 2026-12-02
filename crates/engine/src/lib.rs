//! Main relational engine crate

/// Provides functions for encoding & decoding a row to/from binary
pub mod row_interpreter;

pub mod catalog;
/// Errors exposed by the engine crate
pub mod errors;
