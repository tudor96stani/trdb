#![allow(unused)]

use shared::schemas::identifiers::{DatabaseId, ObjectId};
use std::collections::HashMap;

/// An in memory representation of a database, containing the relevant metadata.
#[derive(Debug)]
pub struct Database {
    id: DatabaseId,
    name: String,
    tables: HashMap<ObjectId, Table>,
    table_names: HashMap<String, ObjectId>,
}

impl Database {
    /// Creates a new `Database` value
    pub fn new(id: DatabaseId, db_name: &str) -> Self {
        Self {
            id,
            name: db_name.to_string(),
            tables: HashMap::new(),
            table_names: HashMap::new(),
        }
    }

    /// Returns the `DatabaseId` of the current database value
    pub fn id(&self) -> DatabaseId {
        self.id
    }

    /// Returns the name of the current database value
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// An in memory representation of a table, containing the relevant metadata.
#[derive(Debug)]
pub struct Table {
    id: ObjectId,
    name: String,
}

impl Table {
    /// Constructs a new `Table` value
    pub fn new(id: ObjectId, name: String) -> Self {
        Self { id, name }
    }

    /// Returns the ID of the current table
    pub fn id(&self) -> ObjectId {
        self.id
    }

    /// Returns the name of the current table
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// An in memory collection of all database objects
/// At startup, it gets populated by reading the user defined objects (databases, tables, etc.) from disk
/// System objects (master database, sys tables, etc.) are automatically populated at startup before reading user defined objects from disk.
/// Provides access to the underlying collection to retrieve objects by their ID or name.
/// Also responsible for providing IDs for new objects. Sys objects use hardcoded, well defined IDs.
/// Eventual consistency with sys tables on disk. All information stored here is mirrored in the sys tables on disk.
#[derive(Debug)]
pub struct Catalog {
    databases: HashMap<DatabaseId, Database>,
    database_names: HashMap<String, DatabaseId>,
}

const MASTER_ID: ObjectId = 1;
const MASTER_NAME: &str = "master";

impl Catalog {
    /// Private constructor. Fills in catalog with all system objects
    fn new() -> Self {
        let master = Database::new(DatabaseId::new(MASTER_ID), MASTER_NAME);
        let mut dbs: HashMap<DatabaseId, Database> = HashMap::new();
        dbs.insert(master.id(), master);

        let mut db_names: HashMap<String, DatabaseId> = HashMap::new();
        db_names.insert(MASTER_NAME.to_string(), DatabaseId::new(MASTER_ID));

        Self {
            databases: dbs,
            database_names: db_names,
        }
    }
}

impl Default for Catalog {
    fn default() -> Self {
        Self::new()
    }
}
