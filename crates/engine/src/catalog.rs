#![allow(unused)]

use crate::catalog_entries::{CatalogEntryError, Database, DatabaseBuilder};
use crate::errors::EngineError;
use shared::schemas::identifiers::{DatabaseId, ObjectId};
use shared::schemas::schema::Schema;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use thiserror::Error;

/// An in memory collection of all database objects
/// At startup, it gets populated by reading the user defined objects (databases, tables, etc.) from disk
/// System objects (master database, sys tables, etc.) are automatically populated at startup before reading user defined objects from disk.
/// Provides access to the underlying collection to retrieve objects by their ID or name.
/// Also responsible for providing IDs for new objects. Sys objects use hardcoded, well-defined IDs.
/// Eventual consistency with sys tables on disk. All information stored here is mirrored in the sys tables on disk.
#[derive(Debug)]
pub struct Catalog {
    /// All catalog maps live behind a single lock so that multimap updates are atomic for readers
    /// and check-then-insert sequences cannot race.
    state: RwLock<CatalogState>,
}

/// The lock-protected contents of the [`Catalog`].
#[derive(Debug)]
struct CatalogState {
    /// Databases are stored behind `Arc` so readers can take a snapshot and release the lock immediately.
    databases: HashMap<DatabaseId, Arc<Database>>,
    database_names: HashMap<String, DatabaseId>,
}

const MASTER_ID: ObjectId = 1;
const MASTER_NAME: &str = "master";

impl Catalog {
    /// Private constructor. Fills in catalog with all system objects
    fn new() -> Self {
        // The master database definition is hardcoded, so building it cannot fail.
        let master = Database::builder()
            .id(DatabaseId::new(MASTER_ID))
            .name(MASTER_NAME)
            .build()
            .expect("master database definition is valid");
        let mut dbs: HashMap<DatabaseId, Arc<Database>> = HashMap::new();
        dbs.insert(master.id(), Arc::new(master));

        let mut db_names: HashMap<String, DatabaseId> = HashMap::new();
        db_names.insert(MASTER_NAME.to_string(), DatabaseId::new(MASTER_ID));

        Self {
            state: RwLock::new(CatalogState {
                databases: dbs,
                database_names: db_names,
            }),
        }
    }

    /// Create a new database entity and add it to the catalog.
    ///
    /// Input: a valid, unique database name.
    /// Output: the ID of the newly created database
    ///
    /// Validates name is unique, returns error otherwise
    /// Database automatically added to internal catalog structures
    pub fn new_database(&self, db_name: String) -> Result<DatabaseId, EngineError> {
        // The uniqueness check and both inserts must happen under the same write guard,
        // otherwise two concurrent callers could both pass the check.
        let mut state = self.write_state();

        if state.database_names.contains_key(&db_name) {
            return Err(CatalogError::DuplicateDatabaseName(db_name).into());
        }

        let db_id = state.next_database_id();

        let db = Database::builder()
            .id(db_id)
            .name(db_name.clone())
            .build()?;

        match state.databases.entry(db_id) {
            Entry::Occupied(_) => return Err(CatalogError::DuplicateDatabaseId(db_id).into()),
            Entry::Vacant(slot) => {
                slot.insert(Arc::new(db));
            }
        }

        // Cannot fail: name uniqueness was checked above.
        state.database_names.insert(db_name, db_id);
        Ok(db_id)
    }

    // fn new_table(&mut self, db_id: DatabaseId, )

    /// Acquires the catalog state for reading.
    ///
    /// Panics if the lock is poisoned: a writer panicked mid-update, so the catalog state
    /// may be inconsistent and must not be used.
    fn read_state(&self) -> RwLockReadGuard<'_, CatalogState> {
        self.state
            .read()
            .expect("catalog lock poisoned; catalog state may be inconsistent")
    }

    /// Acquires the catalog state for writing.
    ///
    /// Panics if the lock is poisoned: a writer panicked mid-update, so the catalog state
    /// may be inconsistent and must not be used.
    fn write_state(&self) -> RwLockWriteGuard<'_, CatalogState> {
        self.state
            .write()
            .expect("catalog lock poisoned; catalog state may be inconsistent")
    }
}

impl CatalogState {
    fn next_database_id(&self) -> DatabaseId {
        let current = self
            .databases
            .keys()
            .max()
            .expect("No databases defined, including system databases. Corrupted state");
        current.next()
    }
}

impl Default for Catalog {
    fn default() -> Self {
        Self::new()
    }
}

/// Errors that appear during interacting with the catalog directly
#[derive(Error, Debug)]
pub enum CatalogError {
    /// Attempt to create a database with a duplicate name already present in the catalog
    #[error("Attempt to create a new database with duplicated name: {0}")]
    DuplicateDatabaseName(String),
    /// The catalog allocated a database ID that is already in use. Indicates corrupted catalog state.
    #[error("Database ID {0} is already in use in the catalog")]
    DuplicateDatabaseId(DatabaseId),
}
