use shared::schemas::identifiers::{DatabaseId, ObjectId};
use std::cmp::max;
use std::collections::HashMap;
use std::sync::RwLock;
use thiserror::Error;
use tracing_subscriber::registry::Data;

/// Responsible for providing IDs for objects within the server: new & existing database, table, index, other object IDs
#[derive(Debug)]
pub struct IdProvider {
    databases: RwLock<HashMap<String, DatabaseId>>,
    objects: RwLock<HashMap<String, (DatabaseId, ObjectId)>>,
}

impl IdProvider {
    pub fn new() -> Self {
        let master_db_id = DatabaseId::new(1);
        let mut databases: HashMap<String, DatabaseId> = HashMap::new();
        databases.insert("master".to_string(), master_db_id);

        let sys_tables_id: ObjectId = 1;
        let master_tables = [("sys_tables", (master_db_id, sys_tables_id))];

        let mut objects: HashMap<String, (DatabaseId, ObjectId)> = HashMap::new();

        for (table_name, (db_id, table_id)) in master_tables {
            objects.insert(table_name.to_string(), (db_id, table_id));
        }
        Self {
            databases: RwLock::new(databases),
            objects: RwLock::new(objects),
        }
    }

    /// Provide an ID for a new database.
    ///
    /// If no databases already defined, this is considered a corrupted state and an `IdErrors::NoDatabasesDefined' error is returned
    ///
    /// The catalog is checked for the presence of a database with the same name. If any is found, `IdErrors::NameAlreadyInUse` is returned.
    ///
    /// If the name is not duplicate, the ID of the new database is returned by incrementing the previously defined max ID
    pub fn new_database_id(&mut self, db_name: &str) -> Result<DatabaseId, IdErrors> {
        let mut dbs = self.databases.get_mut().unwrap();

        if dbs.contains_key(db_name) {
            return Err(IdErrors::NameAlreadyInUse {
                name: db_name.to_string(),
            });
        }

        let next_id = if let Some(current_max) = dbs.values().max() {
            current_max.next()
        } else {
            return Err(IdErrors::NoDatabasesDefined);
        };

        dbs.insert(db_name.to_string(), next_id);

        Ok(next_id)
    }

    /// Retrieves the ID of the database based on its name.
    /// Returns `Option<DatabaseId>`
    pub fn get_database_id(&self, db_name: &str) -> Option<DatabaseId> {
        self.databases.read().unwrap().get(db_name).cloned()
    }
}

#[derive(Debug, Error)]
pub enum IdErrors {
    #[error("Provided name {name} already in use ")]
    NameAlreadyInUse { name: String },
    #[error("Corrupted state: no databases already defined, including system database")]
    NoDatabasesDefined,
}
