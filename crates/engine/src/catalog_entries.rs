#![allow(unused)]

use shared::schemas::identifiers::{DatabaseId, ObjectId};
use std::collections::HashMap;
use thiserror::Error;

/// Validation failure when building a catalog entry (`Database` or `Table`).
#[derive(Debug, Error, PartialEq, Eq)]
pub enum CatalogEntryError {
    /// A required field was not supplied to the builder.
    #[error("missing required field: {field}")]
    MissingField {
        /// Name of the missing field.
        field: String,
    },
    /// Two tables supplied to a database share the same ID.
    #[error("duplicate table ID: {table_id}")]
    DuplicateTableId {
        /// Repeated table ID.
        table_id: ObjectId,
    },
    /// Two tables supplied to a database share the same name.
    #[error("duplicate table name: {name}")]
    DuplicateTableName {
        /// Repeated table name.
        name: String,
    },
}

/// An in memory representation of a database, containing the relevant metadata.
#[derive(Debug)]
pub struct Database {
    id: DatabaseId,
    name: String,
    tables: HashMap<ObjectId, Table>,
    table_names: HashMap<String, ObjectId>,
}

impl Database {
    /// Creates a `DatabaseBuilder` to be used to generate a new `Database` value
    pub fn builder() -> DatabaseBuilder {
        DatabaseBuilder::new()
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

/// A builder of a `Database`
#[derive(Debug)]
pub struct DatabaseBuilder {
    id: Option<DatabaseId>,
    name: Option<String>,
    tables: Vec<Table>,
}

impl DatabaseBuilder {
    /// Creates a new `DatabaseBuilder` - not to be used externally. Invoke the `builder()` method on `Database`
    fn new() -> Self {
        Self {
            id: None,
            name: None,
            tables: Vec::new(),
        }
    }

    /// Sets the ID of the database. Required.
    pub fn id(mut self, id: DatabaseId) -> Self {
        self.id = Some(id);
        self
    }

    /// Sets the name of the database. Required.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Adds a table to the database.
    ///
    /// Validation is performed by [`Self::build`].
    pub fn table(mut self, table: Table) -> Self {
        self.tables.push(table);
        self
    }

    /// Builds the `Database` value, validating that the ID and name are set
    /// and that no two tables share an ID or a name.
    pub fn build(self) -> Result<Database, CatalogEntryError> {
        let id = self.id.ok_or_else(|| missing("id"))?;
        let name = self.name.ok_or_else(|| missing("name"))?;

        let mut tables = HashMap::with_capacity(self.tables.len());
        let mut table_names = HashMap::with_capacity(self.tables.len());
        for table in self.tables {
            if tables.contains_key(&table.id()) {
                return Err(CatalogEntryError::DuplicateTableId {
                    table_id: table.id(),
                });
            }
            if table_names.contains_key(table.name()) {
                return Err(CatalogEntryError::DuplicateTableName {
                    name: table.name().to_string(),
                });
            }
            table_names.insert(table.name().to_string(), table.id());
            tables.insert(table.id(), table);
        }

        Ok(Database {
            id,
            name,
            tables,
            table_names,
        })
    }
}

/// An in memory representation of a table, containing the relevant metadata.
#[derive(Debug)]
pub struct Table {
    id: ObjectId,
    name: String,
}

impl Table {
    /// Creates a `TableBuilder` to be used to generate a new `Table` value
    pub fn builder() -> TableBuilder {
        TableBuilder::new()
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

/// A builder of a `Table`
#[derive(Debug)]
pub struct TableBuilder {
    id: Option<ObjectId>,
    name: Option<String>,
}

impl TableBuilder {
    /// Creates a new `TableBuilder` - not to be used externally. Invoke the `builder()` method on `Table`
    fn new() -> Self {
        Self {
            id: None,
            name: None,
        }
    }

    /// Sets the ID of the table. Required.
    pub fn id(mut self, id: ObjectId) -> Self {
        self.id = Some(id);
        self
    }

    /// Sets the name of the table. Required.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Builds the `Table` value, validating that the ID and name are set.
    pub fn build(self) -> Result<Table, CatalogEntryError> {
        Ok(Table {
            id: self.id.ok_or_else(|| missing("id"))?,
            name: self.name.ok_or_else(|| missing("name"))?,
        })
    }
}

fn missing(field: &str) -> CatalogEntryError {
    CatalogEntryError::MissingField {
        field: field.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(id: ObjectId, name: &str) -> Table {
        Table::builder().id(id).name(name).build().unwrap()
    }

    fn missing_field(field: &str) -> CatalogEntryError {
        CatalogEntryError::MissingField {
            field: field.to_string(),
        }
    }

    #[test]
    fn table_builder_sets_all_fields() {
        let table = Table::builder().id(7).name("users").build().unwrap();

        assert_eq!(table.id(), 7);
        assert_eq!(table.name(), "users");
    }

    #[test]
    fn table_builder_fails_without_id() {
        let err = Table::builder().name("users").build().unwrap_err();

        assert_eq!(err, missing_field("id"));
    }

    #[test]
    fn table_builder_fails_without_name() {
        let err = Table::builder().id(7).build().unwrap_err();

        assert_eq!(err, missing_field("name"));
    }

    #[test]
    fn database_builder_without_tables() {
        let db = Database::builder()
            .id(DatabaseId::new(2))
            .name("shop")
            .build()
            .unwrap();

        assert_eq!(db.id(), DatabaseId::new(2));
        assert_eq!(db.name(), "shop");
        assert!(db.tables.is_empty());
        assert!(db.table_names.is_empty());
    }

    #[test]
    fn database_builder_indexes_tables_by_id_and_name() {
        let db = Database::builder()
            .id(DatabaseId::new(2))
            .name("shop")
            .table(table(10, "users"))
            .table(table(11, "orders"))
            .build()
            .unwrap();

        assert_eq!(db.tables.len(), 2);
        assert_eq!(db.tables[&10].name(), "users");
        assert_eq!(db.tables[&11].name(), "orders");
        assert_eq!(db.table_names.len(), 2);
        assert_eq!(db.table_names["users"], 10);
        assert_eq!(db.table_names["orders"], 11);
    }

    #[test]
    fn database_builder_fails_without_id() {
        let err = Database::builder().name("shop").build().unwrap_err();

        assert_eq!(err, missing_field("id"));
    }

    #[test]
    fn database_builder_fails_without_name() {
        let err = Database::builder()
            .id(DatabaseId::new(2))
            .build()
            .unwrap_err();

        assert_eq!(err, missing_field("name"));
    }

    #[test]
    fn database_builder_rejects_duplicate_table_id() {
        let err = Database::builder()
            .id(DatabaseId::new(2))
            .name("shop")
            .table(table(10, "users"))
            .table(table(10, "orders"))
            .build()
            .unwrap_err();

        assert_eq!(err, CatalogEntryError::DuplicateTableId { table_id: 10 });
    }

    #[test]
    fn database_builder_rejects_duplicate_table_name() {
        let err = Database::builder()
            .id(DatabaseId::new(2))
            .name("shop")
            .table(table(10, "users"))
            .table(table(11, "users"))
            .build()
            .unwrap_err();

        assert_eq!(
            err,
            CatalogEntryError::DuplicateTableName {
                name: "users".to_string()
            }
        );
    }

    #[test]
    fn later_setter_call_replaces_earlier_value() {
        let table = Table::builder()
            .id(1)
            .name("old")
            .id(2)
            .name("new")
            .build()
            .unwrap();

        assert_eq!(table.id(), 2);
        assert_eq!(table.name(), "new");
    }
}
