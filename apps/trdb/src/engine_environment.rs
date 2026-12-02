use crate::config::EngineConfig;
use crate::id_provider::IdProvider;
use shared::schemas::identifiers::DatabaseId;
use std::env;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use storage::BufferManager;
use storage::DiskFileManager;
use storage::FileCatalog;
use storage::FileManager;
use storage::StorageManager;

/// Owner of the singleton-like instances that are needed for the entire lifetime of the server
#[derive(Debug)]
pub struct EngineEnvironment {
    pub file_manager: Arc<DiskFileManager>,
    pub buffer: Arc<BufferManager<DiskFileManager>>,
    pub storage: Arc<StorageManager<DiskFileManager>>,
    pub file_catalog: Arc<FileCatalog>,
    pub engine_config: EngineConfig,
    pub id_provider: Arc<IdProvider>,
}

impl EngineEnvironment {
    pub fn new(config: EngineConfig) -> Self {
        let file_catalog = Arc::new(FileCatalog::new());
        let file_manager = Arc::new(DiskFileManager::new(file_catalog.clone()));
        let buffer = Arc::new(BufferManager::new(
            file_manager.clone(),
            config.storage.buffer_pages.get(),
        ));
        let storage = Arc::new(StorageManager::new(file_manager.clone(), buffer.clone()));
        Self {
            file_manager,
            buffer,
            storage,
            file_catalog,
            engine_config: config,
            id_provider: Arc::new(IdProvider::new()),
        }
    }

    pub fn setup_test_data(&self) {
        // Files live under `<data_dir>/<db name>/<file>`; database 1 is the `master` database
        let path = self
            .engine_config
            .storage
            .data_dir
            .join("master")
            .join("test.tbl");
        let full_path = std::path::absolute(&path).unwrap();
        tracing::info!("Full path: {}", full_path.display());
        self.file_catalog
            .add_file(self.id_provider.get_database_id("master").unwrap(), 1, path)
    }
}
