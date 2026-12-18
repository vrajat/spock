//! One open index of the server: its reader, and the root check that moves it to a new head.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;

use crate::Result;
use crate::catalog::IndexRef;
use crate::reader::{Reader, View};
use crate::server::ServerConfig;

/// An opened index that follows its root.
pub struct IndexHandle {
    reader: Reader,
    refresh: std::time::Duration,
    /// When the root was last checked.
    checked: Mutex<Instant>,
    /// Held while one request checks the root; the others use the current view meanwhile.
    refreshing: tokio::sync::Mutex<()>,
    last_error: Mutex<Option<String>>,
}

impl IndexHandle {
    pub(crate) async fn open(index: &IndexRef, config: &ServerConfig) -> Result<IndexHandle> {
        let reader = Reader::open(index, config.reader.clone()).await?;
        Ok(IndexHandle {
            reader,
            refresh: config.refresh,
            checked: Mutex::new(Instant::now()),
            refreshing: tokio::sync::Mutex::new(()),
            last_error: Mutex::default(),
        })
    }

    /// The view a request runs on: if the refresh interval has passed, one request reads the
    /// root first (one GET) and the view moves to the new head if it changed. A failed check
    /// keeps the old view; see [`IndexHandle::last_error`]. Requests that started earlier keep
    /// their view.
    pub async fn view(&self) -> Arc<View> {
        if self.due()
            && let Ok(_guard) = self.refreshing.try_lock()
            && self.due()
        {
            let result = self.reader.refresh().await;
            *self.last_error.lock().unwrap() = result.err().map(|e| e.to_string());
            *self.checked.lock().unwrap() = Instant::now();
        }
        self.reader.view()
    }

    fn due(&self) -> bool {
        self.checked.lock().unwrap().elapsed() >= self.refresh
    }

    /// The error of the last failed root check, cleared by the next successful one.
    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().unwrap().clone()
    }
}
