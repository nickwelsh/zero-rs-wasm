//! Browser fixture driven across document reloads by tests/browser/reload.mjs.
#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

#[path = "../tests/browser/app.rs"]
mod app;
use app::{CREATE, CreateIssue, OPEN};
use std::rc::Rc;
use wasm_bindgen::prelude::*;
use zero_client::client::{ConnectionState, IndexedDb, LiveView, Zero, ZeroOptions};
use zero_client::ivm::ResultType;
use zero_client::ttl::Ttl;
use zero_client::web_transport::{BrowserScheduler, BrowserSocketFactory};
use zero_codegen_tests::test_schema::{self, Issue};

#[wasm_bindgen]
pub struct Client {
    zero: Zero<(), IndexedDb>,
    issues: LiveView<Vec<Issue>>,
}

#[wasm_bindgen]
impl Client {
    pub async fn open(cache_url: String, storage_key: String) -> Result<Client, JsError> {
        let zero = Zero::open_indexed_db(
            test_schema::schema(),
            (),
            vec![CREATE.mutator()],
            ZeroOptions {
                cache_url: Some(cache_url),
                storage_key: Some(storage_key),
                ..Default::default()
            },
            Rc::new(BrowserScheduler),
            Some(Rc::new(BrowserSocketFactory)),
        )
        .await?;
        let issues = zero.live(&OPEN.with(()), &Ttl::default())?;
        Ok(Client { zero, issues })
    }
    pub fn client_id(&self) -> String {
        self.zero.client_id()
    }
    pub fn group_id(&self) -> String {
        self.zero.client_group_id()
    }
    pub fn complete(&self) -> bool {
        self.issues.result_type() == ResultType::Complete
    }
    pub fn connecting(&self) -> bool {
        matches!(
            self.zero.connection().state(),
            ConnectionState::Connecting { .. }
        )
    }
    pub fn has(&self, id: &str, title: &str) -> bool {
        self.issues
            .value()
            .iter()
            .any(|i| i.id == id && i.title == title)
    }
    pub fn create(&self, id: String) {
        self.zero.mutate_request(CREATE.with(CreateIssue {
            id,
            title: "Created offline".into(),
        }));
    }
    pub async fn flush(&self) -> Result<(), JsError> {
        Ok(self.zero.flush_storage().await?)
    }
    pub fn reconnect(&self) {
        self.zero.reconnect_now();
    }
    pub async fn settled(&self) -> Result<bool, JsError> {
        Ok(self.zero.pending_settled(Some(15000.)).await?)
    }
    pub async fn delete(&self) -> Result<(), JsError> {
        Ok(self.zero.delete().await?)
    }
}
