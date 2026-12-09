//! Browser fixture driven across document reloads by tests/browser/reload.mjs.
#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

#[path = "../tests/browser/app.rs"]
mod app;
use app::{CREATE, CreateIssue, OPEN};
use std::rc::Rc;
use wasm_bindgen::prelude::*;
use zero_client::client::{
    ApplicationError, ConnectionState, IndexedDb, LiveView, Zero, ZeroOptions,
};
use zero_client::define::{MutatorDefinition, QueryDefinition, define_mutator, define_query};
use zero_client::ivm::ResultType;
use zero_client::shared::{SharedClient, SharedReplica};
use zero_client::ttl::Ttl;
use zero_client::web_transport::{BrowserScheduler, BrowserSocketFactory};
use zero_codegen_tests::test_schema::{self, Issue, IssueUpdate, mutate, zql};

const BY_ID: QueryDefinition<String, (), Issue, Option<Issue>> =
    define_query("issues.byID", |id, _| {
        zql::issue()
            .where_eq(Issue::ID, id.clone())
            .related(Issue::COMMENTS, |q| q)
            .one()
    });
// A non-idempotent edit reveals a lost or repeated request.
const ADVANCE: MutatorDefinition<String, ()> = define_mutator("issue.advanceTime", |tx, id, _| {
    let query = zql::issue().where_eq(Issue::ID, id.clone()).one();
    let issue = query
        .read(&tx.run(query.any())?)
        .map_err(|e| ApplicationError::new(e.to_string()))?
        .ok_or_else(|| ApplicationError::new("Issue not found"))?;
    mutate::issue(tx).update(&IssueUpdate {
        created_at: Some(issue.created_at + 1.),
        ..IssueUpdate::new(id)
    })
});

#[wasm_bindgen(js_name = openSharedReplica)]
pub async fn open_shared_replica(
    cache_url: String,
    storage_key: String,
    user_id: Option<String>,
    auth: Option<String>,
) -> Result<SharedReplica, JsError> {
    // After token rotation the replacement worker only exposes the by-ID query.
    let mut queries: Vec<Box<dyn zero_client::define::NamedQuery<()>>> = vec![Box::new(BY_ID)];
    if auth.as_deref() == Some("shared-test-reader") {
        queries.push(Box::new(OPEN));
    }
    SharedReplica::open(
        test_schema::schema(),
        (),
        queries,
        vec![CREATE.mutator(), ADVANCE.mutator()],
        ZeroOptions {
            cache_url: Some(cache_url),
            storage_key: Some(storage_key),
            user_id,
            auth,
            ..Default::default()
        },
    )
    .await
}

// A Rust UI consumer, with generated row/relationship types on the tab side.
#[wasm_bindgen]
pub async fn watch_issue(
    client: &SharedClient,
    id: String,
    notify: js_sys::Function,
) -> Result<JsValue, JsValue> {
    let subscription = client
        .subscribe_request(&BY_ID.with(id), &(), move |row, result| {
            let time = row
                .ok()
                .flatten()
                .filter(|i| i.comments.is_some())
                .map(|i| i.created_at);
            let _ = notify.call2(&JsValue::UNDEFINED, &time.into(), &result.as_str().into());
        })
        .await?;
    Ok(Closure::once_into_js(move || drop(subscription)))
}

#[wasm_bindgen]
pub async fn advance_issue(client: &SharedClient, id: String) -> Result<JsValue, JsValue> {
    client.mutate_request(ADVANCE.with(id), None).await
}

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
