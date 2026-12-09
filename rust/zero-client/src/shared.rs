//! A browser client shared by same-origin tabs. The application exports one
//! `openSharedReplica` factory from its wasm-bindgen web module. Queries,
//! optimistic writes and IndexedDB stay in that worker; tabs hold handles.

use crate::client::{
    ConnectAuth, IndexedDb, MaterializedView, MutationOutcome, Mutator, MutatorResult, Zero,
    ZeroOptions,
};
use crate::client::{Connection, MutateRequest};
use crate::decode::JsonCodable;
use crate::define::{NamedQuery, QueryRequest};
use crate::format::Format;
use crate::ivm::{ResultType, ViewEntry, ViewValue};
use crate::json::{self, Value};
use crate::schema::Schema;
use crate::ttl::Ttl;
use crate::typed::QueryValue;
use crate::web_transport::{BrowserScheduler, BrowserSocketFactory};
use js_sys::{Function, JSON, Promise};
use std::{rc::Rc, sync::Arc};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::future_to_promise;

#[wasm_bindgen(module = "/src/shared.js")]
extern "C" {
    #[wasm_bindgen(js_name = defineField)]
    fn define_field(row: &JsValue, name: &str, value: &JsValue);

    #[wasm_bindgen(typescript_type = "SharedBrowserClient")]
    /// A tab's asynchronous handle to a shared replica.
    pub type SharedClient;
    #[wasm_bindgen(catch, js_name = openPort)]
    async fn open_port(
        module: &str,
        cache: &str,
        key: &str,
        user: Option<String>,
        session: &str,
        auth: Option<String>,
    ) -> Result<SharedClient, JsValue>;
    /// The currently attached client's ID (changes after worker recovery).
    #[wasm_bindgen(method, getter, js_name = clientID)]
    pub fn client_id(this: &SharedClient) -> String;
    /// Subscribe to an app query. The returned function unsubscribes.
    #[wasm_bindgen(method, catch)]
    pub async fn subscribe(
        this: &SharedClient,
        name: &str,
        args: JsValue,
        notify: &Function,
    ) -> Result<Function, JsValue>;
    /// Run a named mutator. A successful local result waits for IndexedDB.
    #[wasm_bindgen(method, catch)]
    pub async fn mutate(
        this: &SharedClient,
        name: &str,
        args: JsValue,
        on_server: Option<Function>,
    ) -> Result<JsValue, JsValue>;
    /// Refresh the credential for the same user and login generation.
    #[wasm_bindgen(method, catch, js_name = setAuth)]
    pub async fn set_auth(this: &SharedClient, token: &str) -> Result<(), JsValue>;
    /// Follow the connection (including `needs-auth`) across worker restarts.
    #[wasm_bindgen(method, catch, js_name = onConnection)]
    pub async fn on_connection(this: &SharedClient, notify: &Function)
    -> Result<Function, JsValue>;
    /// Close all attached handles in this login generation, retaining durable edits.
    #[wasm_bindgen(method, catch, js_name = endSession)]
    pub async fn end_session(this: &SharedClient) -> Result<(), JsValue>;
    /// Wait for the pending queue and its writes, returning false on timeout.
    #[wasm_bindgen(method, catch)]
    pub async fn settled(this: &SharedClient) -> Result<bool, JsValue>;
    /// Detach this tab. The last detach drains and releases the replica.
    #[wasm_bindgen(method, catch)]
    pub async fn close(this: &SharedClient) -> Result<(), JsValue>;
}

#[wasm_bindgen(typescript_custom_section)]
const TYPES: &str = r#"
export type SharedMutationOutcome = {type:'success', data?:unknown} | {type:'error', error:{type:'zero', message:string} | {type:'app', message:string, details:unknown}};
export interface SharedBrowserClient {
  readonly clientID: string;
  subscribe(name: string, args: unknown, notify: (value: unknown, result: 'unknown'|'cached'|'complete'|'error', error?: unknown) => void): Promise<() => void>;
  mutate(name: string, args?: unknown, onServer?: (outcome: SharedMutationOutcome) => void): Promise<SharedMutationOutcome>;
  setAuth(token: string): Promise<void>;
  onConnection(notify: (state: {name:string, reason?:unknown}) => void): Promise<() => void>;
  endSession(): Promise<void>;
  settled(): Promise<boolean>;
  close(): Promise<void>;
}
"#;

/// Attach to the worker for this web module, replica and login generation.
/// `module_url` identifies the app's same-origin wasm-bindgen `--target web`
/// glue; `session_id` is a non-secret login generation shared by its tabs.
/// Does not substitute memory or another database if sharing is unavailable.
#[wasm_bindgen(js_name = openSharedClient)]
pub async fn open_shared_client(
    module_url: &str,
    cache_url: &str,
    storage_key: &str,
    user_id: Option<String>,
    session_id: &str,
    auth: Option<String>,
) -> Result<SharedClient, JsValue> {
    open_port(
        module_url,
        cache_url,
        storage_key,
        user_id,
        session_id,
        auth,
    )
    .await
}

// Use the query's shape to distinguish related rows from JSON columns. Keep
// generated row decoding in QueryValue, just as the direct live client does.
fn view_from_json(value: Option<Value>, format: &Format) -> Result<ViewValue, JsValue> {
    fn entry(value: Value, format: &Format) -> Result<ViewEntry, JsValue> {
        let Value::Object(mut row) = value else {
            return Err(JsError::new("Expected a row").into());
        };
        let mut relationships = Vec::new();
        for (name, shape) in &format.relationships {
            relationships.push((name.clone(), view_from_json(row.remove(name), shape)?));
        }
        let mut entry = ViewEntry::new(Rc::new(row));
        entry.relationships = relationships;
        Ok(entry)
    }
    if format.aggregate.is_some() {
        return Ok(ViewValue::Value(value.unwrap_or_default()));
    }
    if format.singular {
        return Ok(ViewValue::One(
            value.map(|v| entry(v, format).map(Box::new)).transpose()?,
        ));
    }
    let Some(Value::Array(rows)) = value else {
        return Err(JsError::new("Expected an array of rows").into());
    };
    Ok(ViewValue::Many(Rc::new(
        rows.into_iter()
            .map(|v| entry(v, format))
            .collect::<Result<_, _>>()?,
    )))
}

/// A live shared query. Dropping it unsubscribes in the worker as well.
pub struct SharedSubscription(Function);
impl Drop for SharedSubscription {
    fn drop(&mut self) {
        let _ = self.0.call0(&JsValue::UNDEFINED);
    }
}

impl SharedClient {
    /// Subscribe with a typed query request and the same context as the worker.
    /// The listener receives generated Rust rows or an error from the query.
    pub async fn subscribe_request<C, R, T: QueryValue + 'static>(
        &self,
        query: &QueryRequest<C, R, T>,
        context: &C,
        listener: impl Fn(Result<T, JsValue>, ResultType) + 'static,
    ) -> Result<SharedSubscription, JsValue> {
        let format = query.query(context).any().format().clone();
        let notify = Closure::<dyn Fn(JsValue, String, JsValue)>::new(
            move |value: JsValue, state: String, error: JsValue| {
                let result = match state.as_str() {
                    "complete" => ResultType::Complete,
                    "cached" => ResultType::Cached,
                    "error" => ResultType::Error,
                    _ => ResultType::Unknown,
                };
                let decode = || -> Result<T, JsValue> {
                    if result == ResultType::Error {
                        return Err(error);
                    }
                    let value = if value.is_undefined() {
                        None
                    } else {
                        Some(
                            json::parse(&String::from(JSON::stringify(&value)?))
                                .map_err(JsError::from)?,
                        )
                    };
                    Ok(T::from_view(&view_from_json(value, &format)?).map_err(JsError::from)?)
                };
                listener(decode(), result);
            },
        )
        .into_js_value();
        let args = json_to_js(query.args().first())?;
        self.subscribe(query.name(), args, notify.unchecked_ref())
            .await
            .map(SharedSubscription)
    }
    /// Submit a typed mutator request. The promise returns its local outcome
    /// after commit; `on_server` receives its separate server outcome.
    pub async fn mutate_request(
        &self,
        request: MutateRequest,
        on_server: Option<Function>,
    ) -> Result<JsValue, JsValue> {
        self.mutate(&request.name, json_to_js(request.args.as_ref())?, on_server)
            .await
    }
}

fn json_to_js(value: Option<&Value>) -> Result<JsValue, JsValue> {
    value.map_or(Ok(JsValue::UNDEFINED), |v| JSON::parse(&json::stringify(v)))
}

// Columns are JSON. Relationships are view values: a selected, empty `one`
// is an own property whose value is undefined, which JSON cannot represent.
fn view_to_js(value: &ViewValue) -> JsValue {
    fn entry(row: &ViewEntry) -> JsValue {
        let object = json_to_js(Some(&Value::Object((*row.row).clone()))).unwrap_throw();
        for (name, child) in &row.relationships {
            define_field(&object, name, &view_to_js(child));
        }
        object
    }
    match value {
        ViewValue::Many(rows) => rows.iter().map(entry).collect::<js_sys::Array>().into(),
        ViewValue::One(row) => row.as_deref().map_or(JsValue::UNDEFINED, entry),
        ViewValue::Value(v) => json_to_js(Some(v)).unwrap_throw(),
    }
}

// Erase the application's context type only at the wasm-bindgen boundary.
struct Registered<C> {
    zero: Rc<Zero<C, IndexedDb>>,
    queries: Vec<Box<dyn NamedQuery<C>>>,
}
trait Host {
    fn id(&self) -> String;
    fn view(&self, name: &str, args: &[Value]) -> Result<MaterializedView, JsError>;
    fn mutate(&self, name: &str, args: Option<Value>) -> MutatorResult;
    fn visible(&self, visible: bool);
    fn connection(&self) -> &Connection;
    fn flush(&self) -> Promise;
    fn settle(&self) -> Promise;
    fn close(&self) -> Promise;
}
impl<C: 'static> Host for Registered<C> {
    fn id(&self) -> String {
        self.zero.client_id()
    }
    fn view(&self, name: &str, args: &[Value]) -> Result<MaterializedView, JsError> {
        let def = self
            .queries
            .iter()
            .find(|d| d.name() == name)
            .ok_or_else(|| JsError::new(&format!("Unknown query: {name}")))?;
        let (query, _) = def
            .query_from_json(args, self.zero.context())
            .map_err(|e| JsError::new(&e))?;
        Ok(self.zero.materialize(&query, &Ttl::default())?)
    }
    fn mutate(&self, name: &str, args: Option<Value>) -> MutatorResult {
        self.zero.mutate(name, args)
    }
    fn visible(&self, visible: bool) {
        self.zero.set_visible(visible);
    }
    fn connection(&self) -> &Connection {
        self.zero.connection()
    }
    fn flush(&self) -> Promise {
        let zero = self.zero.clone();
        future_to_promise(async move {
            zero.flush_storage().await.map_err(JsError::from)?;
            Ok(JsValue::UNDEFINED)
        })
    }
    fn settle(&self) -> Promise {
        let zero = self.zero.clone();
        future_to_promise(async move {
            let empty = zero
                .pending_settled(Some(15000.))
                .await
                .map_err(JsError::from)?;
            zero.flush_storage().await.map_err(JsError::from)?;
            Ok(empty.into())
        })
    }
    fn close(&self) -> Promise {
        let zero = self.zero.clone();
        future_to_promise(async move {
            zero.close().await.map_err(JsError::from)?;
            Ok(JsValue::UNDEFINED)
        })
    }
}

/// The worker-owned registry and persistent client returned by the app's
/// `openSharedReplica(cacheURL, storageKey, userID, auth)` factory.
#[wasm_bindgen]
pub struct SharedReplica {
    host: Box<dyn Host>,
}

impl SharedReplica {
    /// Open one exclusive replica for all attached tabs. Use the same named
    /// definitions, schema, options and context as for a direct `Zero` client.
    pub async fn open<C: 'static>(
        schema: Arc<Schema>,
        context: C,
        queries: Vec<Box<dyn NamedQuery<C>>>,
        mutators: Vec<Mutator<C>>,
        options: ZeroOptions,
    ) -> Result<Self, JsError> {
        let zero = Zero::open_indexed_db(
            schema,
            context,
            mutators,
            options,
            Rc::new(BrowserScheduler),
            Some(Rc::new(BrowserSocketFactory)),
        )
        .await?;
        Ok(Self {
            host: Box::new(Registered {
                zero: Rc::new(zero),
                queries,
            }),
        })
    }
}

// Internal endpoints for the crate's matching worker script.
#[doc(hidden)]
#[wasm_bindgen]
impl SharedReplica {
    pub fn id(&self) -> String {
        self.host.id()
    }
    pub fn watch(
        &self,
        name: &str,
        args: Option<String>,
        notify: Function,
    ) -> Result<Function, JsError> {
        let args = args.as_deref().map(json::parse).transpose()?;
        let view = self.host.view(name, args.as_slice())?;
        let remove = view.add_listener(move |data, result, error| {
            let _ = notify.call3(
                &JsValue::UNDEFINED,
                &view_to_js(data),
                &result.as_str().into(),
                &error.map(|e| json::stringify(&e.to_json())).into(),
            );
        });
        Ok(Closure::once_into_js(move || {
            remove();
            view.destroy();
        })
        .unchecked_into())
    }
    pub async fn edit(
        &self,
        name: &str,
        args: Option<String>,
        server: Function,
    ) -> Result<String, JsValue> {
        let args = args
            .as_deref()
            .map(json::parse)
            .transpose()
            .map_err(JsError::from)?;
        let result = self.host.mutate(name, args);
        let local = result.client.await.map_err(JsError::from)?;
        result.server.on_settle(move |r| {
            let outcome = r.clone().unwrap_or_else(|e| MutationOutcome::ZeroError {
                message: e.to_string(),
            });
            let _ = server.call1(
                &JsValue::UNDEFINED,
                &json::stringify(&outcome.to_json()).into(),
            );
        });
        if matches!(local, MutationOutcome::Success { .. }) {
            wasm_bindgen_futures::JsFuture::from(self.host.flush())
                .await
                .map_err(|e| {
                    // Host::flush rejects with a JsError. The edit ran before
                    // this barrier, so its separate server result is still due.
                    let error: js_sys::Error = e.unchecked_into();
                    error.set_name("MutationNotPersistedError");
                    error
                })?;
        }
        Ok(json::stringify(&local.to_json()))
    }
    pub fn visible(&self, visible: bool) {
        self.host.visible(visible);
    }
    pub fn auth(&self, token: String) -> Result<(), JsError> {
        Ok(self.host.connection().connect(ConnectAuth::Set(token))?)
    }
    pub fn watch_connection(&self, notify: Function) -> Function {
        let send = move |state: &crate::client::ConnectionState| {
            let _ = notify.call1(
                &JsValue::UNDEFINED,
                &json::stringify(&state.to_json()).into(),
            );
        };
        let connection = self.host.connection();
        send(&connection.state());
        Closure::once_into_js(connection.subscribe(send)).unchecked_into()
    }
    pub fn settle(&self) -> Promise {
        self.host.settle()
    }
    pub fn shutdown(&self) -> Promise {
        self.host.close()
    }
}
