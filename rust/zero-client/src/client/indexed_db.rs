//! A browser replica with a single writer. The engine reads the hydrated
//! store synchronously; only opening, committing and releasing it need to wait.

use super::database::replicache_name;
use super::engine::{Engine, database_name, random_id};
use super::*;
use crate::{json, schema::Schema};
use js_sys::Promise;
use std::{rc::Rc, sync::Arc};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

#[wasm_bindgen(module = "/src/client/indexed_db.js")]
extern "C" {
    #[wasm_bindgen(js_name = openReplica)]
    fn open_replica(family: &str, name: &str, profile: &str) -> Promise;
    #[wasm_bindgen(js_name = finishReplica)]
    fn finish_replica(opening: &Promise, remove: bool) -> Promise;
    #[derive(Clone)]
    type Replica;
    #[wasm_bindgen(method, catch)]
    fn load(this: &Replica) -> Result<String, JsValue>;
    #[wasm_bindgen(method, catch, js_name = loadGroup)]
    fn group(this: &Replica, id: &str) -> Result<String, JsValue>;
    #[wasm_bindgen(method, catch)]
    fn write(this: &Replica, ops: &str) -> Result<(), JsValue>;
    #[wasm_bindgen(method)]
    fn flush(this: &Replica) -> Promise;
    #[wasm_bindgen(method)]
    fn reset(this: &Replica);
}

fn failure(e: JsValue) -> StorageFailure {
    let error: js_sys::Error = e.unchecked_into();
    let kind = if error.name() == "QuotaExceededError" {
        StorageFailureKind::Full
    } else {
        StorageFailureKind::IoError
    };
    StorageFailure::new(kind, String::from(error.message()))
}

/// A browser client's exclusive IndexedDB lease. Construct the client with
/// [`Zero::open_indexed_db`]. Dropping it drains queued writes before unlocking.
pub struct IndexedDb {
    replica: Replica,
    lease: Lease,
}

// Own the lock even before open returns, in case that future is cancelled.
struct Lease(Promise);

impl Drop for Lease {
    fn drop(&mut self) {
        let _ = finish_replica(&self.0, false);
    }
}

impl<C: 'static> Zero<C> {
    /// Opens the replica in IndexedDB and replays its outstanding mutations
    /// before returning. Pass the same options, mutators and browser transport
    /// as for `new`, leaving `options.storage` at its default. Requires HTTPS
    /// (or localhost) and Web Locks. If another tab owns this replica the open
    /// fails immediately; it never silently substitutes an empty memory store.
    pub async fn open_indexed_db(
        schema: Arc<Schema>,
        context: C,
        mutators: Vec<Mutator<C>>,
        mut options: ZeroOptions,
        scheduler: Rc<dyn Scheduler>,
        socket_factory: Option<Rc<dyn SocketFactory>>,
    ) -> Result<Zero<C, IndexedDb>, Error> {
        if !matches!(options.storage, ZeroStorage::Memory) {
            return Err(Error::Message("open_indexed_db selects the storage".into()));
        }
        Engine::check_options(&options)?;
        let name = database_name(
            &schema.client_schema(),
            options.user_id.as_deref(),
            options.storage_key.as_deref(),
            options.mutate_url.as_deref(),
            options.query_url.as_deref(),
        );
        let lease = Lease(open_replica(
            &replicache_name(&name),
            &name,
            &format!("p{}", random_id()),
        ));
        let replica: Replica = JsFuture::from(lease.0.clone())
            .await
            .map_err(|e| Error::Message(failure(e).message))?
            .unchecked_into();
        options.storage = ZeroStorage::Custom(Rc::new(replica.clone()));
        let client = Zero::start(
            schema,
            context,
            mutators,
            options,
            scheduler,
            socket_factory,
            (None, IndexedDb { replica, lease }),
        )?;
        // The initial client/group registration is itself a durable batch.
        client
            .flush_storage()
            .await
            .map_err(|e| Error::Message(e.to_string()))?;
        Ok(client)
    }
}

impl<C: 'static> Zero<C, IndexedDb> {
    /// Returns after all earlier storage batches commit, or the first failure.
    /// Fails if the server reset the replica those writes belong to.
    pub async fn flush_storage(&self) -> Result<(), StorageFailure> {
        let database = self.engine().database.clone();
        let result = JsFuture::from(self.storage.replica.flush())
            .await
            .map(|_| ())
            .map_err(failure);
        database.committed(result)
    }

    /// Closes the client and releases the writer lock after queued writes finish.
    pub async fn close(&self) -> Result<(), StorageFailure> {
        let e = self.engine();
        e.event_loop.call(|| e.close());
        let result = JsFuture::from(finish_replica(&self.storage.lease.0, false))
            .await
            .map(|_| ())
            .map_err(failure);
        e.database
            .committed(result)
            .inspect_err(|f| e.storage_failed(f, false))
    }

    /// Closes the client and deletes this user's replica across schema versions
    /// before releasing the writer lock. Call this instead of `close` on logout.
    pub async fn delete(&self) -> Result<(), StorageFailure> {
        let e = self.engine();
        e.event_loop.call(|| e.close());
        JsFuture::from(finish_replica(&self.storage.lease.0, true))
            .await
            .map(|_| ())
            .map_err(failure)
    }
}

// Private bridge for the engine, including when it replaces itself. The
// client exposes only the async durability and deletion APIs for this store.
impl StorageBackend for Replica {
    fn location(&self) -> String {
        "indexeddb:zero-rust".into()
    }
    fn open(&self, _: &str) -> Result<Box<dyn StoredDatabase>, LoadError> {
        Ok(Box::new(self.clone()))
    }
    fn drop_databases(&self, _: &dyn Fn(&str) -> bool) -> DroppedDatabases {
        DroppedDatabases {
            deleted: vec![],
            errors: vec![StorageFailure::new(
                StorageFailureKind::IoError,
                "IndexedDB deletion requires an async client and its writer lease",
            )],
        }
    }
}

fn decode<T: serde::de::DeserializeOwned>(text: Result<String, JsValue>) -> Result<T, LoadError> {
    let text = text.map_err(failure)?;
    let value = json::parse(&text).map_err(|e| LoadError::Corrupt(e.to_string()))?;
    json::from_value(&value).map_err(|e| LoadError::Corrupt(e.to_string()))
}

impl StoredDatabase for Replica {
    fn load(&self) -> Result<StoredClients, LoadError> {
        decode(Replica::load(self))
    }
    fn load_group(&self, id: &str) -> Result<StoredGroup, LoadError> {
        decode(self.group(id))
    }
    fn write(&self, ops: &[StorageOp]) -> Result<(), StorageFailure> {
        let ops = json::to_value(ops)
            .map_err(|e| StorageFailure::new(StorageFailureKind::IoError, e.to_string()))?;
        Replica::write(self, &json::stringify(&ops)).map_err(failure)
    }
    fn flush(&self) -> Result<(), StorageFailure> {
        Err(StorageFailure::new(
            StorageFailureKind::IoError,
            "IndexedDB flush requires awaiting the transaction",
        ))
    }
    fn close(&self) -> Result<(), StorageFailure> {
        // Engine replacement may still need this store. The client's lease
        // owns the connection and drains the queue before closing it.
        Ok(())
    }
    fn drop_database(&self) {
        self.reset();
    }
}
