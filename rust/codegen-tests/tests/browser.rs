//! The public Rust client, using the generated schema of the e2e app.
#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

#[path = "browser/app.rs"]
mod app;
use app::{CREATE, CreateIssue, OPEN};
use futures_channel::oneshot;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use wasm_bindgen::prelude::wasm_bindgen;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};
use zero_client::client::{
    ConnectAuth, ConnectionState, MutationOutcome, Scheduler, Zero, ZeroOptions, ZeroStorage,
};
use zero_client::ivm::ResultType;
use zero_client::testing::{ManualScheduler, MockSocketFactory};
use zero_client::ttl::Ttl;
use zero_client::web_transport::{BrowserScheduler, BrowserSocketFactory};
use zero_codegen_tests::test_schema;

wasm_bindgen_test_configure!(run_in_browser);

#[wasm_bindgen_test]
fn memory_client_starts_without_a_socket() {
    let start = || {
        Zero::new(
            test_schema::schema(),
            (),
            vec![],
            ZeroOptions::default(),
            ManualScheduler::new(0.0),
            None,
        )
        .unwrap()
    };
    let first = start().client_id();
    assert_eq!(first.len(), 21);
    assert!(
        first
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    );
    assert_ne!(first, start().client_id());
}

// Abort after IndexedDB has accepted a put, before the transaction commits.
#[wasm_bindgen(inline_js = "
export function abortNextPut() {
    const put = IDBObjectStore.prototype.put;
    IDBObjectStore.prototype.put = function(...args) {
        IDBObjectStore.prototype.put = put;
        const request = put.apply(this, args);
        request.onsuccess = () => this.transaction.abort();
        return request;
    };
}
")]
extern "C" {
    #[wasm_bindgen(js_name = abortNextPut)]
    fn abort_next_put();
}

#[wasm_bindgen_test]
async fn aborted_batch_fails_flush_and_stops_later_writes() {
    let failures = Rc::new(Cell::new(0));
    let open = || {
        let count = failures.clone();
        Zero::open_indexed_db(
            test_schema::schema(),
            (),
            vec![CREATE.mutator()],
            ZeroOptions {
                storage_key: Some("abort-test".into()),
                on_storage_failure: Some(Rc::new(move |_| count.set(count.get() + 1))),
                ..Default::default()
            },
            ManualScheduler::new(1.),
            None,
        )
    };
    let zero = open().await.unwrap();
    let insert = |id: &str| {
        zero.mutate_request(CREATE.with(CreateIssue {
            id: id.into(),
            title: id.into(),
        }))
    };
    insert("kept");
    zero.flush_storage().await.unwrap();
    abort_next_put();
    insert("aborted");
    insert("queued-after-abort");
    let view = zero.live(&OPEN.with(()), &Ttl::default()).unwrap();
    assert_eq!(view.value().len(), 3);
    assert!(zero.flush_storage().await.is_err());
    assert!(zero.close().await.is_err());
    assert_eq!(failures.get(), 1);

    let restored = open().await.unwrap();
    let view = restored.live(&OPEN.with(()), &Ttl::default()).unwrap();
    assert_eq!(
        view.value()
            .iter()
            .map(|i| i.id.as_str())
            .collect::<Vec<_>>(),
        ["kept"]
    );
    restored.delete().await.unwrap();
}

#[wasm_bindgen_test]
async fn flush_tracks_the_replica_across_a_server_reset() {
    for replace_automatically in [false, true] {
        let clock = ManualScheduler::new(1.0);
        let sockets = MockSocketFactory::new();
        let open = || {
            let mut options = ZeroOptions {
                cache_url: Some("http://zero.test".into()),
                storage_key: Some(format!("reset-{replace_automatically}")),
                ..Default::default()
            };
            if !replace_automatically {
                options.on_client_state_not_found = Some(Rc::new(|| {}));
            }
            Zero::open_indexed_db(
                test_schema::schema(),
                (),
                vec![CREATE.mutator()],
                options,
                clock.clone(),
                Some(sockets.clone()),
            )
        };
        let zero = open().await.unwrap();
        clock.run_due_timers();
        let create = |id: &str| {
            zero.mutate_request(CREATE.with(CreateIssue {
                id: id.into(),
                title: id.into(),
            }))
        };
        assert!(matches!(
            create("before-reset").client.await.unwrap(),
            MutationOutcome::Success { .. }
        ));
        // The reset arrives after flush captures the pending write, before it resumes.
        let socket = sockets.sockets().pop().unwrap();
        BrowserScheduler.checkpoint(Box::new(move || {
            socket.receive_text(
                r#"["error",{"kind":"InvalidConnectionRequestBaseCookie","message":"reset"}]"#,
            );
        }));
        let pending_flush = zero.flush_storage().await;
        if !replace_automatically {
            zero.connection().connect(ConnectAuth::Keep).unwrap();
        }
        clock.run_due_timers();
        assert!(matches!(
            create("after-reset").client.await.unwrap(),
            MutationOutcome::Success { .. }
        ));
        assert_eq!(zero.flush_storage().await.is_ok(), replace_automatically);
        assert_eq!(zero.close().await.is_ok(), replace_automatically);
        assert!(
            pending_flush.is_err(),
            "the reset invalidated the first write"
        );

        let restored = open().await.unwrap();
        let issues = restored.live(&OPEN.with(()), &Ttl::default()).unwrap();
        let ids: Vec<_> = issues.value().iter().map(|i| i.id.clone()).collect();
        if replace_automatically {
            assert_eq!(ids, ["after-reset"]);
        } else {
            assert!(ids.is_empty());
        }
        restored.delete().await.unwrap();
    }
}

async fn tick() {
    let (tx, rx) = oneshot::channel();
    BrowserScheduler.schedule(10.0, Box::new(move || tx.send(()).unwrap()));
    rx.await.unwrap();
}

#[wasm_bindgen_test]
async fn checkpoints_precede_timers_and_cancel_stops_ticks() {
    let order = Rc::new(RefCell::new(Vec::new()));
    let at_timer = order.clone();
    BrowserScheduler.schedule(0.0, Box::new(move || at_timer.borrow_mut().push("timer")));
    let at_checkpoint = order.clone();
    BrowserScheduler.checkpoint(Box::new(move || {
        at_checkpoint.borrow_mut().push("checkpoint")
    }));
    let fired = Rc::new(Cell::new(false));
    let on_fire = fired.clone();
    let cancelled = BrowserScheduler.schedule(0.0, Box::new(move || on_fire.set(true)));
    cancelled.cancel();
    let count = Rc::new(Cell::new(0));
    let on_tick = count.clone();
    let interval =
        BrowserScheduler.schedule_repeating(0.0, Box::new(move || on_tick.set(on_tick.get() + 1)));
    assert!(order.borrow().is_empty());
    while count.get() < 2 {
        tick().await;
    }
    assert_eq!(*order.borrow(), ["checkpoint", "timer"]);
    interval.cancel();
    let stopped = count.get();
    tick().await;
    assert_eq!(count.get(), stopped);
    assert!(!fired.get());
}

// Keep the first native socket so the test can cut the connection without
// calling Zero::close or invoking an engine callback. Reconnect normally.
#[wasm_bindgen(inline_js = "
let first;
export function captureNextSocket() {
    const Native = window.WebSocket;
    window.WebSocket = class extends Native {
        constructor(...args) {
            window.WebSocket = Native;
            super(...args);
            first = this;
        }
    };
}
export function cutSocket() { first.close(1000, 'test disconnect'); first = undefined; }
")]
extern "C" {
    #[wasm_bindgen(js_name = captureNextSocket)]
    fn capture_next_socket();
    #[wasm_bindgen(js_name = cutSocket)]
    fn cut_socket();
}

#[wasm_bindgen_test]
#[ignore = "requires the zero-cache and Postgres e2e fixture"]
async fn offline_insert_syncs_after_reconnect() {
    capture_next_socket();
    let zero = Zero::new(
        test_schema::schema(),
        (),
        vec![CREATE.mutator()],
        ZeroOptions {
            cache_url: Some(
                option_env!("ZERO_E2E_URL")
                    .unwrap_or("http://127.0.0.1:4848")
                    .replacen("ws://", "http://", 1),
            ),
            storage: ZeroStorage::Memory,
            ..Default::default()
        },
        Rc::new(BrowserScheduler),
        Some(Rc::new(BrowserSocketFactory)),
    )
    .unwrap();
    let issues = zero.live(&OPEN.with(()), &Ttl::default()).unwrap();
    while issues.result_type() != ResultType::Complete {
        tick().await;
    }
    assert!(
        issues
            .value()
            .iter()
            .any(|row| row.id == "i3" && row.title == "Emoji 😀 in titles")
    );

    let (tx, offline) = oneshot::channel();
    let tx = RefCell::new(Some(tx));
    let unsubscribe = zero.connection().subscribe(move |state| {
        if matches!(state, ConnectionState::Connecting { .. })
            && let Some(tx) = tx.take()
        {
            tx.send(()).unwrap();
        }
    });
    cut_socket();
    offline.await.unwrap();
    unsubscribe();
    assert!(matches!(
        zero.connection().state(),
        ConnectionState::Connecting { .. }
    ));
    let id = format!("wasm-{}", zero.client_id());
    let mutation = zero.mutate_request(CREATE.with(CreateIssue {
        id: id.clone(),
        title: "Created offline".into(),
    }));
    let has_insert = || {
        issues
            .value()
            .iter()
            .any(|row| row.id == id && row.title == "Created offline")
    };
    assert!(has_insert()); // No yield to any socket event.
    assert!(!mutation.server.is_settled());

    zero.reconnect_now();
    assert_eq!(
        mutation.server.await.unwrap(),
        MutationOutcome::Success { data: None }
    );
    while issues.result_type() != ResultType::Complete {
        tick().await;
    }
    assert!(has_insert());
    zero.close();
}
