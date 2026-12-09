//! Clocks, timers and WebSockets on the browser window that owns the client.
//! Enable `web-transport` on `wasm32-unknown-unknown`. Both `ws://` and
//! `wss://` use the browser's WebSocket implementation.

use crate::client::{
    Scheduler, SocketConnection, SocketEvents, SocketFactory, SocketMessage, Timer, timer_delay,
};
use std::rc::Rc;
use wasm_bindgen::{JsCast, closure::Closure};
use web_sys::{BinaryType, CloseEvent, MessageEvent, WebSocket, Window};

fn window() -> Window {
    web_sys::window().expect("web-transport needs a browser window")
}

pub(crate) fn random_seed() -> u64 {
    let mut bytes = [0; 8];
    window()
        .crypto()
        .expect("window.crypto")
        .get_random_values_with_u8_array(&mut bytes)
        .expect("crypto.getRandomValues");
    u64::from_le_bytes(bytes)
}

/// Runs engine tasks on the browser event loop.
#[derive(Default)]
pub struct BrowserScheduler;

struct BrowserTimer(i32);

impl Timer for BrowserTimer {
    fn cancel(&self) {
        // Timeouts and intervals share one ID space on a Window.
        window().clear_timeout_with_handle(self.0);
    }
}

impl Scheduler for BrowserScheduler {
    fn now(&self) -> f64 {
        js_sys::Date::now()
    }

    fn monotonic_now(&self) -> f64 {
        window().performance().expect("window.performance").now()
    }

    fn schedule(&self, ms: f64, action: Box<dyn FnOnce()>) -> Box<dyn Timer> {
        // The engine can discard the handle and still expect the task to run.
        // Give the browser ownership until the timer fires or is cancelled.
        let callback = Closure::once(action).into_js_value();
        let id = window()
            .set_timeout_with_callback_and_timeout_and_arguments_0(
                callback.unchecked_ref(),
                timer_delay(ms) as i32,
            )
            .expect("setTimeout");
        Box::new(BrowserTimer(id))
    }

    fn schedule_repeating(&self, ms: f64, action: Box<dyn FnMut()>) -> Box<dyn Timer> {
        let callback = Closure::wrap(action).into_js_value();
        let id = window()
            .set_interval_with_callback_and_timeout_and_arguments_0(
                callback.unchecked_ref(),
                timer_delay(ms) as i32,
            )
            .expect("setInterval");
        Box::new(BrowserTimer(id))
    }

    fn checkpoint(&self, action: Box<dyn FnOnce()>) {
        window().queue_microtask(Closure::once_into_js(action).unchecked_ref());
    }
}

/// Opens the engine's sync socket with the browser's WebSocket constructor.
#[derive(Default)]
pub struct BrowserSocketFactory;

struct BrowserSocket(WebSocket);

impl SocketConnection for BrowserSocket {
    fn send(&self, text: &str) {
        let _ = self.0.send_with_str(text);
    }

    fn close(&self, code: Option<u16>) {
        self.0.set_onopen(None);
        self.0.set_onmessage(None);
        self.0.set_onclose(None);
        let _ = match code {
            // The browser permits only these codes in an outgoing close.
            Some(code @ (1000 | 3000..=4999)) => self.0.close_with_code(code),
            _ => self.0.close(),
        };
    }
}

// A constructor exception has no socket to close. Deliver it after open()
// returns, once the engine has installed the connection, unless cancelled.
struct FailedSocket(Box<dyn Timer>);

impl SocketConnection for FailedSocket {
    fn send(&self, _: &str) {}

    fn close(&self, _: Option<u16>) {
        self.0.cancel();
    }
}

impl SocketFactory for BrowserSocketFactory {
    fn open(
        &self,
        url: &str,
        sec_protocol: Option<&str>,
        events: Rc<dyn SocketEvents>,
    ) -> Box<dyn SocketConnection> {
        let socket = match sec_protocol {
            Some(protocol) => WebSocket::new_with_str(url, protocol),
            None => WebSocket::new(url),
        };
        let socket = match socket {
            Ok(socket) => socket,
            Err(_) => {
                return Box::new(FailedSocket(
                    BrowserScheduler
                        .schedule(0.0, Box::new(move || events.did_close(1006, "", false))),
                ));
            }
        };
        socket.set_binary_type(BinaryType::Arraybuffer);
        let opened = events.clone();
        let open = Closure::<dyn Fn()>::new(move || opened.did_open()).into_js_value();
        socket.set_onopen(Some(open.unchecked_ref()));
        let received = events.clone();
        let message = Closure::<dyn Fn(MessageEvent)>::new(move |event: MessageEvent| {
            let data = event.data();
            received.did_receive(if let Some(text) = data.as_string() {
                SocketMessage::Text(text)
            } else {
                SocketMessage::Binary(js_sys::Uint8Array::new(&data).to_vec())
            });
        })
        .into_js_value();
        socket.set_onmessage(Some(message.unchecked_ref()));
        // The browser follows an error event with close; notify the engine once.
        let close = Closure::<dyn Fn(CloseEvent)>::new(move |event: CloseEvent| {
            events.did_close(event.code(), &event.reason(), event.was_clean());
        })
        .into_js_value();
        socket.set_onclose(Some(close.unchecked_ref()));
        Box::new(BrowserSocket(socket))
    }
}
