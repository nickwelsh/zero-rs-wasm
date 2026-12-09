// wasm-bindgen copies this module beside the application's web bundle. The
// same URL is the worker entry point, so the app need not ship a worker stub.
const version = 'zero-shared-v1';
function appURL(url) {
  const app = new URL(url, location.href);
  if (
    app.origin !== location.origin ||
    !['http:', 'https:'].includes(app.protocol)
  )
    throw new Error('The shared client requires a same-origin app module');
  return app.href;
}

function serve() {
  const [v, module, cache, key, user] = JSON.parse(self.name);
  if (v !== version) throw new Error('Incompatible shared client version');
  const ports = new Map();
  let opening,
    replica,
    auth,
    draining = Promise.resolve();
  const visible = () =>
    replica?.visible([...ports.values()].some(peer => peer.visible));
  self.onconnect = ({ports: [port]}) => {
    const views = new Map();
    let detached = false;
    const detach = async () => {
      if (detached) return;
      detached = true;
      for (const stop of views.values()) stop();
      views.clear();
      ports.delete(port);
      visible();
      if (!ports.size && opening) {
        const last = opening;
        replica = opening = undefined;
        auth = undefined;
        // A new attach during shutdown must wait for the old writer's lease.
        const closed = last.then(
          r => r.shutdown(),
          () => {},
        );
        draining = closed.catch(() => {});
        await closed;
      }
    };
    port.onclose = () => void detach().catch(() => {});
    port.onmessage = async ({data: m}) => {
      const send = message => port.postMessage({...message, id: m.id});
      try {
        let value;
        if (m.type === 'attach') {
          ports.set(port, {visible: m.visible, detach});
          if (!opening) {
            auth = m.auth;
            opening = draining.then(async () => {
              const app = await import(appURL(module));
              await app.default();
              return app.openSharedReplica(cache, key, user, m.auth);
            });
          }
          const r = await opening;
          if (detached) return;
          replica = r;
          visible();
          value = {clientID: r.id(), auth};
        } else if (m.type === 'detach') {
          await detach();
        } else {
          if (!replica || !ports.has(port) || detached)
            throw new Error('Port is not attached');
          switch (m.type) {
            case 'connection':
              views.set(
                m.sub,
                replica.watch_connection(data =>
                  port.postMessage({type: 'value', sub: m.sub, data}),
                ),
              );
              break;
            case 'subscribe':
              views.set(
                m.sub,
                replica.watch(m.name, m.args, (data, result, error) =>
                  port.postMessage({
                    type: 'value',
                    sub: m.sub,
                    data,
                    result,
                    error,
                  }),
                ),
              );
              break;
            case 'unsubscribe':
              views.get(m.sub)?.();
              views.delete(m.sub);
              break;
            case 'mutate':
              value = JSON.parse(
                await replica.edit(m.name, m.args, json => {
                  if (!detached && m.report)
                    send({type: 'server', value: JSON.parse(json)});
                }),
              );
              break;
            case 'auth':
              if (typeof m.token !== 'string' || !m.token)
                throw new Error(
                  'setAuth requires a token; use endSession to sign out',
                );
              replica.auth(m.token);
              auth = m.token;
              // Keep surviving handles current if they must re-create the worker.
              for (const peer of ports.keys())
                peer.postMessage({type: 'auth', token: auth});
              break;
            case 'visible':
              ports.get(port).visible = m.visible;
              visible();
              break;
            case 'endSession': {
              const peers = [...ports];
              // Invalidate every handle before yielding, even a suspended tab.
              const closing = peers.map(([p, peer]) => {
                if (p !== port) p.postMessage({type: 'ended'});
                return peer.detach();
              });
              await Promise.all(closing);
              break;
            }
            case 'settled':
              value = await replica.settle();
              break;
            case 'ping':
              break;
            default:
              throw new Error('Unknown worker request');
          }
        }
        send({type: m.type === 'mutate' ? 'saved' : 'reply', value});
      } catch (error) {
        send({type: 'error', message: String(error)});
      } finally {
        if (m.type === 'detach' || m.type === 'endSession') port.close();
      }
    };
  };
}
// WebKit can evaluate its worker entry once more as a dependency of the app
// module. Preserve the existing owner's port map and exclusive writer.
if (
  typeof SharedWorkerGlobalScope !== 'undefined' &&
  self instanceof SharedWorkerGlobalScope &&
  self.location.href === import.meta.url &&
  !self.onconnect
)
  serve();

export async function openPort(module, cache, key, user, session, token) {
  if (
    !globalThis.isSecureContext ||
    !globalThis.SharedWorker ||
    !navigator.locks ||
    !globalThis.indexedDB
  )
    throw new DOMException(
      'Sharing requires a secure context, module SharedWorkers, Web Locks and IndexedDB',
      'NotSupportedError',
    );
  const name = JSON.stringify([
    version,
    appURL(module),
    cache,
    key,
    user ?? null,
    session,
  ]);
  const views = new Map();
  let current,
    next = 0,
    closed = false,
    established = false,
    retry,
    heartbeat,
    clientID;
  let retryDelay = 250;

  function lost(link) {
    if (link !== current) return;
    current = undefined;
    clearInterval(heartbeat);
    link.port.postMessage({type: 'detach'});
    link.port.close();
    const error = new Error('Shared worker disconnected');
    for (const [id, p] of link.pending) {
      const unknown = new Error(
        'Worker did not reply; mutation outcome unknown',
      );
      unknown.name = 'MutationOutcomeUnknownError';
      p.reject(p.type === 'mutate' ? unknown : error);
      link.pending.delete(id);
    }
    // A durable local result need not have reached the server yet.
    for (const notify of link.servers.values())
      queueMicrotask(() =>
        notify({
          type: 'error',
          error: {
            type: 'zero',
            message: 'Server outcome unknown; worker disconnected',
          },
        }),
      );
    link.servers.clear();
    if (!closed && established) {
      clearTimeout(retry);
      retry = setTimeout(() => connect().catch(() => {}), retryDelay);
      retryDelay = Math.min(retryDelay * 2, 10000);
    }
  }
  function call(link, type, fields = {}, onServer) {
    if (link !== current)
      return Promise.reject(new Error('Shared worker disconnected'));
    const id = ++next;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => lost(link), 20000);
      link.pending.set(id, {
        type,
        resolve: v => {
          clearTimeout(timer);
          resolve(v);
        },
        reject: e => {
          clearTimeout(timer);
          reject(e);
        },
      });
      if (onServer) link.servers.set(id, onServer);
      link.port.postMessage({type, id, ...fields});
    });
  }
  const register = (link, sub, v) =>
    call(link, v.type, {sub, name: v.name, args: v.args});
  function connect() {
    if (closed) return Promise.reject(new Error('Shared client is closed'));
    if (current) return current.ready;
    clearTimeout(retry);
    const worker = new SharedWorker(import.meta.url, {type: 'module', name});
    const link = (current = {
      worker,
      port: worker.port,
      pending: new Map(),
      servers: new Map(),
    });
    worker.onerror =
      link.port.onclose =
      link.port.onmessageerror =
        () => lost(link);
    link.port.onmessage = ({data: m}) => {
      if (current !== link) return;
      if (m.type === 'ended') {
        finish();
        lost(link);
        return;
      }
      if (m.type === 'auth') {
        token = m.token;
        return;
      }
      if (m.type === 'value') {
        views
          .get(m.sub)
          ?.notify(
            m.data == null ? undefined : JSON.parse(m.data),
            m.result,
            m.error == null ? undefined : JSON.parse(m.error),
          );
        return;
      }
      if (m.type === 'server') {
        const f = link.servers.get(m.id);
        link.servers.delete(m.id);
        f?.(m.value);
        return;
      }
      const p = link.pending.get(m.id);
      if (!p) return;
      link.pending.delete(m.id);
      if (m.type === 'error') {
        link.servers.delete(m.id);
        p.reject(new Error(m.message));
      } else p.resolve(m.value);
    };
    link.ready = (async () => {
      try {
        const attached = await call(link, 'attach', {
          auth: token,
          visible: !document.hidden,
        });
        clientID = attached.clientID;
        token = attached.auth;
        // Restore subscriptions, never mutation requests.
        await Promise.all([...views].map(([sub, v]) => register(link, sub, v)));
        established = true;
        retryDelay = 250;
        // Port termination is silent in some browsers, even with live views.
        heartbeat = setInterval(
          () => call(link, 'ping').catch(() => {}),
          10000,
        );
        return link;
      } catch (e) {
        lost(link);
        throw e;
      }
    })();
    return link.ready;
  }
  const visibility = () => {
    if (current)
      void current.ready
        .then(link => call(link, 'visible', {visible: !document.hidden}))
        .catch(() => {});
  };
  const hide = e => {
    if (!e.persisted) void close().catch(() => {});
  };
  function finish() {
    closed = true;
    token = undefined;
    clearTimeout(retry);
    clearInterval(heartbeat);
    window.removeEventListener('pagehide', hide);
    document.removeEventListener('visibilitychange', visibility);
    views.clear();
  }
  async function close(type = 'detach') {
    if (closed) return;
    const link = current;
    finish();
    if (link) {
      try {
        await call(link, type);
      } finally {
        lost(link);
      }
    }
  }
  await connect();
  window.addEventListener('pagehide', hide);
  document.addEventListener('visibilitychange', visibility);
  async function subscribe(type, name, args, notify) {
    const link = await connect();
    const sub = ++next,
      v = {type, name, args: JSON.stringify(args), notify};
    views.set(sub, v);
    try {
      await register(link, sub, v);
    } catch (e) {
      views.delete(sub);
      throw e;
    }
    return () => {
      if (views.delete(sub) && current)
        void call(current, 'unsubscribe', {sub}).catch(() => {});
    };
  }
  return {
    get clientID() {
      return clientID;
    },
    onConnection: notify =>
      subscribe('connection', undefined, undefined, notify),
    subscribe: (name, args, notify) =>
      subscribe('subscribe', name, args, notify),
    async mutate(name, args, onServer) {
      return call(
        await connect(),
        'mutate',
        {name, args: JSON.stringify(args), report: !!onServer},
        onServer,
      );
    },
    async setAuth(token) {
      await call(await connect(), 'auth', {token});
    },
    async settled() {
      return call(await connect(), 'settled');
    },
    close: () => close(),
    async endSession() {
      await connect();
      await close('endSession');
    },
  };
}
