import {globSync, readFileSync} from 'node:fs';
import {createServer} from 'node:http';
import net from 'node:net';

async function listen(server, t) {
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  return `http://127.0.0.1:${server.address().port}`;
}

export async function serveBundle(t, workerSetup, setupArg, extra = []) {
  const dir = 'target/indexeddb-web/';
  const assets = new Map([
    ['/', '<!doctype html><title>Browser client test</title>'],
    ...extra,
  ]);
  for (const file of [
    'indexeddb_reload.js',
    'indexeddb_reload_bg.wasm',
    ...globSync('snippets/**/*.js', {cwd: dir}),
  ]) {
    let body = readFileSync(dir + file);
    if (workerSetup && file.endsWith('/shared.js')) {
      body =
        `if (typeof document === 'undefined' && !self.onconnect) (${workerSetup})(${JSON.stringify(setupArg)});\n` +
        body;
    }
    assets.set('/' + file, body);
  }
  return listen(
    createServer((req, res) => {
      if (!assets.has(req.url)) return res.writeHead(404).end();
      const mime =
        req.url === '/'
          ? 'text/html'
          : req.url.endsWith('.wasm')
            ? 'application/wasm'
            : 'text/javascript';
      res.writeHead(200, {'content-type': mime}).end(assets.get(req.url));
    }),
    t,
  );
}

// Cut the actual TCP connections, including sockets owned by a SharedWorker.
export async function cacheGate(t) {
  const cache = new URL(process.env.ZERO_E2E_URL ?? 'ws://127.0.0.1:4848');
  const sockets = new Set();
  const held = new Map();
  let mode = 'online',
    connections = 0;
  const url = await listen(
    net.createServer(socket => {
      if (mode === 'offline') return socket.destroy();
      sockets.add(socket);
      socket.on('close', () => sockets.delete(socket));
      socket.on('error', () => socket.destroy());
      function forward(prefix) {
        connections++;
        const upstream = net.connect(Number(cache.port || 80), cache.hostname);
        socket.on('close', () => upstream.destroy());
        upstream.on('close', () => socket.destroy());
        upstream.on('error', () => socket.destroy());
        if (prefix) upstream.write(prefix);
        socket.pipe(upstream).pipe(socket);
      }
      if (mode === 'online') return forward();

      // Park a real WebSocket upgrade before a byte reaches zero-cache. Read
      // only as far as the request line, then relay the original bytes intact.
      let prefix = Buffer.alloc(0);
      function read(chunk) {
        prefix = Buffer.concat([prefix, chunk]);
        const end = prefix.indexOf('\r\n');
        if (end < 0) return;
        socket.pause().off('data', read);
        const path = prefix.toString('ascii', 0, end).split(' ')[1];
        const id = new URL(path, url).searchParams.get('clientID');
        if (id !== mode) return socket.destroy();
        const attempt = {
          reject: () => socket.destroy(),
          release() {
            if (socket.destroyed || held.get(id) !== attempt) return false;
            held.delete(id);
            forward(prefix);
            return true;
          },
        };
        held.set(id, attempt);
        socket.once('close', () => {
          if (held.get(id) === attempt) held.delete(id);
        });
      }
      socket.on('data', read);
    }),
    t,
  );
  return {
    url,
    held,
    get connections() {
      return connections;
    },
    offline() {
      mode = 'offline';
      for (const socket of sockets) socket.destroy();
    },
    holdReconnects(clientID) {
      mode = clientID;
      for (const socket of sockets) socket.destroy();
    },
    online() {
      mode = 'online';
    },
  };
}
