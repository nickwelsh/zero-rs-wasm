// Run from rust/ with the same Wasm bundle and disposable database as reload.mjs.
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {randomUUID} from 'node:crypto';
import {globSync, readFileSync} from 'node:fs';
import {createServer} from 'node:http';
import net from 'node:net';
import test from 'node:test';
import {chromium, firefox, webkit} from 'playwright';

async function listen(server, t) {
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  return `http://127.0.0.1:${server.address().port}`;
}

for (const engine of [chromium, firefox, webkit])
  for (const crash of [false, true]) {
    test(
      `${engine.name()}: two tabs recover two edits after ${crash ? 'worker death before reply' : 'the first tab closes'}`,
      {timeout: 90000},
      async t => {
        const pg = new URL(
          process.env.ZERO_E2E_PG ?? 'postgresql://postgres@127.0.0.1/postgres',
        );
        pg.pathname = '/' + (process.env.ZERO_E2E_DB ?? 'zero_e2e');
        const sql = query =>
          execFileSync(
            'psql',
            [pg.href, '-XAt', '-v', 'ON_ERROR_STOP=1', '-c', query],
            {encoding: 'utf8'},
          ).trim();
        const issueID = `worker-${randomUUID()}`;
        sql(
          `INSERT INTO issues (id, title, description, closed, "createdAt") VALUES ('${issueID}', 'Worker counter', '', false, 40)`,
        );
        const counter = () =>
          Number(sql(`SELECT "createdAt" FROM issues WHERE id = '${issueID}'`));

        // A real TCP gate: when closed no worker, including a replacement, can sync.
        const cache = new URL(
          process.env.ZERO_E2E_URL ?? 'ws://127.0.0.1:4848',
        );
        const sockets = new Set();
        let online = true,
          connections = 0;
        const cacheURL = await listen(
          net.createServer(socket => {
            if (!online) return socket.destroy();
            connections++;
            sockets.add(socket);
            const upstream = net.connect(Number(cache.port), cache.hostname);
            socket.on('close', () => {
              sockets.delete(socket);
              upstream.destroy();
            });
            upstream.on('close', () => socket.destroy());
            socket.on('error', () => socket.destroy());
            upstream.on('error', () => socket.destroy());
            socket.pipe(upstream).pipe(socket);
          }),
          t,
        );

        const dir = 'target/indexeddb-web/';
        const assets = new Map([
          ['/', '<!doctype html><title>Shared worker test</title>'],
        ]);
        for (const file of [
          'indexeddb_reload.js',
          'indexeddb_reload_bg.wasm',
          ...globSync('snippets/**/*.js', {cwd: dir}),
        ]) {
          assets.set('/' + file, readFileSync(dir + file));
        }
        if (crash) {
          // Stop at the actual output boundary, after the IDB commit but before the
          // tab learns that its second edit was saved. Never patch the Rust store.
          const worker = [...assets.keys()].find(f => f.endsWith('/shared.js'));
          assert.ok(worker);
          assets.set(
            worker,
            `
        if (typeof document === 'undefined') {
        const send = MessagePort.prototype.postMessage;
        let saves = 0;
        MessagePort.prototype.postMessage = function(message, ...args) {
          if (message.type === 'saved' && ++saves === 2) { self.close(); return; }
          return send.call(this, message, ...args);
        };
        }
      ` + assets.get(worker),
          );
        }
        const origin = await listen(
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

        const browser = await engine.launch({
          executablePath:
            engine === chromium ? process.env.CHROME_BIN : undefined,
        });
        t.after(() => browser.close());
        const context = await browser.newContext();
        const pages = await Promise.all([context.newPage(), context.newPage()]);
        const [a, b] = pages;
        const open = page =>
          page.evaluate(
            async ({cacheURL, issueID, survivingTab}) => {
              const url = '/indexeddb_reload.js';
              const {
                default: init,
                openSharedClient,
                watch_issue,
                advance_issue,
              } = await import(url);
              await init();
              window.join = (
                session = 'test',
                user = 'shared-test-user',
                token = 'shared-test-reader',
              ) =>
                openSharedClient(url, cacheURL, issueID, user, session, token);
              window.shared = await join();
              const notify = (time, state) => {
                window.value = time;
                window.result = state;
                window.source = shared.clientID;
              };
              window.stop = survivingTab
                ? await watch_issue(shared, issueID, notify)
                : await shared.subscribe('issues.byID', issueID, (row, state) =>
                    notify(row?.createdAt, state),
                  );
              await shared.onConnection(state => {
                window.connection = state.name;
              });
              window.advance = survivingTab
                ? () =>
                    shared.mutate('issue.advanceTime', issueID, outcome => {
                      window.outcome = outcome;
                    })
                : () => advance_issue(shared, issueID);
              return shared.clientID;
            },
            {issueID, cacheURL, survivingTab: page === b},
          );
        await Promise.all(pages.map(page => page.goto(origin)));
        const [original, peer] = await Promise.all(pages.map(open));
        assert.match(original, /^[A-Za-z0-9_-]{21}$/);
        assert.equal(peer, original);
        await Promise.all(
          pages.map(page =>
            page.waitForFunction(() => value === 40 && result === 'complete'),
          ),
        );
        assert.equal(connections, 1);
        // Only the refreshed credential can write. The tab which supplies it
        // closes before sync; in the crash case the worker itself is gone too.
        await a.evaluate(() => shared.setAuth('shared-test-writer'));
        if (!crash) {
          // A different login generation must not join the authenticated writer.
          await assert.rejects(
            b.evaluate(() => join('another-login')),
            /already open/,
          );
          await assert.rejects(
            b.evaluate(() => shared.subscribe('missing.query', null, () => {})),
            /Unknown query/,
          );
          assert.equal(
            (await b.evaluate(() => shared.mutate('missing.mutator'))).type,
            'error',
          );
        }
        online = false;
        for (const socket of sockets) socket.destroy();

        if (crash) {
          assert.equal((await a.evaluate(() => advance())).type, 'success');
          // A worker can die silently. A lost reply must not cause a second edit.
          await assert.rejects(
            b.evaluate(() => advance()),
            /outcome unknown/,
          );
          await a.close();
          // No reopen, resubscribe or mutation retry in application code.
          await b.waitForFunction(
            old => source !== old && value === 42 && result === 'cached',
            original,
          );
        } else {
          for (const outcome of await Promise.all(
            pages.map(page => page.evaluate(() => advance())),
          ))
            assert.equal(outcome.type, 'success');
          await Promise.all(
            pages.map(page => page.waitForFunction(() => value === 42)),
          );
          await a.close();
          assert.equal(await b.evaluate(() => shared.clientID), original);
        }
        await b.waitForFunction(() => value === 42);
        assert.equal(counter(), 40);
        online = true;
        await t.waitFor(() => assert.equal(counter(), 42), {
          timeout: 30000,
          interval: 200,
        });
        await b.waitForFunction(
          () =>
            result === 'complete' && value === 42 && connection === 'connected',
        );
        assert.equal(await b.evaluate(() => shared.settled()), true);
        assert.equal(counter(), 42);
        assert.equal(
          sql(
            `SELECT "lastMutationID" FROM zero_0.clients WHERE "clientID" = '${original}'`,
          ),
          '2',
        );
        if (!crash)
          await b.waitForFunction(() => window.outcome?.type === 'success');
        await b.evaluate(async () => {
          stop();
          window.peer = await join();
          await shared.endSession();
        });
        await assert.rejects(
          b.evaluate(() => peer.settled()),
          /closed|attached|disconnect/i,
        );
        // Ending the generation releases the lease even with its documents open.
        await b.evaluate(async () => {
          const next = await join('next-login');
          await next.close();
        });
        await assert.rejects(
          b.evaluate(() => {
            Object.defineProperty(window, 'SharedWorker', {value: undefined});
            return join();
          }),
          /Sharing requires/,
        );
        t.diagnostic(
          `one initial socket; Postgres 40 while offline, 42 after reconnect; original client lastMutationID=2; persisted queue empty`,
        );
      },
    );
  }
