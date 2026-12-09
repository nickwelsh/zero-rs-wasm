// Run from rust/ against the disposable conformance E2E server.
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {randomUUID} from 'node:crypto';
import {createRequire} from 'node:module';
import test from 'node:test';
import {setTimeout as delay} from 'node:timers/promises';
import {fileURLToPath} from 'node:url';
import {isDeepStrictEqual} from 'node:util';
import {chromium, firefox, webkit} from 'playwright';
import {makeDefine} from '../../../../../packages/shared/src/build.ts';
import {cacheGate, serveBundle} from '../fixtures/server.mjs';

// esbuild is a pinned dependency of zero-client. Bundle the checkout, never
// an npm release or a Rust reference implementation.
const require = createRequire(
  new URL('../../../../../packages/zero-client/package.json', import.meta.url),
);
const js = require('esbuild').buildSync({
  entryPoints: [fileURLToPath(new URL('./js-client.mjs', import.meta.url))],
  bundle: true,
  format: 'esm',
  define: makeDefine('debug'),
  write: false,
}).outputFiles[0].text;

const pg = new URL(
  process.env.ZERO_E2E_PG ?? 'postgresql://postgres@127.0.0.1/postgres',
);
pg.pathname = '/' + (process.env.ZERO_E2E_DB ?? 'zero_e2e');
const sql = statement =>
  execFileSync(
    'psql',
    [pg.href, '-XAt', '-v', 'ON_ERROR_STOP=1', '-c', statement],
    {encoding: 'utf8'},
  ).trim();
const reader = 'shared-test-reader',
  writer = 'shared-test-writer';

// Compare named checkpoints. Diagnostic output keeps both sides even on a
// timeout or mismatch. One failing client must not prevent running its peer.
function pair(name, scenario, exceptions = {}) {
  const engine = {chromium, firefox, webkit}[
    process.env.VITEST_BROWSER ?? 'chromium'
  ];
  test(`${engine.name()}: ${name}`, async t => {
    const origin = await serveBundle(t, undefined, undefined, [
      ['/js-client.js', js],
    ]);
    const browser = await engine.launch({
      executablePath: engine === chromium ? process.env.CHROME_BIN : undefined,
    });
    t.after(() => browser.close());
    const traces = {};
    for (const kind of ['js', 'wasm'])
      await t.test(kind, {timeout: 120000}, async s => {
        const context = await browser.newContext();
        s.after(() => context.close());
        const gate = await cacheGate(s);
        const id = `parity-${randomUUID()}`;
        sql(
          `INSERT INTO issues (id,title,description,closed,"createdAt") VALUES ('${id}', 'Counter', '', false, 40)`,
        );
        s.after(() => sql(`DELETE FROM issues WHERE id='${id}'`));
        const counter = () => {
          const value = sql(`SELECT "createdAt" FROM issues WHERE id='${id}'`);
          return value === '' ? null : Number(value);
        };
        const open = async (page, auth = writer) => {
          await page.evaluate(
            async ({kind, cache, id, auth}) => {
              if (kind === 'wasm') {
                const url = '/indexeddb_reload.js';
                const {default: init, openSharedClient} = await import(url);
                await init();
                window.client = await openSharedClient(
                  url,
                  cache,
                  id,
                  'shared-test-user',
                  'parity',
                  auth,
                );
              } else {
                window.client = (await import('/js-client.js')).open(
                  cache,
                  id,
                  auth,
                );
              }
              window.results = {};
              await client.onConnection(
                state => (window.connection = state.name),
              );
              await client.subscribe('issues.byID', id, (row, state) => {
                window.time = row?.createdAt;
                window.issueTitle = row?.title;
                window.result = state;
                window.rowPresence?.push(row != null);
              });
              window.advance = (label, target = id) =>
                client.mutate(
                  'issue.advanceTime',
                  target,
                  r => (results[label] = r),
                );
            },
            {kind, cache: gate.url, auth, id},
          );
        };
        const tab = async auth => {
          const page = await context.newPage();
          await page.goto(origin);
          await open(page, auth);
          await page.waitForFunction(
            () =>
              time === 40 &&
              result === 'complete' &&
              connection === 'connected',
          );
          return page;
        };
        const trace = (traces[kind] = {});
        const observe = (label, value) => {
          trace[label] = value;
          s.diagnostic(
            JSON.stringify({client: kind, checkpoint: label, value}, (_, v) =>
              v === undefined ? {$undefined: true} : v,
            ),
          );
          return value;
        };
        await scenario({s, id, tab, open, counter, gate, observe});
      });
    for (const [label, [jsValue, wasmValue]] of Object.entries(exceptions)) {
      assert.deepEqual(traces.js[label], jsValue, `JS ${label}`);
      assert.deepEqual(traces.wasm[label], wasmValue, `WASM ${label}`);
      delete traces.js[label];
      delete traces.wasm[label];
    }
    assert.deepEqual(
      traces.wasm,
      traces.js,
      'unexpected browser parity difference',
    );
  });
}

pair(
  'ordered open issues, relationships, and removal from a live view',
  async ({id, tab, observe}) => {
    const page = await tab(reader);
    await page.evaluate(async () => {
      await client.subscribe('issues.open', undefined, (rows, state) => {
        window.rows = rows;
        window.listState = state;
      });
    });
    await page.waitForFunction(
      id => listState === 'complete' && rows.some(i => i.id === id),
      id,
    );
    const seed = observe(
      'ordered seed rows',
      await page.evaluate(() =>
        rows.filter(i => ['i1', 'i2', 'i3', 'i4'].includes(i.id)),
      ),
    );
    assert.deepEqual(
      seed.map(i => i.id),
      ['i1', 'i3', 'i4'],
    );
    assert.deepEqual(
      seed[0].comments.map(c => c.id),
      ['c1', 'c2'],
    );
    assert.equal(seed[0].owner.name, 'Alice');
    assert.equal(Object.hasOwn(seed[1], 'owner'), true);
    assert.equal(seed[1].owner, undefined);
    assert.equal(seed[1].ownerId, null);
    assert.equal(Object.hasOwn(seed[1], 'labels'), false);
    sql(`UPDATE issues SET closed=true WHERE id='${id}'`);
    await page.waitForFunction(id => !rows.some(i => i.id === id), id);
    observe(
      'after close',
      await page.evaluate(
        id => [rows.some(i => i.id === id), time, listState],
        id,
      ),
    );
  },
);

pair(
  '403 pauses writes; refresh replays the pre-expiry edit',
  async ({tab, observe, counter}) => {
    const page = await tab(reader);
    observe(
      'first edit',
      await page.evaluate(async () => (await advance('first')).type),
    );
    await page.waitForFunction(
      () => connection === 'needs-auth' && time === 41,
    );
    observe('paused', await page.evaluate(() => [connection, time]));
    assert.equal(counter(), 40);
    const local = await page.evaluate(() => advance('paused'));
    observe('edit while paused', local.error?.type ?? local.type);
    if (local.type === 'success') await page.waitForFunction(() => time === 42);
    observe('optimistic counter', await page.evaluate(() => time));
    await page.evaluate(auth => client.setAuth(auth), writer);
    await page.waitForFunction(
      () =>
        connection === 'connected' &&
        result === 'complete' &&
        results.first &&
        results.paused,
    );
    observe(
      'resumed',
      await page.evaluate(() => [connection, results.first.type]),
    );
    observe(
      'paused server outcome',
      await page.evaluate(
        () => results.paused.error?.type ?? results.paused.type,
      ),
    );
    observe('confirmed counter', [await page.evaluate(() => time), counter()]);
  },
  {
    'edit while paused': ['success', 'zero'],
    'optimistic counter': [42, 41],
    'paused server outcome': ['success', 'zero'],
    'confirmed counter': [
      [42, 42],
      [41, 41],
    ],
  },
);

pair(
  'durable offline increment survives a fresh document and client',
  async ({s, tab, open, observe, gate, counter}) => {
    const page = await tab();
    gate.offline();
    await page.waitForFunction(() => connection !== 'connected');
    observe(
      'offline edit',
      await page.evaluate(async () => (await advance('edit')).type),
    );
    await page.waitForFunction(() => time === 41);
    observe('before reload', [await page.evaluate(() => time), counter()]);
    const original = await page.evaluate(async () => {
      // Shared mutation success already includes the IndexedDB barrier.
      await client.flush?.();
      const id = client.clientID;
      await client.close();
      return id;
    });
    await page.reload();
    await open(page);
    await page.waitForFunction(() => time === 41);
    assert.notEqual(await page.evaluate(() => client.clientID), original);
    observe('restored offline', [
      await page.evaluate(() => [time, result]),
      counter(),
    ]);
    gate.online();
    await page.waitForFunction(
      () => time === 41 && result === 'complete' && connection === 'connected',
    );
    await s.waitFor(() => assert.equal(counter(), 41), {
      timeout: 30000,
      interval: 200,
    });
    observe('after reconnect', [await page.evaluate(() => time), counter()]);
  },
);

pair(
  'server deletion rolls back an optimistic increment',
  async ({id, tab, observe, gate, counter}) => {
    const page = await tab();
    gate.offline();
    await page.waitForFunction(() => connection !== 'connected');
    observe(
      'local result',
      await page.evaluate(async () => (await advance('edit')).type),
    );
    await page.waitForFunction(() => time === 41);
    observe('optimistic edit', [await page.evaluate(() => time), counter()]);
    sql(`DELETE FROM issues WHERE id='${id}'`);
    gate.online();
    await page.waitForFunction(
      () => time === undefined && result === 'complete' && results.edit,
    );
    const error = observe(
      'server error after delete',
      await page.evaluate(() => results.edit),
    );
    const missing = {
      type: 'error',
      error: {type: 'app', message: 'Issue not found', details: undefined},
    };
    assert.deepEqual(error, missing);
    assert.deepEqual(
      observe(
        'local error on missing row',
        await page.evaluate(() => advance('missing')),
      ),
      missing,
    );
    assert.equal(sql(`SELECT count(*) FROM issues WHERE id='${id}'`), '0');
  },
);

pair(
  'surviving tab recovers edits from both writers',
  async ({s, tab, open, observe, gate, counter}) => {
    const a = await tab(),
      b = await tab();
    const ids = await Promise.all(
      [a, b].map(page => page.evaluate(() => client.clientID)),
    );
    s.diagnostic(
      `initial sockets=${gate.connections}; distinct client IDs=${new Set(ids).size}`,
    );
    gate.offline();
    await Promise.all(
      [a, b].map(page =>
        page.waitForFunction(() => connection !== 'connected'),
      ),
    );
    observe(
      'local outcomes',
      await Promise.all(
        [a, b].map(page =>
          page.evaluate(async () => (await advance('edit')).type),
        ),
      ),
    );
    await a.evaluate(async () => {
      await client.flush?.();
    });
    assert.equal(counter(), 40);
    await a.close();
    gate.online();
    let timeout;
    try {
      await b.waitForFunction(
        () =>
          time === 42 &&
          result === 'complete' &&
          connection === 'connected' &&
          results.edit,
        undefined,
        {timeout: 30000},
      );
    } catch (e) {
      if (e.name !== 'TimeoutError') throw e;
      timeout = e;
    }
    const survivor = observe('surviving tab and database before reload', [
      await b.evaluate(() => [time, result, connection, results.edit?.type]),
      counter(),
    ]);
    // Distinguish a delayed handoff from a permanently lost edit. This extra
    // document reload cannot retroactively pass the survivor-only checkpoint.
    await b.evaluate(() => client.close());
    await b.reload();
    await open(b);
    try {
      await b.waitForFunction(() => time === 42 && result === 'complete');
      await s.waitFor(() => assert.equal(counter(), 42), {
        timeout: 30000,
        interval: 200,
      });
    } finally {
      observe('after reloading survivor', [
        await b.evaluate(() => time),
        counter(),
      ]);
    }
    if (timeout) throw timeout;
    assert.equal(counter(), 42);
    assert.deepEqual(survivor, [[42, 'complete', 'connected', 'success'], 42]);
  },
);

// Both schedules run B's edit first and close A before B can reach the
// server. Swap only A's durable edit relative to B's failed handshake.
for (const order of ['before', 'after']) {
  for (const change of [
    '',
    'update',
    'deletion',
    'replacement',
    'fresh-ID replacement',
  ])
    twoTabOrdering(order, change);
}

function twoTabOrdering(order, change) {
  const fresh = change === 'fresh-ID replacement';
  const replaced = change === 'replacement' || fresh;
  const serverBase = {
    '': 40,
    'update': 140,
    'deletion': null,
    'replacement': 900,
    'fresh-ID replacement': null,
  }[change];
  const deleted = serverBase === null; // the ID the two mutations target
  const expected = deleted ? null : serverBase + 2;
  const expectedRow = replaced ? ['Replacement', expected] : expected;
  // Missing on both sides does not prove that either edit was processed.
  const checkpoint = deleted ? [null, null, 2] : [expectedRow, expectedRow];
  if (fresh) checkpoint.push(['Replacement', 900], ['Replacement', 900]);
  pair(
    `two-tab ordering: A persists ${order} B retries${change ? ` with server ${change}` : ''}`,
    async ({s, id, tab, open, gate, counter, observe}) => {
      const a = await tab(),
        b = await tab();
      const replacementID = fresh ? `${id}-new` : id;
      const watchFreshRow = () =>
        b.evaluate(async key => {
          window.freshRows = [];
          await client.subscribe('issues.byID', key, (row, state) => {
            freshRows.push(row == null ? null : [row.title, row.createdAt]);
            window.freshState = state;
          });
        }, replacementID);
      if (fresh) {
        s.after(() => sql(`DELETE FROM issues WHERE id='${replacementID}'`));
        await watchFreshRow();
        await b.waitForFunction(
          () => freshState === 'complete' && freshRows.at(-1) === null,
        );
      }
      const [aid, bid] = await Promise.all(
        [a, b].map(p => p.evaluate(() => client.clientID)),
      );
      for (const id of [aid, bid]) assert.match(id, /^[\w-]+$/);
      const db = () =>
        [aid, bid].map(id =>
          Number(
            sql(
              `SELECT "lastMutationID" FROM zero_0.clients WHERE "clientID"='${id}'`,
            ),
          ),
        );
      const start = performance.now();
      const record = (event, detail) =>
        s.diagnostic(
          JSON.stringify({
            ms: Math.round(performance.now() - start),
            event,
            detail,
          }),
        );
      record('writers', {A: aid, B: bid});
      b.on('console', msg => {
        if (msg.text().startsWith('retry-refresh ')) record(msg.text());
      });
      await b.evaluate(() =>
        client.traceRetryRefresh?.(phase =>
          console.debug(`retry-refresh ${phase}: B view ${time}`),
        ),
      );
      b.on('websocket', ws =>
        ws.on('framesent', ({payload}) => {
          const [type, body] = JSON.parse(payload);
          if (type === 'push')
            for (const m of body.mutations)
              record('B socket push', [m.clientID, m.id, m.name]);
        }),
      );
      const attempt = (prev, release = false) =>
        s.waitFor(
          () => {
            const next = gate.held.get(bid);
            assert.ok(next && next !== prev);
            if (release) assert.ok(next.release());
            return next;
          },
          {interval: 10, timeout: 30000},
        );
      gate.holdReconnects(bid);
      const first = await attempt();
      record('B handshake held');
      assert.equal((await b.evaluate(() => advance('B'))).type, 'success');
      await b.waitForFunction(() => time === 41);
      record('B local edit', 41);
      const editA = async () => {
        assert.equal(
          (
            await a.evaluate(async () => {
              const r = await advance('A');
              await client.flush?.();
              return r;
            })
          ).type,
          'success',
        );
        record('A edit durable');
      };
      if (order === 'before') await editA();
      assert.equal(gate.held.get(bid), first);
      first.reject();
      record('B handshake failed');
      const second = await attempt(first);
      record('B next handshake held');
      if (order === 'after') await editA();
      await a.close();
      record('A tab closed');
      const replacementRows = async () => [
        await b.evaluate(
          fresh =>
            fresh ? freshRows.at(-1) : time == null ? null : [issueTitle, time],
          fresh,
        ),
        JSON.parse(
          sql(
            `SELECT json_build_array(title,"createdAt") FROM issues WHERE id='${replacementID}'`,
          ) || 'null',
        ),
      ];
      if (change === 'update') {
        // Both +1 edits used the old base. Commit a distinguishable change
        // to that same field while B's actual upgrade is still held.
        sql(`UPDATE issues SET "createdAt"="createdAt"+100 WHERE id='${id}'`);
      } else if (deleted || replaced) {
        assert.equal(counter(), 40);
        sql(`DELETE FROM issues WHERE id='${id}'`);
        if (replaced) {
          // Distinct commits, with no client push between delete and insert.
          assert.equal(
            observe('database between delete and insert', counter()),
            null,
          );
          sql(
            `INSERT INTO issues (id,title,description,closed,"createdAt") VALUES ('${replacementID}', 'Replacement', '', false, 900)`,
          );
        }
        if (deleted) {
          await b.evaluate(() => {
            window.rowPresence = [];
          });
        }
      }
      const offlineView = await b.evaluate(() => time);
      const offlineDB = counter();
      record('before allowing B online', {
        view: offlineView,
        db: offlineDB,
      });
      assert.ok(offlineView === 41 || offlineView === 42);
      assert.equal(offlineDB, serverBase);
      if (replaced) {
        const beforeReplay = await replacementRows();
        record('rows before replay', beforeReplay);
        assert.deepEqual(beforeReplay, [
          fresh ? null : ['Counter', offlineView],
          ['Replacement', 900],
        ]);
      }
      assert.ok(second.release(), 'the scheduled handshake expired');
      await b.waitForFunction(
        () => results.B && connection === 'connected' && result === 'complete',
      );
      const outcome = await b.evaluate(() => results.B);
      if (deleted) {
        record('B server outcome', outcome);
        assert.deepEqual(
          observe('B rejection', [
            outcome.type,
            outcome.error?.type,
            outcome.error?.message,
          ]),
          ['error', 'app', 'Issue not found'],
        );
      } else {
        if (replaced) observe('B server result', outcome.type);
        assert.equal(outcome.type, 'success');
      }
      const values = async () => {
        if (replaced && !fresh) return replacementRows();
        const pair = [await b.evaluate(() => time ?? null), counter()];
        if (deleted) {
          const [aID, bID] = db();
          pair.push(aid === bid ? aID : aID + bID);
        }
        if (fresh) pair.push(...(await replacementRows()));
        return pair;
      };
      const settled = async label => {
        const deadline = performance.now() + 5000;
        for (;;) {
          const pair = await values();
          if (
            isDeepStrictEqual(pair, checkpoint) ||
            performance.now() >= deadline
          )
            return observe(label, pair);
          await delay(150);
        }
      };
      const firstSync = await settled('after successful reconnect');
      record('B online, B edit acknowledged', {
        values: firstSync,
        lastMutationIDs: db(),
      });

      // Distinguish a dropped live socket followed by immediate success from
      // a failed setup attempt (which takes JS through its retry refresh).
      let retry;
      for (const failSetup of [false, true]) {
        gate.holdReconnects(bid);
        let rejected;
        if (failSetup) {
          rejected = await attempt();
          rejected.reject();
          record('B recovery handshake failed');
        }
        await attempt(rejected, true);
        record('B recovery handshake released');
        await b.waitForFunction(
          () => connection === 'connected' && result === 'complete',
        );
        retry = await settled(
          failSetup
            ? 'after failed setup and retry'
            : 'after second reconnect without reload',
        );
        record('B recovery reconnect', {values: retry, lastMutationIDs: db()});
      }
      if (deleted) {
        const seen = await b.evaluate(() => rowPresence);
        record('B subscription row presence', seen);
        const missing = seen.indexOf(false);
        assert.notEqual(missing, -1, 'B never saw the deletion');
        assert.ok(
          !seen.slice(missing).includes(true),
          'the deleted row reappeared in B',
        );
      }
      if (fresh) {
        const seen = await b.evaluate(() => freshRows);
        record('B fresh-ID subscription', seen);
        for (const row of seen)
          if (row !== null) assert.deepEqual(row, ['Replacement', 900]);
      }
      if (!isDeepStrictEqual(retry, checkpoint)) {
        gate.online();
        await b.evaluate(() => client.close());
        await b.reload();
        await open(b);
        if (fresh) await watchFreshRow();
        await b.waitForFunction(
          n => (time ?? null) === n && result === 'complete',
          expected,
        );
        record('B reloaded', await values());
      }
      await s.waitFor(
        async () => assert.deepEqual(await values(), checkpoint),
        {
          timeout: 30000,
        },
      );
      const lmids = db();
      record('final server ledger', lmids);
      assert.deepEqual(lmids, aid === bid ? [2, 2] : [1, 1]);
      assert.deepEqual(
        firstSync,
        checkpoint,
        'first reconnect should process both edits and reflect the current server row',
      );
    },
  );
}
