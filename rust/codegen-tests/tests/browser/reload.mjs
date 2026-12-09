// Run from rust/ against the existing zero-cache e2e fixture. Playwright
// serves only the Wasm bundle; the page and sync socket use the live fixture.
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {randomUUID} from 'node:crypto';
import test from 'node:test';
import {chromium, firefox, webkit} from 'playwright';

for (const engine of [chromium, firefox, webkit]) {
  test(
    `${engine.name()}: offline edits survive a document reload and sync under the original client ID`,
    {timeout: 90000},
    async t => {
      const browser = await engine.launch({
        executablePath:
          engine === chromium ? process.env.CHROME_BIN : undefined,
      });
      t.after(() => browser.close());
      const context = await browser.newContext();
      const cache =
        process.env.ZERO_E2E_URL?.replace(/^ws/, 'http') ??
        'http://127.0.0.1:4848';
      const origin = new URL(cache).origin;
      await context.route(
        `${origin}/{indexeddb_reload*,snippets/**}`,
        route => {
          const path = new URL(route.request().url()).pathname;
          return route.fulfill({
            path: `target/indexeddb-web${path}`,
            contentType: path.endsWith('.wasm')
              ? 'application/wasm'
              : 'text/javascript',
          });
        },
      );
      await context.addInitScript(() => {
        window.WebSocket = class extends WebSocket {
          constructor(...args) {
            if (sessionStorage.offline) throw new Error('Socket offline');
            super(...args);
            window.socket = this;
          }
        };
      });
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
      const key = randomUUID();
      const open = (page, storageKey = key) =>
        page.evaluate(
          async ([cache, key]) => {
            const {default: init, Client} =
              await import('/indexeddb_reload.js');
            await init();
            window.client = await Client.open(cache, key);
            return [client.client_id(), client.group_id()];
          },
          [cache, storageKey],
        );

      const page = await context.newPage();
      page.on('console', msg => {
        if (msg.type() === 'error') console.error(msg.text());
      });
      page.on('pageerror', err => console.error(err));
      await page.goto(origin);
      const [original, group] = await open(page);
      assert.match(original, /^[A-Za-z0-9_-]{21}$/);
      const id = `reload-${original}`;
      const count = () =>
        sql(
          `SELECT count(*) FROM issues WHERE id = '${id}' AND title = 'Created offline'`,
        );
      const other = await context.newPage();
      await other.goto(origin);
      await assert.rejects(open(other), /already open/);
      await open(other, key + '-other'); // an unrelated replica is independent
      await page.waitForFunction(
        () => client.complete() && client.has('i3', 'Emoji 😀 in titles'),
      );
      await page.evaluate(() => {
        sessionStorage.offline = '1';
        socket.close();
      });
      await page.waitForFunction(() => client.connecting());
      assert.equal(
        await page.evaluate(id => {
          client.create(id);
          return client.has(id, 'Created offline');
        }, id),
        true,
      );
      await page.evaluate(() => client.flush());
      assert.equal(count(), '0');

      await page.reload(); // no close, new JS realm and Wasm instance, still offline
      const [fresh, restoredGroup] = await open(page);
      assert.notEqual(fresh, original);
      assert.equal(restoredGroup, group);
      assert.equal(
        await page.evaluate(
          id =>
            !window.socket &&
            client.has('i3', 'Emoji 😀 in titles') &&
            client.has(id, 'Created offline'),
          id,
        ),
        true,
      );
      assert.equal(count(), '0');

      // A new client can append to a restored queue without overwriting the
      // original pending mutation. Lose the second JS realm before reconnect.
      const second = id + '-second';
      await page.evaluate(async id => {
        client.create(id);
        await client.flush();
      }, second);
      await page.reload();
      await open(page);
      assert.equal(
        await page.evaluate(
          id =>
            client.has(id, 'Created offline') &&
            client.has(id + '-second', 'Created offline'),
          id,
        ),
        true,
      );

      await page.evaluate(() => {
        delete sessionStorage.offline;
        client.reconnect();
      });
      await page.waitForFunction(() => client.complete());
      assert.equal(await page.evaluate(() => client.settled()), true);
      assert.equal(count(), '1');
      assert.equal(
        sql(
          `SELECT count(*) FROM issues WHERE id = '${second}' AND title = 'Created offline'`,
        ),
        '1',
      );
      assert.match(fresh, /^[A-Za-z0-9_-]{21}$/);
      assert.equal(
        sql(
          `SELECT "lastMutationID" FROM zero_0.clients WHERE "clientID" IN ('${original}', '${fresh}')`,
        ),
        '1\n1',
      );
      await page.evaluate(() => client.flush());
      await page.evaluate(() => (sessionStorage.offline = '1'));
      await page.reload();
      await open(page);
      assert.equal(
        await page.evaluate(id => client.has(id, 'Created offline'), id),
        true,
      );
      assert.equal(await page.evaluate(() => client.settled()), true); // confirmed edits are no longer pending
      await page.evaluate(() => client.delete());
      const [, emptyGroup] = await open(page);
      assert.notEqual(emptyGroup, group);
      assert.equal(
        await page.evaluate(id => client.has(id, 'Created offline'), id),
        false,
      );
    },
  );
}
