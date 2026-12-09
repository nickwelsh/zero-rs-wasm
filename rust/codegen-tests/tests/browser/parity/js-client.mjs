import {ReplicacheImpl} from '../../../../../packages/replicache/src/replicache-impl.ts';
import {Zero} from '../../../../../packages/zero-client/src/client/zero.ts';
import {
  schema,
  queries,
  mutators,
} from '../../../../../packages/zero-conformance/src/e2e/app.ts';
import {mustGetMutator} from '../../../../../packages/zql/src/mutate/mutator-registry.ts';
import {mustGetQuery} from '../../../../../packages/zql/src/query/query-registry.ts';

// Adapt only the calling convention. Rows, view status, connection state and
// mutation outcomes come from the fork's Zero client and real IndexedDB.
export function open(cacheURL, storageKey, auth) {
  const zero = new Zero({
    cacheURL,
    storageKey,
    schema,
    mutators,
    auth,
    userID: 'shared-test-user',
    kvStore: 'idb',
  });
  return {
    clientID: zero.clientID,
    onConnection(notify) {
      notify(zero.connection.state.current);
      return zero.connection.state.subscribe(notify);
    },
    subscribe(name, args, notify) {
      const query = mustGetQuery(queries, name);
      const view = zero.materialize(args === undefined ? query() : query(args));
      view.addListener(notify);
      return () => view.destroy();
    },
    mutate(name, args, notify) {
      const {client, server} = zero.mutate(
        mustGetMutator(mutators, name)(args),
      );
      server.then(notify);
      return client;
    },
    setAuth: auth => zero.connection.connect({auth}),
    // Observe only in the survivor's JS realm. Return the original promise;
    // never request a refresh, delay it, or change its result for the test.
    traceRetryRefresh(notify) {
      const run = ReplicacheImpl.prototype.runRefresh;
      ReplicacheImpl.prototype.runRefresh = function () {
        notify('start');
        const done = run.call(this);
        done.then(
          () => notify('finish'),
          () => notify('error'),
        );
        return done;
      };
    },
    // Inspector reads refresh and persist the local DAG. This is a durability
    // barrier for the reload/close tests, not a simulated recovery or ack.
    flush: () => zero.inspector.clients(),
    close: () => zero.close(),
  };
}
