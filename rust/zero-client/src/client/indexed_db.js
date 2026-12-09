// One store for this origin, separate from the JS client's storage. Array keys
// group records by [logical name, schema versioned name, ...]. The empty key
// holds the device profile, shared by all databases. No suffix is an array.
const namespace = 'zero-rust-indexeddb';
const range = prefix => IDBKeyRange.bound(prefix, [...prefix, []]);

function transaction(db, body) {
  return new Promise((resolve, reject) => {
    const tx = db.transaction('records', 'readwrite');
    tx.oncomplete = () => resolve();
    tx.onabort = () =>
      reject(tx.error ?? new Error('IndexedDB transaction aborted'));
    try {
      body(tx.objectStore('records'));
    } catch (e) {
      tx.abort();
      reject(e);
    }
  });
}

function acquire(family) {
  return new Promise((resolve, reject) => {
    const released = navigator.locks.request(
      `${namespace}:${family}`,
      {ifAvailable: true},
      lock => {
        if (!lock)
          throw new Error('This replica is already open in another client');
        return new Promise(unlock =>
          resolve(async () => {
            unlock();
            await released;
          }),
        );
      },
    );
    released.catch(reject);
  });
}

export async function openReplica(family, name, profile) {
  const release = await acquire(family);
  let db;
  try {
    db = await new Promise((resolve, reject) => {
      const req = indexedDB.open(namespace, 1);
      req.onupgradeneeded = () => req.result.createObjectStore('records');
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(req.error);
    });
    const replica = new Replica(db, [family, name], release);
    // Use the same transaction to get-or-create the profile when two
    // different replicas open for the first time together.
    let keys, values;
    await transaction(db, store => {
      const req = store.get([]);
      req.onsuccess = () => {
        replica.profile = req.result ?? profile;
        if (req.result === undefined) store.put(profile, []);
      };
      const records = range(replica.prefix);
      keys = store.getAllKeys(records);
      values = store.getAll(records);
    });
    const rows = values.result;
    keys.result.forEach(([, , type, group, key], i) => {
      const value = rows[i];
      switch (type) {
        case 'clients':
          replica.clients = value;
          break;
        case 'snapshot':
          replica.group(group).cookie = value.cookie;
          replica.group(group).last_mutation_ids = value.last_mutation_ids;
          break;
        case 'entry':
          replica.group(group).entries.set(key, value);
          break;
        case 'mutation': {
          const g = replica.group(group);
          g.mutations.set(key, value);
          g.next = Math.max(g.next, key);
          break;
        }
        default:
          throw new Error(`Unknown replica record: ${type}`);
      }
    });
    return replica;
  } catch (e) {
    db?.close();
    await release();
    throw e;
  }
}

const emptyClients = () => ({groups: [], clients: [], deleted_clients: []});

// Also releases a lease when Rust drops an in-flight open future.
export function finishReplica(opening, remove) {
  const finished = opening.then(replica => replica.finish(remove));
  finished.catch(() => {});
  return finished;
}

export class Replica {
  constructor(db, prefix, release) {
    this.db = db;
    this.prefix = prefix;
    this.release = release;
    this.clients = emptyClients();
    this.groups = new Map();
    this.tail = Promise.resolve();
  }

  group(id) {
    if (!this.groups.has(id))
      this.groups.set(id, {
        cookie: null,
        last_mutation_ids: {},
        entries: new Map(),
        mutations: new Map(),
        next: 0,
      });
    return this.groups.get(id);
  }

  load() {
    return JSON.stringify({...this.clients, profile_id: this.profile});
  }

  loadGroup(id) {
    const {entries, mutations, cookie, last_mutation_ids} = this.group(id);
    return JSON.stringify({
      entries: Object.fromEntries(entries),
      mutations: [...mutations.values()],
      cookie,
      last_mutation_ids,
    });
  }

  enqueue(body) {
    this.tail = this.tail.then(() => transaction(this.db, body));
    // Keep a rejected barrier for flush and skip every subsequent write.
    this.tail.catch(e => {
      this.failure = e;
    });
  }

  write(encoded) {
    if (this.failure) throw this.failure;
    const batch = [];
    const put = (key, value) =>
      batch.push(store => store.put(value, [...this.prefix, ...key]));
    const del = key =>
      batch.push(store => store.delete(range([...this.prefix, ...key])));
    let clientsChanged = false;
    for (const op of JSON.parse(encoded)) {
      const [[kind, data]] = Object.entries(op);
      switch (kind) {
        case 'PutGroup':
        case 'PutClient': {
          const list =
            kind === 'PutGroup' ? this.clients.groups : this.clients.clients;
          const i = list.findIndex(r => r.id === data.id);
          if (i === -1) list.push(data);
          else list[i] = data;
          clientsChanged = true;
          break;
        }
        case 'DeleteClients':
          this.clients.clients = this.clients.clients.filter(
            c => !data.includes(c.id),
          );
          clientsChanged = true;
          break;
        case 'SetDeletedClients':
          this.clients.deleted_clients = data;
          clientsChanged = true;
          break;
        case 'DeleteGroup':
          this.clients.groups = this.clients.groups.filter(g => g.id !== data);
          this.groups.delete(data);
          for (const type of ['snapshot', 'entry', 'mutation'])
            del([type, data]);
          clientsChanged = true;
          break;
        case 'AddMutation': {
          const g = this.group(data.group);
          // Persist insertion order across client IDs and wall-clock changes.
          const seq = ++g.next;
          g.mutations.set(seq, data.mutation);
          put(['mutation', data.group, seq], data.mutation);
          break;
        }
        case 'SetAggregateWrites': {
          for (const [seq, m] of this.group(data.group).mutations) {
            if (m.client_id !== data.client_id || m.id !== data.id) continue;
            const updated = {...m, aggregate_writes: data.writes};
            this.group(data.group).mutations.set(seq, updated);
            put(['mutation', data.group, seq], updated);
            break;
          }
          break;
        }
        case 'UpdateSnapshot':
        case 'DeleteConfirmedMutations': {
          const g = this.group(data.group);
          if (kind === 'UpdateSnapshot') {
            if (data.cleared) {
              g.entries.clear();
              del(['entry', data.group]);
            }
            for (const [key, value] of data.changes) {
              const k = ['entry', data.group, key];
              if (value.length) {
                g.entries.set(key, value[0]);
                put(k, value[0]);
              } else {
                g.entries.delete(key);
                del(k);
              }
            }
            g.cookie = data.cookie;
            g.last_mutation_ids = data.last_mutation_ids;
            put(['snapshot', data.group], {
              cookie: g.cookie,
              last_mutation_ids: g.last_mutation_ids,
            });
          }
          for (const [seq, m] of g.mutations) {
            if (m.id <= (data.last_mutation_ids[m.client_id] ?? 0)) {
              g.mutations.delete(seq);
              del(['mutation', data.group, seq]);
            }
          }
          break;
        }
        default:
          throw new Error(`Unknown storage operation: ${kind}`);
      }
    }
    if (clientsChanged) put(['clients'], structuredClone(this.clients));
    this.enqueue(store => {
      for (const change of batch) change(store);
    });
  }

  reset() {
    this.groups.clear();
    this.clients = emptyClients();
    this.enqueue(store => store.delete(range(this.prefix)));
  }

  flush() {
    return this.tail;
  }

  finish(remove) {
    if (remove && this.closed)
      throw new Error('Delete the replica before closing it');
    if (this.closed) return this.closed;
    this.closed = (async () => {
      try {
        if (remove) {
          // Delete even if a previous write failed (for example, quota).
          await this.tail.catch(() => {});
          await transaction(this.db, store =>
            store.delete(range(this.prefix.slice(0, 1))),
          );
        } else await this.tail;
      } finally {
        this.db.close();
        await this.release();
      }
    })();
    this.closed.catch(() => {}); // Drop cannot await the close.
    return this.closed;
  }
}
