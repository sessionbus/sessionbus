// SPDX-License-Identifier: MIT
"use strict";

const test = require("node:test"), assert = require("node:assert/strict");
const { Caller, Connection, Transfers } = require("./index.js");
const { pair } = require("./test-support.js");

const identity = { session_id: "source@local", product: "test", groups: [], info: {} };
const offer = { target: "destination@local", source: "/local/source", name: "file" };
const descriptor = { id: "one", sender: "source@local", receiver: "destination@local", created_by: "source", name: "file", state: "offered", bytes: 0 };

function rawFixture(t, capabilities = ["transfer/1"], transfers = new Transfers()) {
  const [one, two] = pair(), scope = new AbortController(), incoming = [];
  let client, bus;
  client = new Connection(one, true, request => {
    if (!transfers.handleConnectionRequest(client, request)) throw new Error("unexpected callback");
  });
  bus = new Connection(two, false, request => {
    incoming.push(request);
    if (request.method === "lane.models" && !capabilities?.includes("lane-models/1")) {
      void bus.error(request, -32600).finally(() => bus.close());
      return;
    }
    let result;
    switch (request.method) {
      case "session.hello": result = capabilities?.length ? { capabilities } : {}; break;
      case "session.list": result = { sessions: [] }; break;
      case "lane.models": result = { product: "test", host: "local", state: "available", models: ["p/m"] }; break;
      default: result = descriptor;
    }
    void bus.result(request, result).catch(() => bus.close());
  });
  t.after(async () => {
    scope.abort(); client.close(); bus.close();
    await transfers.closeConnectionGeneration(client);
  });
  return { transfers, client, bus, scope, incoming };
}

test("raw hello observer can synchronously offer on its admitted transfer generation", { timeout: 2000 }, async t => {
  const f = rawFixture(t); let offered;
  await f.transfers.helloObserved(f.client, identity, f.scope.signal, undefined, () => {
    offered = f.transfers.offer(offer);
  });
  assert.deepEqual(await offered, descriptor);
  assert.deepEqual(f.incoming.map(request => request.method), ["session.hello", "transfer.offer"]);
  assert.equal(f.transfers.pending, 1);
});

test("raw legacy hello observes ordinary readiness without enabling transfers", { timeout: 2000 }, async t => {
  const f = rawFixture(t, null); let seen = 0;
  await f.transfers.helloObserved(f.client, identity, f.scope.signal, undefined, () => {
    seen++;
    assert.throws(() => f.transfers.offer(offer), /unsupported_transfer/);
  });
  assert.equal(seen, 1); assert.equal(f.transfers.current, null);
  assert.deepEqual(f.incoming.map(request => request.method), ["session.hello"]);
});

test("raw hello does not publish readiness for a cancelled native identity", { timeout: 2000 }, async t => {
  const f = rawFixture(t), reason = new Error("identity ended"); let seen = 0;
  f.scope.abort(reason);
  await assert.rejects(f.transfers.helloObserved(f.client, identity, f.scope.signal, undefined, () => { seen++; }), error => error === reason);
  assert.equal(seen, 0); assert.equal(f.transfers.generations.size, 0);
});

test("rejected raw hello observer retires its captured transfer generation", { timeout: 2000 }, async t => {
  const f = rawFixture(t), reason = new Error("observer refused"); let captured, offered;
  await assert.rejects(f.transfers.helloObserved(f.client, identity, f.scope.signal, undefined, () => {
    captured = f.transfers.current;
    offered = f.transfers.offer(offer); void offered.catch(() => {});
    throw reason;
  }), error => error === reason);
  assert.ok(captured); await Promise.allSettled([offered]); await captured.finished.promise;
  assert.equal(captured.controller.signal.aborted, true);
  assert.equal(f.transfers.current, null); assert.equal(f.transfers.pending, 0); assert.equal(f.transfers.active, 0);
});

test("rejected raw hello observer cannot retire its synchronous successor", { timeout: 2000 }, async t => {
  const first = rawFixture(t), next = rawFixture(t, ["transfer/1"], first.transfers);
  const reason = new Error("old observer refused"); let captured, successor;
  await assert.rejects(first.transfers.helloObserved(first.client, identity, first.scope.signal, undefined, () => {
    captured = first.transfers.current;
    successor = first.transfers.attach(next.client, next.scope.signal, true);
    throw reason;
  }), error => error === reason);
  assert.ok(captured); await captured.finished.promise;
  await first.transfers.closeConnectionGeneration(first.client);
  assert.ok(successor); assert.equal(first.transfers.current, successor);
  assert.equal(successor.controller.signal.aborted, false);
  assert.deepEqual(await next.transfers.offer(offer), descriptor);
  assert.deepEqual(next.incoming.map(request => request.method), ["transfer.offer"]);
});

test("same-wire hello preserves unchanged lifetime but replaces a new identity lifetime", { timeout: 2000 }, async t => {
  const f = rawFixture(t), next = new AbortController();
  t.after(() => next.abort());
  await f.transfers.helloObserved(f.client, identity, f.scope.signal);
  const first = f.transfers.current;
  await f.transfers.offer(offer);
  await f.transfers.helloObserved(f.client, { ...identity, info: { title: "metadata" } }, f.scope.signal);
  assert.equal(f.transfers.current, first); assert.equal(first.bindings.has("one"), true);
  await f.transfers.helloObserved(f.client, { ...identity, session_id: "next@local" }, next.signal);
  f.scope.abort(new Error("old identity ended")); await first.finished.promise;
  assert.deepEqual(await f.transfers.offer(offer), descriptor);
  const current = f.transfers.current;
  assert.notEqual(current, first); assert.equal(first.bindings.size, 0);
  next.abort(); await current.finished.promise;
  assert.throws(() => f.transfers.offer(offer), /unsupported_transfer/);
  assert.equal(f.transfers.pending, 0); assert.equal(f.transfers.active, 0);
});

test("cancelled same-wire attachment never displaces the live identity", { timeout: 2000 }, async t => {
  const f = rawFixture(t), stale = new AbortController();
  await f.transfers.helloObserved(f.client, identity, f.scope.signal);
  const first = f.transfers.current;
  stale.abort();
  for (const enabled of [false, true]) {
    assert.equal(f.transfers.attach(f.client, stale.signal, enabled), null);
    assert.equal(f.transfers.current, first);
  }
  assert.deepEqual(await f.transfers.offer(offer), descriptor);
});

test("raw model discovery follows the latest accepted hello without disrupting list", { timeout: 2000 }, async t => {
  const capabilities = [], f = rawFixture(t, capabilities);
  const caller = new Caller(f.client);
  const request = { product: "test" };
  const hello = (seen) => f.transfers.helloObserved(f.client, identity, f.scope.signal, undefined, seen);
  const methods = () => f.incoming.map(request => request.method);
  const requireUnsupported = async () => {
    const before = methods();
    await assert.rejects(caller.models(request), /lane model discovery unsupported/);
    assert.deepEqual(methods(), before);
    assert.deepEqual(await caller.list({}), { sessions: [] });
  };

  await hello();
  await requireUnsupported();
  assert.equal(f.incoming[0].params.info.sessionbus_lane_models, 1);
  assert.deepEqual(identity.info, {});

  capabilities.push("lane-models/1");
  let published;
  await hello(() => { published = caller.models(request); });
  assert.deepEqual(await published, { product: "test", host: "local", state: "available", models: ["p/m"] });

  capabilities.pop();
  await hello();
  await requireUnsupported();

  capabilities.push("lane-models/1");
  const reason = new Error("owner refused publication");
  let rejectedObserverCalled = false;
  await assert.rejects(hello(() => {
    rejectedObserverCalled = true;
    throw reason;
  }), error => error === reason || error.message === "sessionbus connection closed");
  assert.equal(rejectedObserverCalled, true);
  assert.equal(f.client.signal.aborted, true);
  await assert.rejects(caller.models(request), /sessionbus connection closed/);
  assert.equal(methods().filter(method => method === "lane.models").length, 1);
});

test("raw model downgrade releases an aborted request waiting for dispatch", { timeout: 2000 }, async t => {
  const f = rawFixture(t, ["lane-models/1"]);
  await f.transfers.helloObserved(f.client, identity, f.scope.signal);
  const caller = new Caller(f.client);
  let receiveHello;
  const received = new Promise(resolve => { receiveHello = resolve; });
  f.bus.handler = request => {
    f.incoming.push(request);
    receiveHello(request);
  };
  const rehello = f.transfers.helloObserved(f.client, identity, f.scope.signal);
  const request = await received;
  assert.equal(request.method, "session.hello");
  const lastID = f.client.next;

  // Hold a queued write while the reader observes the downgrade.
  const cancellation = new AbortController(), reason = new Error("model query cancelled");
  f.client.pumping = true;
  const pending = caller.models({ product: "test" }, cancellation.signal);
  void pending.catch(() => {});
  try {
    assert.equal(f.client.normalPending, 2);
    await f.bus.result(request, {});
    await rehello;
    cancellation.abort(reason);
  } finally {
    f.client.pumping = false;
    f.client._pump();
  }
  await assert.rejects(pending, error => error === reason);
  assert.equal(f.client.next, lastID);
  assert.equal(f.client.normalPending, 0);
  assert.equal(f.client.controlWrites, 0);
  assert.equal(f.client.writeBytes, 0);
  assert.deepEqual(f.incoming.map(value => value.method), ["session.hello", "session.hello"]);
});
