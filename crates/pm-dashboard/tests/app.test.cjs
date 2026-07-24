"use strict";

const assert = require("node:assert/strict");
const path = require("node:path");
const { beforeEach, test } = require("node:test");

const dashboard = require("../static/app.js");
const liveFixture = require(path.join(
  __dirname,
  "../../pm-marketdata/tests/fixtures/same-timestamp-rest-prefix.json",
));

class FakeClassList {
  constructor(owner) {
    this.owner = owner;
  }

  values() {
    return new Set(this.owner.className.split(/\s+/).filter(Boolean));
  }

  add(...names) {
    const values = this.values();
    for (const name of names) values.add(name);
    this.owner.className = [...values].join(" ");
  }

  remove(...names) {
    const values = this.values();
    for (const name of names) values.delete(name);
    this.owner.className = [...values].join(" ");
  }

  contains(name) {
    return this.values().has(name);
  }
}

class FakeElement {
  constructor(tagName, id = null) {
    this.tagName = tagName.toUpperCase();
    this.id = id;
    this.className = "";
    this.children = [];
    this._text = "";
    this._html = "";
    this.value = "";
    this.checked = false;
    this.hidden = false;
    this.style = { setProperty: (name, value) => (this.style[name] = value) };
    this.classList = new FakeClassList(this);
  }

  append(...children) {
    for (const child of children) {
      this.children.push(
        child instanceof FakeElement ? child : new FakeText(String(child)),
      );
    }
  }

  addEventListener() {}

  querySelector(selector) {
    const wanted = selector.toUpperCase();
    for (const child of this.children) {
      if (child.tagName === wanted) return child;
      const nested = child.querySelector(selector);
      if (nested) return nested;
    }
    return null;
  }

  set innerHTML(value) {
    this._html = String(value);
    this._text = "";
    this.children = [];
  }

  get innerHTML() {
    return this._html || this.children.map((child) => child.textContent).join("");
  }

  set textContent(value) {
    this._text = String(value);
    this._html = "";
    this.children = [];
  }

  get textContent() {
    return this._text + this.children.map((child) => child.textContent).join("");
  }
}

class FakeText extends FakeElement {
  constructor(value) {
    super("#text");
    this._text = value;
  }
}

function installDom() {
  const ids = [
    "asset-meta",
    "catalog",
    "catalog-error",
    "clock",
    "empty",
    "event-slug",
    "full-depth",
    "health-pill",
    "inspection",
    "market-count",
    "metrics",
    "mirror-book",
    "mirror-stamp",
    "question",
    "raw",
    "reason-row",
    "refresh",
    "rest-book",
    "rest-stamp",
    "search",
    "source",
    "verdict",
  ];
  const elements = new Map(ids.map((id) => [id, new FakeElement("div", id)]));
  const verdict = elements.get("verdict");
  verdict.append(new FakeElement("small"), new FakeElement("strong"));
  elements.get("inspection").className = "hidden";
  elements.get("catalog-error").className = "hidden";

  global.document = {
    hidden: false,
    getElementById: (id) => elements.get(id),
    createElement: (tag) => new FakeElement(tag),
    createTextNode: (value) => new FakeText(String(value)),
    addEventListener() {},
  };
  return elements;
}

function resetState() {
  Object.assign(dashboard.state, {
    catalog: null,
    health: null,
    selected: null,
    inspection: null,
    full: false,
    failures: 0,
    catalogRequest: 0,
    selectionGeneration: 0,
    comparisonInFlight: null,
  });
}

function response(body, ok = true, status = ok ? 200 : 503) {
  return { ok, status, json: async () => body };
}

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

function market(slug, outcomes, eventSlug = "shared-event") {
  return {
    event_slug: eventSlug,
    slug,
    question: `Question for ${slug}`,
    outcomes,
  };
}

function outcome(label, assetId) {
  return { label, asset_id: assetId };
}

function inspection(assetId, marker = assetId) {
  const asks = [{ price: "0.51", size: "10" }];
  const bids = [{ price: "0.5", size: "15" }];
  return {
    outcome: {
      asset_id: assetId,
      checked_at_ms: Date.now(),
      content_comparison: "EXACT",
      elapsed_ms: 4,
      hashes: { all_three_match: true },
      reason_codes: [],
      rest_timestamp: marker,
      timestamp_delta_ms: 0,
      verdict: "EXACT",
      view_published_at_ms: Date.now(),
      view_sync_state: "Synced",
      view_timestamp: marker,
      view_version: 1,
    },
    view_snapshot_trusted: true,
    rest_book_trusted: true,
    view_snapshot: { asks, bids },
    rest_book: { asks: [...asks].reverse(), bids: [...bids].reverse() },
  };
}

function descendantsWithClass(root, className) {
  const matches = [];
  for (const child of root.children) {
    if (child.classList.contains(className)) matches.push(child);
    matches.push(...descendantsWithClass(child, className));
  }
  return matches;
}

beforeEach(() => {
  resetState();
  installDom();
  delete global.fetch;
});

test("canonicalizes the real opposite-order REST book without Number coercion or mutation", () => {
  const originalAsks = structuredClone(liveFixture.rest.asks);
  const originalBids = structuredClone(liveFixture.rest.bids);
  const rest = dashboard.bookModel(liveFixture.rest.asks, liveFixture.rest.bids, 20);

  assert.deepEqual(liveFixture.rest.asks, originalAsks);
  assert.deepEqual(liveFixture.rest.bids, originalBids);
  assert.deepEqual(rest.bestAsk, { price: "0.51", size: "10" });
  assert.deepEqual(rest.bestBid, { price: "0.5", size: "15" });
  assert.equal(rest.canonicalAsks.at(-1).price, "0.99");
  assert.equal(rest.canonicalBids.at(-1).price, "0.01");
  assert.equal(rest.shownAsks.length, 20);
  assert.equal(rest.shownBids.length, 20);
  assert.equal(rest.shownAsks.at(-1).price, "0.51");
  assert.equal(rest.shownBids[0].price, "0.5");

  const mirrorAsks = rest.canonicalAsks.map((level) =>
    level.price === "0.99"
      ? { ...level, size: liveFixture.mirror_ask_0_99_size }
      : level,
  );
  const mirror = dashboard.bookModel(mirrorAsks, rest.canonicalBids, 20);
  assert.deepEqual(mirror.bestAsk, rest.bestAsk);
  assert.deepEqual(mirror.bestBid, rest.bestBid);
  assert.equal(
    dashboard.compareDecimal("0.123456789012345678", "0.123456789012345677"),
    1,
  );
});

test("retained depth renders only for a Synced, validator-trusted snapshot", () => {
  const retained = { asks: [{ price: "0.6", size: "8" }], bids: [] };
  const untrustedRest = { asks: [{ price: "0.7", size: "9" }], bids: [] };
  for (const syncState of ["Dirty", "Pending", "Resyncing"]) {
    assert.equal(
      dashboard.mirrorBookOrNull({
        outcome: { view_sync_state: syncState },
        view_snapshot_trusted: false,
        view_snapshot: retained,
      }),
      null,
    );
  }
  assert.equal(
    dashboard.mirrorBookOrNull({
      outcome: { view_sync_state: "Synced" },
      view_snapshot_trusted: false,
      view_snapshot: retained,
    }),
    null,
  );
  assert.equal(
    dashboard.mirrorBookOrNull({
      outcome: { view_sync_state: "Synced" },
      view_snapshot_trusted: true,
      view_snapshot: retained,
    }),
    retained,
  );
  assert.equal(
    dashboard.restBookOrNull({ rest_book_trusted: false, rest_book: untrustedRest }),
    null,
  );
  assert.equal(
    dashboard.restBookOrNull({ rest_book_trusted: true, rest_book: untrustedRest }),
    untrustedRest,
  );

  dashboard.state.inspection = {
    outcome: {
      checked_at_ms: Date.now(),
      content_comparison: "NOT_COMPARABLE",
      elapsed_ms: 2,
      hashes: {},
      reason_codes: ["view_reported_dirty"],
      verdict: "VIEW_DIRTY",
      view_published_at_ms: Date.now(),
      view_sync_state: "Dirty",
    },
    view_snapshot_trusted: false,
    rest_book_trusted: false,
    view_snapshot: retained,
    rest_book: untrustedRest,
  };
  dashboard.renderInspection();

  assert.match(document.getElementById("mirror-book").textContent, /Mirror unavailable/);
  assert.doesNotMatch(document.getElementById("mirror-book").textContent, /0\.6/);
  assert.match(document.getElementById("rest-book").textContent, /not validator-trusted/);
  assert.doesNotMatch(document.getElementById("rest-book").textContent, /0\.7/);
  assert.match(document.getElementById("raw").textContent, /"price": "0\.6"/);
  assert.match(document.getElementById("raw").textContent, /"price": "0\.7"/);
});

test("slow comparison polling stays single-flight and eventually renders", async () => {
  const selected = outcome("Yes", "slow-asset");
  const selectedMarket = market("slow-market", [selected]);
  dashboard.state.catalog = { source: "test", markets: [selectedMarket] };
  const slow = deferred();
  let requestCount = 0;
  global.fetch = () => {
    requestCount += 1;
    return slow.promise;
  };

  const initial = dashboard.selectAsset(selectedMarket, selected);
  const polls = [
    dashboard.refreshComparison(),
    dashboard.refreshComparison(),
    dashboard.refreshComparison(),
  ];
  assert.equal(requestCount, 1);

  slow.resolve(response(inspection("slow-asset", "SLOW-MARKER")));
  await Promise.all([initial, ...polls]);
  assert.equal(dashboard.state.inspection.outcome.asset_id, "slow-asset");
  assert.match(document.getElementById("raw").textContent, /SLOW-MARKER/);
  assert.equal(dashboard.state.comparisonInFlight, null);
});

test("A success to B error clears synchronously and ignores a late A success", async () => {
  const first = outcome("Yes", "asset-a");
  const second = outcome("No", "asset-b");
  const firstMarket = market("market-a", [first]);
  const secondMarket = market("market-b", [second]);
  dashboard.state.catalog = { source: "test", markets: [firstMarket, secondMarket] };

  const initialA = deferred();
  const staleA = deferred();
  const currentB = deferred();
  const requests = [initialA, staleA, currentB];
  global.fetch = () => requests.shift().promise;

  const initialPromise = dashboard.selectAsset(firstMarket, first);
  initialA.resolve(response(inspection("asset-a", "A-MARKER")));
  await initialPromise;
  assert.match(document.getElementById("raw").textContent, /A-MARKER/);

  const stalePromise = dashboard.refreshComparison();
  const currentPromise = dashboard.selectAsset(secondMarket, second);
  assert.equal(dashboard.state.selected.outcome.asset_id, "asset-b");
  assert.equal(dashboard.state.inspection, null);
  assert.equal(document.getElementById("verdict").querySelector("strong").textContent, "LOADING");
  for (const id of ["metrics", "mirror-book", "rest-book", "reason-row", "raw"]) {
    assert.doesNotMatch(document.getElementById(id).textContent, /A-MARKER|asset-a/);
  }
  assert.equal(document.getElementById("mirror-stamp").textContent, "—");
  assert.equal(document.getElementById("rest-stamp").textContent, "—");

  staleA.resolve(response(inspection("asset-a", "STALE-A")));
  await stalePromise;
  assert.equal(dashboard.state.inspection, null);
  assert.doesNotMatch(document.getElementById("raw").textContent, /STALE-A/);

  currentB.resolve(response({ error: "B comparison failed" }, false));
  await currentPromise;
  assert.equal(dashboard.state.inspection, null);
  assert.equal(document.getElementById("verdict").querySelector("strong").textContent, "UNAVAILABLE");
  assert.match(document.getElementById("reason-row").textContent, /B comparison failed/);
  assert.doesNotMatch(document.getElementById("raw").textContent, /asset-a|A-MARKER/);
});

test("a late A error cannot overwrite the current B inspection", async () => {
  const first = outcome("Yes", "asset-a");
  const second = outcome("No", "asset-b");
  const firstMarket = market("market-a", [first]);
  const secondMarket = market("market-b", [second]);
  dashboard.state.catalog = { source: "test", markets: [firstMarket, secondMarket] };

  global.fetch = async () => response(inspection("asset-a", "A-MARKER"));
  await dashboard.selectAsset(firstMarket, first);

  const staleA = deferred();
  const currentB = deferred();
  const requests = [staleA, currentB];
  global.fetch = () => requests.shift().promise;
  const stalePromise = dashboard.refreshComparison();
  const currentPromise = dashboard.selectAsset(secondMarket, second);

  staleA.resolve(response({ error: "late A failure" }, false));
  await stalePromise;
  assert.equal(document.getElementById("verdict").querySelector("strong").textContent, "LOADING");
  assert.doesNotMatch(document.getElementById("reason-row").textContent, /late A failure/);

  currentB.resolve(response(inspection("asset-b", "B-MARKER")));
  await currentPromise;
  assert.equal(dashboard.state.inspection.outcome.asset_id, "asset-b");
  assert.match(document.getElementById("raw").textContent, /B-MARKER/);
  assert.doesNotMatch(document.getElementById("raw").textContent, /A-MARKER/);
});

test("catalog rollover reselects a live asset and renders event, market, and outcome topology", async () => {
  const alpha = market("market-alpha", [outcome("Yes", "a1"), outcome("No", "a2")]);
  const beta = market("market-beta", [
    outcome("Up", "b1"),
    outcome("Flat", "b2"),
    outcome("Down", "b3"),
  ]);
  const catalog = { source: "crypto-hourly", markets: [alpha, beta] };
  dashboard.state.selected = {
    market: market("retired-market", [outcome("Old", "retired")]),
    outcome: outcome("Old", "retired"),
  };

  const requested = [];
  global.fetch = async (url) => {
    requested.push(url);
    if (url === "/api/v1/catalog") return response(catalog);
    return response(inspection("a1"));
  };
  await dashboard.refreshCatalog();
  await new Promise((resolve) => setImmediate(resolve));

  const root = document.getElementById("catalog");
  assert.equal(dashboard.catalogAssetCount(catalog), 5);
  assert.equal(dashboard.state.selected.outcome.asset_id, "a1");
  assert.equal(document.getElementById("market-count").textContent, "2 markets · 5 assets");
  assert.equal(descendantsWithClass(root, "event-group").length, 1);
  assert.deepEqual(
    descendantsWithClass(root, "market-slug").map((node) => node.textContent),
    ["market-alpha", "market-beta"],
  );
  assert.equal(descendantsWithClass(root, "outcome-button").length, 5);
  assert(requested.some((url) => url.includes("/assets/a1/comparison")));
  assert(!requested.some((url) => url.includes("retired")));
});
