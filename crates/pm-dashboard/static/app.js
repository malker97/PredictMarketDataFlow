"use strict";

const state = {
  catalog: null,
  health: null,
  selected: null,
  inspection: null,
  full: false,
  failures: 0,
  catalogRequest: 0,
  selectionGeneration: 0,
  comparisonInFlight: null,
  comparisonTimer: null,
};

const COMPARISON_REFRESH_MS = 2_000;
const NEAR_EXPIRY_REFRESH_MS = 10;
const NEAR_EXPIRY_WINDOW_MS = 2 * 60 * 60 * 1_000;

const $ = (id) => document.getElementById(id);
const el = (tag, cls, value) => {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  if (value !== undefined) node.textContent = value;
  return node;
};

const short = (value) => (value ? `${value.slice(0, 8)}…${value.slice(-6)}` : "—");

function age(value) {
  if (!value) return "—";
  const difference = Date.now() - Number(value);
  if (difference < 0) return "future";
  if (difference < 1_000) return `${difference} ms`;
  if (difference < 60_000) return `${Math.floor(difference / 1_000)} s`;
  return `${Math.floor(difference / 60_000)} min`;
}

async function api(path) {
  const signal = AbortSignal.timeout(20_000);
  const response = await fetch(path, { cache: "no-store", signal });
  const body = await response.json().catch(() => {
    if (signal.aborted) throw signal.reason;
    return { error: `HTTP ${response.status}` };
  });
  if (!response.ok) throw new Error(body.error || `HTTP ${response.status}`);
  return body;
}

function decimalUnits(value) {
  const match = /^\+?(\d+)(?:\.(\d+))?$/.exec(String(value));
  if (!match || (match[2] || "").length > 18) {
    throw new TypeError(`invalid fixed-point decimal: ${value}`);
  }
  const fraction = (match[2] || "").padEnd(18, "0");
  return BigInt(`${match[1]}${fraction}`);
}

function compareDecimal(left, right) {
  const leftUnits = decimalUnits(left);
  const rightUnits = decimalUnits(right);
  if (leftUnits < rightUnits) return -1;
  if (leftUnits > rightUnits) return 1;
  return 0;
}

function bookModel(asks = [], bids = [], limit = 20) {
  const canonicalAsks = [...asks].sort((left, right) =>
    compareDecimal(left.price, right.price),
  );
  const canonicalBids = [...bids].sort((left, right) =>
    compareDecimal(right.price, left.price),
  );
  return {
    bestAsk: canonicalAsks[0] || null,
    bestBid: canonicalBids[0] || null,
    canonicalAsks,
    canonicalBids,
    shownAsks: canonicalAsks.slice(0, limit).reverse(),
    shownBids: canonicalBids.slice(0, limit),
  };
}

function catalogAssetCount(catalog) {
  return (catalog?.markets || []).reduce(
    (total, market) => total + (market.outcomes || []).length,
    0,
  );
}

function marketEndTimeMs(market) {
  if (typeof market?.end_time !== "string" || !market.end_time.trim()) return null;
  const value = Date.parse(market.end_time);
  return Number.isFinite(value) ? value : null;
}

function compareText(left, right) {
  const leftText = String(left || "");
  const rightText = String(right || "");
  if (leftText < rightText) return -1;
  if (leftText > rightText) return 1;
  return 0;
}

function compareMarketsByEndTime(left, right) {
  const leftEnd = marketEndTimeMs(left);
  const rightEnd = marketEndTimeMs(right);
  if (leftEnd === null && rightEnd !== null) return 1;
  if (leftEnd !== null && rightEnd === null) return -1;
  if (leftEnd !== null && rightEnd !== null && leftEnd !== rightEnd) {
    return leftEnd - rightEnd;
  }
  return (
    compareText(left?.event_slug, right?.event_slug) ||
    compareText(left?.slug, right?.slug) ||
    compareText(left?.condition_id, right?.condition_id)
  );
}

function sortedCatalogMarkets(catalog) {
  return [...(catalog?.markets || [])].sort(compareMarketsByEndTime);
}

function comparisonRefreshDelay(market, nowMs = Date.now()) {
  const endTimeMs = marketEndTimeMs(market);
  if (endTimeMs !== null) {
    const remainingMs = endTimeMs - nowMs;
    if (remainingMs > 0 && remainingMs <= NEAR_EXPIRY_WINDOW_MS) {
      return NEAR_EXPIRY_REFRESH_MS;
    }
  }
  return COMPARISON_REFRESH_MS;
}

function reconcileSelection(catalog, selectedAssetId) {
  let first = null;
  for (const market of sortedCatalogMarkets(catalog)) {
    for (const outcome of market.outcomes || []) {
      const candidate = { market, outcome };
      if (!first) first = candidate;
      if (outcome.asset_id === selectedAssetId) return candidate;
    }
  }
  return first;
}

function mirrorBookOrNull(inspection) {
  if (
    inspection?.outcome?.view_sync_state !== "Synced" ||
    inspection?.view_snapshot_trusted !== true
  ) {
    return null;
  }
  return inspection.view_snapshot || null;
}

function restBookOrNull(inspection) {
  return inspection?.rest_book_trusted === true ? inspection.rest_book || null : null;
}

function isCurrentComparison(assetId, selectionGeneration) {
  return (
    state.selected?.outcome.asset_id === assetId &&
    state.selectionGeneration === selectionGeneration
  );
}

async function refreshCatalog({ refreshComparisonOnSelection = true } = {}) {
  const requestId = ++state.catalogRequest;
  try {
    const catalog = await api("/api/v1/catalog");
    if (requestId !== state.catalogRequest) return;

    const previousAssetId = state.selected?.outcome.asset_id || null;
    state.catalog = catalog;
    state.failures = 0;
    $("catalog-error").classList.add("hidden");

    const next = reconcileSelection(catalog, previousAssetId);
    if (!next) {
      state.selected = null;
      renderCatalog();
      showNoSelection();
      return;
    }
    if (next.outcome.asset_id !== previousAssetId) {
      selectAsset(next.market, next.outcome, {
        refreshComparison: refreshComparisonOnSelection,
      });
      return;
    }

    state.selected = next;
    renderCatalog();
    renderSelectionHeader();
  } catch (error) {
    if (requestId !== state.catalogRequest) return;
    state.failures += 1;
    $("catalog-error").textContent = error.message;
    $("catalog-error").classList.remove("hidden");
    setHealth(false, error.message);
  }
}

async function refreshHealth() {
  try {
    state.health = await api("/api/v1/health");
    const values = Object.values(state.health.components || {});
    const good =
      values.length === 3 &&
      values.every((value) => ["healthy", "connected"].includes((value.state || "").toLowerCase()));
    setHealth(good, good ? "healthy" : "degraded");
    $("source").textContent = state.health.source;
    renderMetrics();
  } catch (error) {
    setHealth(false, error.message);
  }
}

function setHealth(good, label) {
  const pill = $("health-pill");
  pill.className = `pill ${good ? "good" : "bad"}`;
  pill.innerHTML = "";
  pill.append(el("i"));
  pill.append(document.createTextNode(label));
}

function renderCatalog() {
  const root = $("catalog");
  root.innerHTML = "";
  const catalog = state.catalog;
  if (!catalog) return;

  const query = $("search").value.trim().toLowerCase();
  const groups = new Map();
  for (const market of sortedCatalogMarkets(catalog)) {
    const haystack = [
      market.event_slug,
      market.slug,
      market.question,
      ...(market.outcomes || []).flatMap((outcome) => [outcome.label, outcome.asset_id]),
    ]
      .join(" ")
      .toLowerCase();
    if (query && !haystack.includes(query)) continue;
    if (!groups.has(market.event_slug)) groups.set(market.event_slug, []);
    groups.get(market.event_slug).push(market);
  }

  for (const [eventSlug, markets] of groups) {
    const group = el("section", "event-group");
    group.append(el("div", "event-label", eventSlug));
    for (const market of markets) {
      const marketNode = el("div", "market-entry");
      marketNode.append(el("div", "market-slug", market.slug));
      marketNode.append(el("div", "market-label", market.question || market.slug));
      for (const outcome of market.outcomes || []) {
        const active = state.selected?.outcome.asset_id === outcome.asset_id;
        const button = el("button", `outcome-button${active ? " active" : ""}`);
        button.type = "button";
        button.append(el("span", "outcome-tag", String(outcome.label).toUpperCase()));
        button.append(el("span", "", short(outcome.asset_id)));
        button.append(el("em", "", "›"));
        button.onclick = () => selectAsset(market, outcome);
        marketNode.append(button);
      }
      group.append(marketNode);
    }
    root.append(group);
  }

  $("market-count").textContent = `${catalog.markets.length} markets · ${catalogAssetCount(catalog)} assets`;
  $("source").textContent = catalog.source;
}

function renderSelectionHeader() {
  if (!state.selected) return;
  const { market, outcome } = state.selected;
  $("event-slug").textContent = market.event_slug;
  $("question").textContent = market.question || market.slug;
  $("asset-meta").textContent = `${market.slug} · ${outcome.label} · ${outcome.asset_id}`;
}

function showNoSelection() {
  cancelComparisonTimer();
  state.selectionGeneration += 1;
  state.comparisonInFlight = null;
  clearInspectionView();
  $("inspection").classList.add("hidden");
  $("empty").classList.remove("hidden");
}

function selectAsset(market, outcome, { refreshComparison: shouldRefresh = true } = {}) {
  cancelComparisonTimer();
  state.selectionGeneration += 1;
  state.comparisonInFlight = null;
  state.selected = { market, outcome };
  renderCatalog();
  $("empty").classList.add("hidden");
  $("inspection").classList.remove("hidden");
  renderSelectionHeader();
  setLoading();
  return shouldRefresh ? refreshComparison() : Promise.resolve();
}

function clearInspectionView() {
  state.inspection = null;
  $("reason-row").innerHTML = "";
  $("metrics").innerHTML = "";
  $("mirror-book").innerHTML = "";
  $("rest-book").innerHTML = "";
  $("mirror-stamp").textContent = "—";
  $("rest-stamp").textContent = "—";
  $("raw").textContent = "";
}

function setLoading() {
  clearInspectionView();
  $("inspection").classList.add("loading");
  const verdict = $("verdict");
  verdict.className = "verdict neutral";
  verdict.querySelector("strong").textContent = "LOADING";
}

function cancelComparisonTimer() {
  if (!state.comparisonTimer) return;
  clearTimeout(state.comparisonTimer.handle);
  state.comparisonTimer = null;
}

function scheduleNextComparison(assetId, selectionGeneration) {
  cancelComparisonTimer();
  if (document.hidden || !isCurrentComparison(assetId, selectionGeneration)) return;

  const delay = comparisonRefreshDelay(state.selected.market);
  const token = {};
  const handle = setTimeout(() => {
    if (state.comparisonTimer?.token !== token) return;
    state.comparisonTimer = null;
    if (document.hidden || !isCurrentComparison(assetId, selectionGeneration)) return;
    void refreshComparison();
  }, delay);
  state.comparisonTimer = { assetId, selectionGeneration, token, handle, delay };
}

function refreshComparison() {
  cancelComparisonTimer();
  if (!state.selected || document.hidden) return Promise.resolve();
  const assetId = state.selected.outcome.asset_id;
  const selectionGeneration = state.selectionGeneration;
  const current = state.comparisonInFlight;
  if (
    current?.assetId === assetId &&
    current.selectionGeneration === selectionGeneration
  ) {
    return current.promise;
  }

  const token = {};
  const promise = (async () => {
    try {
      const result = await api(`/api/v1/assets/${assetId}/comparison`);
      if (!isCurrentComparison(assetId, selectionGeneration)) return;
      state.inspection = result;
      state.failures = 0;
      renderInspection();
    } catch (error) {
      if (!isCurrentComparison(assetId, selectionGeneration)) return;
      state.failures += 1;
      renderInspectionError(error.message);
    } finally {
      if (state.comparisonInFlight?.token === token) {
        state.comparisonInFlight = null;
        scheduleNextComparison(assetId, selectionGeneration);
      }
    }
  })();
  state.comparisonInFlight = { assetId, selectionGeneration, token, promise };
  return promise;
}

async function refreshVisibleDashboard() {
  cancelComparisonTimer();
  const health = refreshHealth();
  await refreshCatalog({ refreshComparisonOnSelection: false });
  if (!document.hidden && state.selected) await refreshComparison();
  await health;
}

function handleVisibilityChange() {
  if (document.hidden) {
    cancelComparisonTimer();
    return Promise.resolve();
  }
  return refreshVisibleDashboard();
}

function renderInspection() {
  const inspection = state.inspection;
  if (!inspection) return;
  const outcome = inspection.outcome;
  $("inspection").classList.remove("loading");

  const verdictName = String(outcome.verdict || "UNAVAILABLE");
  const verdict = $("verdict");
  verdict.className = `verdict ${verdictName.toLowerCase()}`;
  verdict.querySelector("strong").textContent = verdictName;

  const reasonRow = $("reason-row");
  reasonRow.innerHTML = "";
  const reasons = outcome.reason_codes?.length
    ? outcome.reason_codes
    : ["no differences detected"];
  for (const reason of reasons) reasonRow.append(el("span", "reason", reason));

  renderMetrics();

  const mirrorBook = mirrorBookOrNull(inspection);
  if (mirrorBook) {
    $("mirror-stamp").textContent = `published ${age(outcome.view_published_at_ms)} ago`;
    renderBookSafely($("mirror-book"), mirrorBook.asks, mirrorBook.bids);
  } else {
    const syncState = outcome.view_sync_state || "unavailable";
    $("mirror-stamp").textContent = `fail-closed · ${syncState}`;
    renderBookUnavailable(
      $("mirror-book"),
      `Mirror unavailable: ${syncState} snapshot is not validator-trusted`,
    );
  }

  const restBook = restBookOrNull(inspection);
  if (restBook) {
    $("rest-stamp").textContent = `checked ${age(outcome.checked_at_ms)} ago`;
    renderBookSafely($("rest-book"), restBook.asks, restBook.bids);
  } else {
    $("rest-stamp").textContent = "fail-closed";
    renderBookUnavailable(
      $("rest-book"),
      "Polymarket REST book unavailable or not validator-trusted",
    );
  }

  $("raw").textContent = JSON.stringify(inspection, null, 2);
}

function renderInspectionError(message) {
  clearInspectionView();
  $("inspection").classList.remove("loading");
  const verdict = $("verdict");
  verdict.className = "verdict unavailable";
  verdict.querySelector("strong").textContent = "UNAVAILABLE";
  $("reason-row").append(el("span", "reason", message));
  renderBookUnavailable($("mirror-book"), message);
  renderBookUnavailable($("rest-book"), message);
}

function renderMetrics() {
  const root = $("metrics");
  root.innerHTML = "";
  const outcome = state.inspection?.outcome;
  const metrics = [
    ["Mirror exchange ts", outcome?.view_timestamp || "—"],
    ["REST exchange ts", outcome?.rest_timestamp || "—"],
    [
      "Timestamp delta",
      outcome?.timestamp_delta_ms === null || outcome?.timestamp_delta_ms === undefined
        ? "—"
        : `${outcome.timestamp_delta_ms} ms`,
    ],
    ["Validation latency", outcome ? `${outcome.elapsed_ms} ms` : "—"],
    ["View version", outcome?.view_version ?? "—"],
    ["View state", outcome?.view_sync_state || "—"],
    ["Content comparison", outcome?.content_comparison || "—"],
    [
      "Hash agreement",
      outcome?.hashes?.all_three_match === true
        ? "3 / 3 match"
        : outcome?.hashes?.all_three_match === false
          ? "mismatch"
          : "—",
    ],
    ["Publication age", outcome ? age(outcome.view_published_at_ms) : "—"],
  ];
  for (const [label, value] of metrics) {
    const card = el("div", "metric");
    card.append(el("small", "", label));
    card.append(el("strong", "", String(value)));
    root.append(card);
  }
}

function renderBookSafely(root, asks, bids) {
  try {
    renderBook(root, asks || [], bids || []);
  } catch (error) {
    renderBookUnavailable(root, `Invalid orderbook: ${error.message}`);
  }
}

function renderBookUnavailable(root, message) {
  root.innerHTML = "";
  root.append(el("div", "book-unavailable", message));
}

function renderBook(root, asks, bids) {
  root.innerHTML = "";
  if (!asks.length && !bids.length) {
    root.append(el("div", "book-empty", "No usable book returned"));
    return;
  }

  const model = bookModel(asks, bids, state.full ? Infinity : 20);
  const sizes = [...model.shownAsks, ...model.shownBids].map((level) =>
    decimalUnits(level.size),
  );
  const maxSize = sizes.reduce((left, right) => (left > right ? left : right), 1n);

  root.append(bookHead());
  for (const level of model.shownAsks) root.append(levelRow(level, "ask", maxSize));

  const mid = el("div", "mid");
  mid.append(el("span", "", `bid ${model.bestBid?.price || "—"}`));
  mid.append(el("span", "", `ask ${model.bestAsk?.price || "—"}`));
  root.append(mid);

  for (const level of model.shownBids) root.append(levelRow(level, "bid", maxSize));
}

function bookHead() {
  const node = el("div", "book-head");
  node.append(el("span", "", "PRICE"));
  node.append(el("span", "", "SIZE"));
  return node;
}

function levelRow(level, side, maxSize) {
  const node = el("div", `level ${side}`);
  const percent = (decimalUnits(level.size) * 100n) / maxSize;
  node.style.setProperty("--depth", `${percent < 2n ? 2n : percent}%`);
  node.append(el("span", "", String(level.price)));
  node.append(el("span", "", String(level.size)));
  return node;
}

function init() {
  $("search").addEventListener("input", renderCatalog);
  $("refresh").onclick = refreshVisibleDashboard;
  $("full-depth").onchange = (event) => {
    state.full = event.target.checked;
    if (state.inspection) renderInspection();
  };
  document.addEventListener("visibilitychange", handleVisibilityChange);
  setInterval(
    () => ($("clock").textContent = new Date().toLocaleTimeString([], { hour12: false })),
    1_000,
  );
  setInterval(() => {
    if (!document.hidden) refreshCatalog();
  }, 30_000);
  setInterval(() => {
    if (!document.hidden) refreshHealth();
  }, 30_000);
  refreshCatalog();
  refreshHealth();
}

if (typeof module !== "undefined" && module.exports) {
  module.exports = {
    state,
    bookModel,
    cancelComparisonTimer,
    catalogAssetCount,
    clearInspectionView,
    compareDecimal,
    compareMarketsByEndTime,
    comparisonRefreshDelay,
    handleVisibilityChange,
    isCurrentComparison,
    mirrorBookOrNull,
    reconcileSelection,
    restBookOrNull,
    refreshCatalog,
    refreshComparison,
    renderCatalog,
    renderInspection,
    renderInspectionError,
    selectAsset,
    setLoading,
    sortedCatalogMarkets,
  };
}

if (typeof window !== "undefined" && typeof document !== "undefined") init();
