(() => {
  "use strict";

  const AUTO_REFRESH_SECS = 15;

  const EXCHANGE_META = {
    binance: { name: "Binance", cls: "ex-binance" },
    bitget: { name: "Bitget", cls: "ex-bitget" },
    bybit: { name: "Bybit", cls: "ex-bybit" },
    gate: { name: "Gate", cls: "ex-gate" },
    kucoin: { name: "KuCoin", cls: "ex-kucoin" },
    okx: { name: "OKX", cls: "ex-okx" },
  };

  const POOL_META = {
    cross_margin: { zh: "全仓杠杆", color: "#f3ba2f" },
    vip_fixed: { zh: "VIP 固息借贷", color: "#fde047" },
    spot_margin_flex: { zh: "现货杠杆活期", color: "#fb923c" },
    spot_margin_fixed: { zh: "现货杠杆定期", color: "#fb7185" },
    crypto_loan_flex: { zh: "质押借币活期", color: "#c084fc" },
    crypto_loan_fixed: { zh: "质押借币定期", color: "#e879f9" },
    margin: { zh: "杠杆借贷池", color: "#2dd4bf" },
    market_loan: { zh: "市场借币", color: "#38bdf8" },
    vip_loan: { zh: "VIP 借币", color: "#818cf8" },
  };

  const SERIES_COLOR_BY_KEY = {
    "binance:cross_margin": "#f3ba2f",
    "binance:vip_fixed": "#fde047",
    "bitget:margin": "#00e5ff",
    "bitget:crypto_loan_flex": "#4ade80",
    "bitget:crypto_loan_fixed": "#a3e635",
    "bybit:spot_margin_flex": "#fb923c",
    "bybit:spot_margin_fixed": "#fb7185",
    "bybit:crypto_loan_flex": "#c084fc",
    "bybit:crypto_loan_fixed": "#e879f9",
    "gate:margin": "#17e6a1",
    "kucoin:margin": "#2dd4bf",
    "okx:market_loan": "#38bdf8",
    "okx:vip_loan": "#818cf8",
  };

  const FALLBACK_SERIES_COLORS = [
    "#38bdf8",
    "#f3ba2f",
    "#2dd4bf",
    "#fb923c",
    "#c084fc",
    "#fb7185",
    "#fde047",
    "#818cf8",
    "#e879f9",
    "#4ade80",
  ];

  const COLLECTOR_STATE_META = {
    healthy: { text: "正常", badgeCls: "badge-healthy", cardCls: "state-healthy" },
    backoff: { text: "限频/重试退避", badgeCls: "badge-backoff", cardCls: "state-backoff" },
    stale: { text: "数据失联陈旧", badgeCls: "badge-stale", cardCls: "state-stale" },
    unconfigured: { text: "待填 Key / 未开通", badgeCls: "badge-unconfigured", cardCls: "state-unconfigured" },
  };

  const ROW_STATUS_META = {
    healthy: { text: "正常", badgeCls: "badge-healthy", rowCls: "" },
    depleted: { text: "池已枯竭", badgeCls: "badge-depleted", rowCls: "row-depleted" },
    stale: { text: "数据失联", badgeCls: "badge-stale", rowCls: "row-stale" },
    unconfigured: { text: "待填 Key", badgeCls: "badge-unconfigured", rowCls: "" },
  };

  const HISTORY_RANGE_MS = {
    "6h": 6 * 3600 * 1000,
    "24h": 24 * 3600 * 1000,
    "7d": 7 * 24 * 3600 * 1000,
    "30d": 30 * 24 * 3600 * 1000,
  };

  const CHART_PAD = { left: 72, right: 20, top: 16, bottom: 26 };

  const state = {
    dashboard: null,
    collectorLabels: new Map(),
    isFetchingDashboard: false,
    autoRefresh: true,
    countdownSecs: AUTO_REFRESH_SECS,

    anomalyWindow: "w15m",

    filters: {
      asset: "",
      exchange: "all",
      pool: "all",
      status: "all",
      deltaWindow: "15m",
    },
    sort: {
      key: "usdt_value",
      dir: "desc",
    },
    pagination: {
      page: 1,
      pageSize: 100,
    },
    filteredRows: [],

    modal: {
      open: false,
      asset: null,
      range: "24h",
      unit: "coin",
      historyData: null,
      hiddenSeries: new Set(),
      hoverTsMs: null,
      hoverCanvasX: null,
      hoverCanvasY: null,
      hoverTarget: null,
      abortCtrl: null,
      domainMinTs: 0,
      domainMaxTs: 0,
    },
  };

  // ======================== DOM References ========================
  const dom = {
    globalHealthDot: document.getElementById("global-health-dot"),
    statTotalPools: document.getElementById("stat-total-pools"),
    statTotalSeries: document.getElementById("stat-total-series"),
    statGeneratedAt: document.getElementById("stat-generated-at"),
    statGeneratedAge: document.getElementById("stat-generated-age"),
    autoRefreshToggle: document.getElementById("auto-refresh-toggle"),
    autoRefreshCountdown: document.getElementById("auto-refresh-countdown"),
    btnRefreshNow: document.getElementById("btn-refresh-now"),
    refreshSpinner: document.getElementById("refresh-spinner"),

    apiErrorBanner: document.getElementById("api-error-banner"),
    apiErrorText: document.getElementById("api-error-text"),
    btnErrorRetry: document.getElementById("btn-error-retry"),
    staleWarningBanner: document.getElementById("stale-warning-banner"),
    staleWarningText: document.getElementById("stale-warning-text"),
    collectorGrid: document.getElementById("collector-grid"),

    anomalyWindowTabs: document.getElementById("anomaly-window-tabs"),
    countDrops: document.getElementById("count-drops"),
    listDrops: document.getElementById("list-drops"),
    countRefills: document.getElementById("count-refills"),
    listRefills: document.getElementById("list-refills"),
    countAprSpikes: document.getElementById("count-apr-spikes"),
    listAprSpikes: document.getElementById("list-apr-spikes"),
    countSignals: document.getElementById("count-signals"),
    listSignals: document.getElementById("list-signals"),

    filterDeltaTabs: document.getElementById("filter-delta-tabs"),
    filterAsset: document.getElementById("filter-asset"),
    btnClearSearch: document.getElementById("btn-clear-search"),
    filterExchangePills: document.getElementById("filter-exchange-pills"),
    filterPool: document.getElementById("filter-pool"),
    filterStatusPills: document.getElementById("filter-status-pills"),
    btnResetFilters: document.getElementById("btn-reset-filters"),
    tableMatchSummary: document.getElementById("table-match-summary"),
    overviewThead: document.getElementById("overview-thead"),
    overviewTbody: document.getElementById("overview-tbody"),

    pageSizeSelect: document.getElementById("page-size-select"),
    paginationInfo: document.getElementById("pagination-info"),
    btnPageFirst: document.getElementById("btn-page-first"),
    btnPagePrev: document.getElementById("btn-page-prev"),
    pageIndicator: document.getElementById("page-indicator"),
    btnPageNext: document.getElementById("btn-page-next"),
    btnPageLast: document.getElementById("btn-page-last"),

    historyModal: document.getElementById("history-modal"),
    modalAssetTitle: document.getElementById("modal-asset-title"),
    modalAssetMeta: document.getElementById("modal-asset-meta"),
    historyRangeTabs: document.getElementById("history-range-tabs"),
    historyUnitTabs: document.getElementById("history-unit-tabs"),
    btnModalRefresh: document.getElementById("btn-modal-refresh"),
    btnModalClose: document.getElementById("btn-modal-close"),
    historyLegend: document.getElementById("history-legend"),
    btnLegendAll: document.getElementById("btn-legend-all"),
    historyStatusMsg: document.getElementById("history-status-msg"),
    chartsStack: document.getElementById("charts-stack"),
    chartInventory: document.getElementById("chart-inventory"),
    chartApr: document.getElementById("chart-apr"),
    chartTooltip: document.getElementById("chart-tooltip"),

    floatingTooltip: document.getElementById("floating-tooltip"),
  };

  // ======================== Pure Formatting Helpers ========================
  function isFiniteNum(v) {
    return typeof v === "number" && Number.isFinite(v);
  }

  function escapeHtml(str) {
    if (str === null || str === undefined) return "";
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function exchangeName(ex) {
    return EXCHANGE_META[ex]?.name || String(ex || "").toUpperCase();
  }

  function exchangeCls(ex) {
    return EXCHANGE_META[ex]?.cls || "ex-okx";
  }

  function poolKey(exchange, pool) {
    return `${exchange}:${pool}`;
  }

  function poolShortZh(exchange, pool) {
    const serverLabel = state.collectorLabels.get(poolKey(exchange, pool));
    if (serverLabel) {
      const exName = exchangeName(exchange);
      if (serverLabel.toLowerCase().startsWith(exName.toLowerCase() + " ")) {
        return serverLabel.slice(exName.length + 1).trim();
      }
      return serverLabel;
    }
    return POOL_META[pool]?.zh || String(pool || "");
  }

  function poolFullZh(exchange, pool, providedLabel) {
    if (providedLabel) return providedLabel;
    const cached = state.collectorLabels.get(poolKey(exchange, pool));
    if (cached) return cached;
    return `${exchangeName(exchange)} ${POOL_META[pool]?.zh || pool}`;
  }

  function seriesColor(exchange, pool, idx) {
    return (
      SERIES_COLOR_BY_KEY[poolKey(exchange, pool)] ||
      POOL_META[pool]?.color ||
      FALLBACK_SERIES_COLORS[idx % FALLBACK_SERIES_COLORS.length]
    );
  }

  function matchesPoolFilter(exchange, pool, filterVal) {
    if (!filterVal || filterVal === "all") return true;
    if (filterVal.includes(":")) return poolKey(exchange, pool) === filterVal;
    return pool === filterVal;
  }

  function isCardActiveFilter(exchange, pool) {
    const cardKey = poolKey(exchange, pool);
    return (
      (state.filters.exchange === "all" || state.filters.exchange === exchange) &&
      (state.filters.pool === cardKey ||
        (state.filters.exchange === exchange && state.filters.pool === pool))
    );
  }

  function formatAmount(val, signed = false) {
    if (!isFiniteNum(val)) return "—";
    const sign = val < 0 ? "-" : signed && val > 0 ? "+" : "";
    const abs = Math.abs(val);
    if (abs === 0) return "0";
    if (abs >= 1e9) {
      return `${sign}${(abs / 1e9).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}B`;
    }
    if (abs >= 1e7) {
      return `${sign}${(abs / 1e6).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}M`;
    }
    if (abs >= 1000) {
      return `${sign}${abs.toLocaleString("en-US", { minimumFractionDigits: 0, maximumFractionDigits: 2 })}`;
    }
    if (abs >= 1) {
      return `${sign}${abs.toLocaleString("en-US", { minimumFractionDigits: 0, maximumFractionDigits: 4 })}`;
    }
    if (abs >= 0.0001) {
      return `${sign}${abs.toLocaleString("en-US", { minimumFractionDigits: 0, maximumFractionDigits: 6 })}`;
    }
    return `${sign}${abs.toPrecision(4)}`;
  }

  function formatUsdt(val, signed = false, lowerBoundPrefix = false) {
    if (!isFiniteNum(val)) return "—";
    const sign = val < 0 ? "-" : signed && val > 0 ? "+" : "";
    const gt = !signed && lowerBoundPrefix && val > 0 ? ">" : "";
    const abs = Math.abs(val);
    if (abs === 0) return `${gt}$0.00`;
    if (abs >= 1e9) return `${gt}${sign}$${(abs / 1e9).toFixed(2)}B`;
    if (abs >= 1e6) return `${gt}${sign}$${(abs / 1e6).toFixed(2)}M`;
    if (abs >= 1e4) return `${gt}${sign}$${(abs / 1e3).toFixed(2)}K`;
    if (abs >= 1) {
      return `${gt}${sign}$${abs.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
    }
    if (abs >= 0.01) {
      return `${gt}${sign}$${abs.toFixed(abs >= 0.1 ? 2 : 4)}`;
    }
    return `${gt}${sign}$${abs.toPrecision(3)}`;
  }

  function formatApr(apr) {
    if (!isFiniteNum(apr)) return "—";
    const pct = apr * 100;
    return `${pct.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}%`;
  }

  function formatAprDiff(aprDiff) {
    if (!isFiniteNum(aprDiff)) return "—";
    const pct = aprDiff * 100;
    const sign = pct > 0 ? "+" : "";
    return `${sign}${pct.toFixed(2)}%`;
  }

  function formatPct(pct) {
    if (!isFiniteNum(pct)) return "—";
    const val = pct * 100;
    const sign = val > 0 ? "+" : "";
    return `${sign}${val.toFixed(2)}%`;
  }

  function formatRawRateTooltip(rawRate, rawRatePeriod) {
    if (!isFiniteNum(rawRate) || !rawRatePeriod) {
      return "原始利率: 暂无";
    }
    if (rawRatePeriod === "hourly") {
      return `原始小时利率: ${(rawRate * 100).toFixed(5)}%/h`;
    }
    if (rawRatePeriod === "daily") {
      return `原始日利率: ${(rawRate * 100).toFixed(4)}%/d`;
    }
    if (rawRatePeriod === "annual") {
      return `原始年化: ${(rawRate * 100).toFixed(2)}%`;
    }
    return `原始利率 (${rawRatePeriod}): ${(rawRate * 100).toFixed(5)}%`;
  }

  function pad2(n) {
    return n < 10 ? `0${n}` : `${n}`;
  }

  function formatClockTime(tsMs) {
    if (!isFiniteNum(tsMs) || tsMs <= 0) return "—";
    const d = new Date(tsMs);
    return `${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
  }

  function formatFullDateTime(tsMs) {
    if (!isFiniteNum(tsMs) || tsMs <= 0) return "—";
    const d = new Date(tsMs);
    return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
  }

  function formatRelativeAge(tsMs, nowMs = Date.now()) {
    if (!isFiniteNum(tsMs) || tsMs <= 0) return "从未刷新";
    const diffSec = Math.max(0, Math.floor((nowMs - tsMs) / 1000));
    if (diffSec <= 1) return "刚刚";
    if (diffSec < 60) return `${diffSec}秒前`;
    const diffMin = Math.floor(diffSec / 60);
    if (diffMin < 60) return `${diffMin}分${diffSec % 60 > 0 ? (diffSec % 60) + "秒" : ""}前`;
    const diffHr = Math.floor(diffMin / 60);
    if (diffHr < 24) return `${diffHr}小时${diffMin % 60}分前`;
    return `${Math.floor(diffHr / 24)}天前`;
  }

  function referenceNowMs() {
    const gen = state.dashboard?.generated_at_ms;
    if (isFiniteNum(gen) && gen > 0) {
      // Support both real wall-clock and deterministic synthetic clocks cleanly
      const wall = Date.now();
      return Math.abs(wall - gen) > 365 * 24 * 3600 * 1000 ? gen : Math.max(wall, gen);
    }
    return Date.now();
  }

  function getRowDelta(row) {
    if (!row) return null;
    if (state.filters.deltaWindow === "1h") return row.delta_1h || null;
    if (state.filters.deltaWindow === "24h") return row.delta_24h || null;
    return row.delta_15m || null;
  }

  // ======================== Data Fetching ========================
  async function fetchDashboard() {
    if (state.isFetchingDashboard) return;
    state.isFetchingDashboard = true;
    dom.refreshSpinner.classList.add("spinning");
    dom.btnRefreshNow.disabled = true;

    try {
      const resp = await fetch("/api/dashboard", {
        headers: { Accept: "application/json" },
        cache: "no-store",
      });
      if (!resp.ok) {
        throw new Error(`HTTP ${resp.status} ${resp.statusText}`);
      }
      const data = await resp.json();
      state.dashboard = data;
      state.countdownSecs = AUTO_REFRESH_SECS;

      // Cache server-provided collector Chinese labels
      if (Array.isArray(data.collectors)) {
        for (const c of data.collectors) {
          if (c && c.exchange && c.pool && c.label) {
            state.collectorLabels.set(poolKey(c.exchange, c.pool), c.label);
          }
        }
      }

      dom.apiErrorBanner.hidden = true;
      renderAll();
    } catch (err) {
      dom.apiErrorBanner.hidden = false;
      dom.apiErrorText.textContent = `拉取 /api/dashboard 失败 (${err?.message || "网络异常"})。当前页面如保留旧数据请勿视作实时有效额度！`;
      dom.globalHealthDot.className = "brand-dot dot-danger";
    } finally {
      state.isFetchingDashboard = false;
      dom.refreshSpinner.classList.remove("spinning");
      dom.btnRefreshNow.disabled = false;
      updateCountdownBadge();
    }
  }

  // ======================== Rendering: Top Bar & Collectors ========================
  function renderAll() {
    if (!state.dashboard) return;
    renderHeaderAndCollectors();
    renderAnomalies();
    applyFiltersAndSort();
    if (state.modal.open && state.modal.asset) {
      renderModalAssetMeta(state.modal.asset);
    }
  }

  function renderHeaderAndCollectors() {
    const d = state.dashboard;
    const now = referenceNowMs();

    dom.statTotalPools.textContent = isFiniteNum(d.total_pools) ? String(d.total_pools) : "—";
    dom.statTotalSeries.textContent = isFiniteNum(d.total_series)
      ? d.total_series.toLocaleString("en-US")
      : "—";
    dom.statGeneratedAt.textContent = formatClockTime(d.generated_at_ms);
    dom.statGeneratedAt.title = formatFullDateTime(d.generated_at_ms);
    dom.statGeneratedAge.textContent = formatRelativeAge(d.generated_at_ms, now);
    dom.statGeneratedAge.dataset.relTs = isFiniteNum(d.generated_at_ms) ? String(d.generated_at_ms) : "";

    const collectors = Array.isArray(d.collectors) ? d.collectors : [];
    const staleCollectors = collectors.filter((c) => c.state === "stale");
    const backoffCollectors = collectors.filter((c) => c.state === "backoff");
    const healthyCollectors = collectors.filter((c) => c.state === "healthy");
    const hasStaleRows = Array.isArray(d.rows) && d.rows.some((r) => r.status === "stale");

    if (staleCollectors.length > 0 || hasStaleRows) {
      dom.globalHealthDot.className = "brand-dot dot-danger";
      dom.staleWarningBanner.hidden = false;
      const names = staleCollectors.map((c) => poolFullZh(c.exchange, c.pool, c.label)).join("、");
      dom.staleWarningText.innerHTML = names
        ? `<strong>${escapeHtml(names)}</strong> 已超时失联（Stale）！失联池当前展示的是断流前历史残留快照，<strong>绝不代表可借库存稳定未变</strong>。`
        : `部分借贷池快照已超时失联（Stale）！残留快照<strong>绝不代表可借库存稳定未变</strong>。`;
    } else if (backoffCollectors.length > 0) {
      dom.globalHealthDot.className = "brand-dot dot-warn";
      dom.staleWarningBanner.hidden = true;
    } else if (healthyCollectors.length > 0) {
      dom.globalHealthDot.className = "brand-dot";
      dom.staleWarningBanner.hidden = true;
    } else {
      dom.globalHealthDot.className = "brand-dot dot-muted";
      dom.staleWarningBanner.hidden = true;
    }

    if (collectors.length === 0) {
      dom.collectorGrid.innerHTML = `<div class="subboard-empty">暂无采集器状态数据</div>`;
      return;
    }

    dom.collectorGrid.innerHTML = collectors
      .map((c) => {
        const meta = COLLECTOR_STATE_META[c.state] || COLLECTOR_STATE_META.unconfigured;
        const label = poolFullZh(c.exchange, c.pool, c.label);
        const isFilteredHere = isCardActiveFilter(c.exchange, c.pool);
        const ageStr =
          c.state === "unconfigured"
            ? "未配置或未开通"
            : isFiniteNum(c.last_ok_ts_ms) && c.last_ok_ts_ms > 0
              ? formatRelativeAge(c.last_ok_ts_ms, now)
              : "尚无成功帧";

        let noteHtml = "";
        let tooltipLines = [
          `${label}`,
          `状态: ${meta.text}`,
          `活跃币种: ${isFiniteNum(c.asset_count) ? c.asset_count : 0}`,
          `最近成功: ${c.last_ok_ts_ms ? formatFullDateTime(c.last_ok_ts_ms) : "无"}`,
        ];

        if (c.state === "stale") {
          const errPart = c.last_error ? ` · ${c.last_error}` : "";
          noteHtml = `<div class="collector-note note-stale">⚠ 数据失联陈旧（非额度未变）${escapeHtml(errPart)}</div>`;
          tooltipLines.push("警告: 数据陈旧失联，绝非额度稳定未变！");
          if (c.last_error) tooltipLines.push(`最近错误: ${c.last_error}`);
        } else if (c.state === "backoff") {
          const errMsg = c.last_error || "触发限频/网络异常，正在指数退避重试";
          noteHtml = `<div class="collector-note note-backoff">退避原因: ${escapeHtml(errMsg)}</div>`;
          tooltipLines.push(`退避错误: ${errMsg}`);
        } else if (c.state === "unconfigured") {
          noteHtml = `<div class="collector-note note-muted">需配置 API Key 或开通对应借贷权限</div>`;
        } else {
          noteHtml = `<div class="collector-note note-muted">点击按此借贷池筛选列表</div>`;
        }

        const tooltipText = escapeHtml(tooltipLines.join("\n"));

        return `
          <div class="collector-card ${meta.cardCls} ${isFilteredHere ? "active-filter" : ""}"
               data-exchange="${escapeHtml(c.exchange)}"
               data-pool="${escapeHtml(c.pool)}"
               data-tip="${tooltipText}"
               title="${tooltipText}">
            <div class="collector-top">
              <span class="collector-label">${escapeHtml(label)}</span>
              <span class="badge ${meta.badgeCls}">${meta.text}</span>
            </div>
            <div class="collector-meta">
              <span class="tabular">${isFiniteNum(c.asset_count) ? c.asset_count : 0} 币种</span>
              <span class="tabular" data-rel-ts="${isFiniteNum(c.last_ok_ts_ms) && c.state !== "unconfigured" ? c.last_ok_ts_ms : ""}">${escapeHtml(ageStr)}</span>
            </div>
            ${noteHtml}
          </div>
        `;
      })
      .join("");
  }

  // ======================== Rendering: Anomaly Leaderboard ========================
  function renderAnomalies() {
    const anomaliesRoot = state.dashboard?.anomalies || {};
    const winData = anomaliesRoot[state.anomalyWindow] || {};

    const drops = Array.isArray(winData.drops) ? winData.drops : [];
    const refills = Array.isArray(winData.refills) ? winData.refills : [];
    const aprSpikes = Array.isArray(winData.apr_spikes) ? winData.apr_spikes : [];
    const signals = Array.isArray(winData.signals) ? winData.signals : [];

    dom.countDrops.textContent = String(drops.length);
    dom.countRefills.textContent = String(refills.length);
    dom.countAprSpikes.textContent = String(aprSpikes.length);
    dom.countSignals.textContent = String(signals.length);

    dom.listDrops.innerHTML =
      drops.length === 0
        ? `<div class="subboard-empty">当前窗口暂无库存跌幅异动</div>`
        : drops.map((item) => renderAnomalyCard(item, "drop")).join("");

    dom.listRefills.innerHTML =
      refills.length === 0
        ? `<div class="subboard-empty">当前窗口暂无库存释放异动</div>`
        : refills.map((item) => renderAnomalyCard(item, "refill")).join("");

    dom.listAprSpikes.innerHTML =
      aprSpikes.length === 0
        ? `<div class="subboard-empty">当前窗口暂无利率跳升异动</div>`
        : aprSpikes.map((item) => renderAnomalyCard(item, "apr")).join("");

    dom.listSignals.innerHTML =
      signals.length === 0
        ? `<div class="subboard-empty">当前窗口暂无池枯竭或跌穿 &gt;X 信号</div>`
        : signals.map((item) => renderAnomalyCard(item, "signal")).join("");
  }

  function renderAnomalyCard(entry, boardType) {
    const isLower = entry.quota_bound === "lower_bound";
    const availText = `${isLower ? ">" : ""}${formatAmount(entry.available)}`;
    const usdtText = isFiniteNum(entry.usdt_value)
      ? formatUsdt(entry.usdt_value, false, isLower)
      : "无报价";
    const poolText = poolShortZh(entry.exchange, entry.pool);

    let extraBadge = "";
    if (entry.signal_kind === "okx_broke_bound") {
      extraBadge = `<span class="badge badge-broke">跌穿 &gt;X 阈值</span>`;
    } else if (entry.signal_kind === "depleted" || entry.status === "depleted") {
      extraBadge = `<span class="badge badge-depleted">池已枯竭</span>`;
    } else if (isLower) {
      extraBadge = `<span class="badge badge-okx-bound">OKX下界</span>`;
    }

    let primaryHtml = "";
    let secondaryHtml = "";

    if (boardType === "drop") {
      const pctStr = isFiniteNum(entry.pct) ? formatPct(entry.pct) : formatAmount(entry.abs_amount, true);
      const subParts = [];
      if (isFiniteNum(entry.abs_usdt)) subParts.push(formatUsdt(entry.abs_usdt, true));
      if (isFiniteNum(entry.pct) && isFiniteNum(entry.abs_amount)) {
        subParts.push(`${formatAmount(entry.abs_amount, true)} ${entry.asset}`);
      }
      primaryHtml = `<span class="anomaly-primary-val tabular val-neg">${escapeHtml(pctStr)}</span>`;
      secondaryHtml = `<span class="anomaly-secondary-val tabular">${escapeHtml(subParts.join(" · ") || `余 ${availText}`)}</span>`;
    } else if (boardType === "refill") {
      const pctStr = isFiniteNum(entry.pct) ? formatPct(entry.pct) : formatAmount(entry.abs_amount, true);
      const subParts = [];
      if (isFiniteNum(entry.abs_usdt)) subParts.push(formatUsdt(entry.abs_usdt, true));
      if (isFiniteNum(entry.pct) && isFiniteNum(entry.abs_amount)) {
        subParts.push(`${formatAmount(entry.abs_amount, true)} ${entry.asset}`);
      }
      primaryHtml = `<span class="anomaly-primary-val tabular val-pos">${escapeHtml(pctStr)}</span>`;
      secondaryHtml = `<span class="anomaly-secondary-val tabular">${escapeHtml(subParts.join(" · ") || `余 ${availText}`)}</span>`;
    } else if (boardType === "apr") {
      const jumpStr = isFiniteNum(entry.apr_diff) ? formatAprDiff(entry.apr_diff) : formatApr(entry.apr);
      primaryHtml = `<span class="anomaly-primary-val tabular val-apr-high">${escapeHtml(jumpStr)}</span>`;
      secondaryHtml = `<span class="anomaly-secondary-val tabular">当前 APR ${escapeHtml(formatApr(entry.apr))}</span>`;
    } else {
      // Key Signals: okx_broke_bound & depleted
      if (entry.signal_kind === "okx_broke_bound") {
        primaryHtml = `<span class="anomaly-primary-val tabular val-neg">现余 ${escapeHtml(availText)}</span>`;
        const deltaInfo = isFiniteNum(entry.abs_usdt)
          ? `Δ ${formatUsdt(entry.abs_usdt, true)}`
          : `Δ ${formatAmount(entry.abs_amount, true)}`;
        secondaryHtml = `<span class="anomaly-secondary-val tabular">${escapeHtml(deltaInfo)}</span>`;
      } else if (entry.signal_kind === "depleted") {
        primaryHtml = `<span class="anomaly-primary-val tabular val-neg">余量归零 (0)</span>`;
        const dropInfo = isFiniteNum(entry.abs_usdt) && entry.abs_usdt !== 0
          ? `Δ ${formatUsdt(entry.abs_usdt, true)}`
          : isFiniteNum(entry.apr)
            ? `APR ${formatApr(entry.apr)}`
            : usdtText;
        secondaryHtml = `<span class="anomaly-secondary-val tabular">${escapeHtml(dropInfo)}</span>`;
      } else {
        const sigText = isFiniteNum(entry.pct) ? formatPct(entry.pct) : formatApr(entry.apr);
        primaryHtml = `<span class="anomaly-primary-val tabular">${escapeHtml(sigText)}</span>`;
        secondaryHtml = `<span class="anomaly-secondary-val tabular">余 ${escapeHtml(availText)}</span>`;
      }
    }

    return `
      <div class="anomaly-item" tabindex="0" role="button" data-open-asset="${escapeHtml(entry.asset)}"
           title="点击查看 ${escapeHtml(entry.asset)} 跨所多借贷池历史趋势曲线">
        <div class="anomaly-left">
          <div class="anomaly-asset-line">
            <span class="anomaly-ticker">${escapeHtml(entry.asset)}</span>
            <span class="ex-tag ${exchangeCls(entry.exchange)}">${escapeHtml(exchangeName(entry.exchange))}</span>
            <span class="anomaly-pool-text">${escapeHtml(poolText)}</span>
            ${extraBadge}
          </div>
          <div class="anomaly-sub-line tabular">
            <span>余 ${escapeHtml(availText)}</span>
            <span>·</span>
            <span>${escapeHtml(usdtText)}</span>
            ${isFiniteNum(entry.apr) ? `<span>· APR ${escapeHtml(formatApr(entry.apr))}</span>` : ""}
          </div>
        </div>
        <div class="anomaly-right">
          ${primaryHtml}
          ${secondaryHtml}
        </div>
      </div>
    `;
  }

  // ======================== Filtering, Sorting & Pagination ========================
  function hasActiveFilter() {
    return (
      state.filters.asset.trim() !== "" ||
      state.filters.exchange !== "all" ||
      state.filters.pool !== "all" ||
      state.filters.status !== "all"
    );
  }

  function compareNullableNumbers(aVal, bVal, dirMul) {
    const aOk = isFiniteNum(aVal);
    const bOk = isFiniteNum(bVal);
    if (!aOk && !bOk) return 0;
    if (!aOk) return 1; // Always push nulls/missing to bottom
    if (!bOk) return -1;
    return (aVal - bVal) * dirMul;
  }

  function applyFiltersAndSort() {
    const allRows = Array.isArray(state.dashboard?.rows) ? state.dashboard.rows : [];
    const q = state.filters.asset.trim().toUpperCase();
    const ex = state.filters.exchange;
    const pool = state.filters.pool;
    const st = state.filters.status;

    dom.btnResetFilters.hidden = !hasActiveFilter();
    dom.btnClearSearch.hidden = q.length === 0;

    const matched = [];
    for (let i = 0; i < allRows.length; i++) {
      const r = allRows[i];
      if (ex !== "all" && r.exchange !== ex) continue;
      if (!matchesPoolFilter(r.exchange, r.pool, pool)) continue;
      if (st !== "all" && r.status !== st) continue;
      if (q && !String(r.asset || "").toUpperCase().includes(q)) continue;
      matched.push(r);
    }

    const dirMul = state.sort.dir === "asc" ? 1 : -1;
    const key = state.sort.key;

    matched.sort((a, b) => {
      let cmp = 0;
      if (key === "asset") {
        cmp = String(a.asset || "").localeCompare(String(b.asset || "")) * dirMul;
      } else if (key === "pool") {
        const ka = `${a.exchange}:${a.pool}`;
        const kb = `${b.exchange}:${b.pool}`;
        cmp = ka.localeCompare(kb) * dirMul;
      } else if (key === "available") {
        cmp = compareNullableNumbers(a.available, b.available, dirMul);
      } else if (key === "usdt_value") {
        cmp = compareNullableNumbers(a.usdt_value, b.usdt_value, dirMul);
      } else if (key === "apr") {
        cmp = compareNullableNumbers(a.apr, b.apr, dirMul);
      } else if (key === "abs_amount") {
        cmp = compareNullableNumbers(getRowDelta(a)?.abs_amount, getRowDelta(b)?.abs_amount, dirMul);
      } else if (key === "abs_usdt") {
        cmp = compareNullableNumbers(getRowDelta(a)?.abs_usdt, getRowDelta(b)?.abs_usdt, dirMul);
      } else if (key === "pct") {
        const da = getRowDelta(a);
        const db = getRowDelta(b);
        const pa = isFiniteNum(da?.pct) ? da.pct : da?.broke_lower_bound ? -999 : null;
        const pb = isFiniteNum(db?.pct) ? db.pct : db?.broke_lower_bound ? -999 : null;
        cmp = compareNullableNumbers(pa, pb, dirMul);
      } else if (key === "updated_ts_ms") {
        cmp = compareNullableNumbers(a.updated_ts_ms, b.updated_ts_ms, dirMul);
      }

      if (cmp !== 0) return cmp;
      // Deterministic tie-breaker
      const byUsdt = compareNullableNumbers(a.usdt_value, b.usdt_value, -1);
      if (byUsdt !== 0) return byUsdt;
      return String(a.asset || "").localeCompare(String(b.asset || ""));
    });

    state.filteredRows = matched;
    dom.tableMatchSummary.textContent = hasActiveFilter()
      ? `匹配 ${matched.length.toLocaleString("en-US")} / 总计 ${allRows.length.toLocaleString("en-US")} 条序列`
      : `共 ${allRows.length.toLocaleString("en-US")} 条借贷池序列`;

    renderSortHeaders();
    renderTablePage();
  }

  function renderSortHeaders() {
    const ths = dom.overviewThead.querySelectorAll("th.sortable");
    ths.forEach((th) => {
      const k = th.dataset.sort;
      const icon = th.querySelector(".sort-icon");
      if (k === state.sort.key) {
        th.classList.add("active-sort");
        if (icon) icon.textContent = state.sort.dir === "asc" ? "▲" : "▼";
      } else {
        th.classList.remove("active-sort");
        if (icon) icon.textContent = "⇅";
      }
    });
  }

  function renderTablePage() {
    const total = state.filteredRows.length;
    const allTotal = Array.isArray(state.dashboard?.rows) ? state.dashboard.rows.length : 0;
    const pageSize = state.pagination.pageSize;
    const totalPages = Math.max(1, Math.ceil(total / pageSize));
    if (state.pagination.page > totalPages) state.pagination.page = totalPages;
    if (state.pagination.page < 1) state.pagination.page = 1;

    const page = state.pagination.page;
    const startIdx = (page - 1) * pageSize;
    const endIdx = Math.min(total, startIdx + pageSize);
    const pageRows = state.filteredRows.slice(startIdx, endIdx);

    dom.paginationInfo.textContent =
      total === 0
        ? "当前显示 0 条"
        : `显示第 ${(startIdx + 1).toLocaleString("en-US")}–${endIdx.toLocaleString("en-US")} 条 / 共 ${total.toLocaleString("en-US")} 条`;
    dom.pageIndicator.textContent = `第 ${page} / ${totalPages} 页`;
    dom.btnPageFirst.disabled = page <= 1;
    dom.btnPagePrev.disabled = page <= 1;
    dom.btnPageNext.disabled = page >= totalPages;
    dom.btnPageLast.disabled = page >= totalPages;

    if (pageRows.length === 0) {
      if (allTotal === 0) {
        dom.overviewTbody.innerHTML = `
          <tr>
            <td colspan="9" class="table-empty-cell">
              当前暂无借贷池快照数据。请检查顶部采集器状态（是否需填写交易所 API Key 或等待首轮轮询完成）。
            </td>
          </tr>`;
      } else {
        dom.overviewTbody.innerHTML = `
          <tr>
            <td colspan="9" class="table-empty-cell">
              没有匹配当前筛选条件的记录。
              <button type="button" class="btn btn-xs" id="btn-empty-reset" style="margin-left:8px;">重置筛选条件</button>
            </td>
          </tr>`;
        const resetBtn = document.getElementById("btn-empty-reset");
        if (resetBtn) resetBtn.addEventListener("click", resetFilters);
      }
      return;
    }

    const now = referenceNowMs();
    dom.overviewTbody.innerHTML = pageRows
      .map((r) => {
        const statusMeta = ROW_STATUS_META[r.status] || ROW_STATUS_META.unconfigured;
        const isLower = r.quota_bound === "lower_bound";
        const isStale = r.status === "stale";
        const delta = getRowDelta(r);

        // Column 3: Available
        const availStr = `${isLower ? ">" : ""}${formatAmount(r.available)}`;
        const lowerPill = isLower ? `<span class="badge badge-okx-bound">OKX下界</span>` : "";
        const availCell = `
          <div class="cell-avail-wrap tabular">
            ${lowerPill}
            <span class="${isStale ? "stale-strike" : r.available === 0 ? "val-neg" : ""}">${escapeHtml(availStr)}</span>
          </div>`;

        // Column 4: USDT Value
        const usdtStr = formatUsdt(r.usdt_value, false, isLower);
        const priceTip = isFiniteNum(r.usdt_price)
          ? `参考现货单价: ${formatUsdt(r.usdt_price)}`
          : "";

        // Column 5: APR with mandatory Raw Rate hover tooltip
        const aprStr = formatApr(r.apr);
        const rawTip = formatRawRateTooltip(r.raw_rate, r.raw_rate_period);
        let aprCls = "";
        if (isFiniteNum(r.apr)) {
          if (r.apr >= 0.5) aprCls = "val-apr-extreme";
          else if (r.apr >= 0.2) aprCls = "val-apr-high";
        }
        const aprCell = isFiniteNum(r.apr)
          ? `<span class="apr-hover-target tabular ${aprCls}" data-tip="${escapeHtml(rawTip)}" title="${escapeHtml(rawTip)}">${escapeHtml(aprStr)}</span>`
          : `<span class="val-muted tabular" title="${escapeHtml(rawTip)}">—</span>`;

        // Column 6: Delta Amount
        let dAmtHtml = `<span class="val-muted">—</span>`;
        if (delta && isFiniteNum(delta.abs_amount)) {
          const cls = delta.abs_amount < 0 ? "val-neg" : delta.abs_amount > 0 ? "val-pos" : "val-muted";
          dAmtHtml = `<span class="${cls}">${escapeHtml(formatAmount(delta.abs_amount, true))}</span>`;
        }

        // Column 7: Delta USDT
        let dUsdtHtml = `<span class="val-muted">—</span>`;
        if (delta && isFiniteNum(delta.abs_usdt)) {
          const cls = delta.abs_usdt < 0 ? "val-neg" : delta.abs_usdt > 0 ? "val-pos" : "val-muted";
          dUsdtHtml = `<span class="${cls}">${escapeHtml(formatUsdt(delta.abs_usdt, true))}</span>`;
        }

        // Column 8: Delta Pct / Broke Lower Bound / Masked Lower Bound
        let dPctHtml = `<span class="val-muted">—</span>`;
        if (delta && delta.broke_lower_bound) {
          const extraPct = isFiniteNum(delta.pct) ? ` <span class="val-neg">${escapeHtml(formatPct(delta.pct))}</span>` : "";
          dPctHtml = `<span class="badge badge-broke" title="OKX 可借额度刚从 >X 下界跌穿进入精确报警区间">跌穿 &gt;X!</span>${extraPct}`;
        } else if (delta && isFiniteNum(delta.pct)) {
          const cls = delta.pct < 0 ? "val-neg" : delta.pct > 0 ? "val-pos" : "val-muted";
          dPctHtml = `<span class="${cls}">${escapeHtml(formatPct(delta.pct))}</span>`;
        } else if ((!delta || delta.pct === null || delta.pct === undefined) && isLower) {
          dPctHtml = `<span class="badge badge-masked" title="当前处于 OKX >X 下界脱敏区间，精确百分比涨跌幅不可见">下界脱敏</span>`;
        }

        // Column 9: Status & Updated Timestamp
        const ageStr =
          isFiniteNum(r.updated_ts_ms) && r.updated_ts_ms > 0
            ? formatRelativeAge(r.updated_ts_ms, now)
            : "—";
        const fullTs = formatFullDateTime(r.updated_ts_ms);
        const statusTip = isStale
          ? `数据失联陈旧（并非额度未变）\n最后快照时间: ${fullTs}`
          : `最后更新时间: ${fullTs}`;

        return `
          <tr class="${statusMeta.rowCls}" data-open-asset="${escapeHtml(r.asset)}">
            <td class="col-left">
              <div class="cell-asset">
                <span class="asset-symbol">${escapeHtml(r.asset)}</span>
                <span class="trend-hint">曲线 &nearr;</span>
              </div>
            </td>
            <td class="col-left">
              <div class="cell-pool">
                <span class="ex-tag ${exchangeCls(r.exchange)}">${escapeHtml(exchangeName(r.exchange))}</span>
                <span class="pool-name-zh">${escapeHtml(poolShortZh(r.exchange, r.pool))}</span>
              </div>
            </td>
            <td class="col-right">${availCell}</td>
            <td class="col-right tabular" ${priceTip ? `data-tip="${escapeHtml(priceTip)}" title="${escapeHtml(priceTip)}"` : ""}>
              ${r.usdt_value === null || r.usdt_value === undefined ? `<span class="val-muted">—</span>` : escapeHtml(usdtStr)}
            </td>
            <td class="col-right">${aprCell}</td>
            <td class="col-right tabular">${dAmtHtml}</td>
            <td class="col-right tabular">${dUsdtHtml}</td>
            <td class="col-right tabular">${dPctHtml}</td>
            <td class="col-right">
              <div class="cell-status-wrap" data-tip="${escapeHtml(statusTip)}" title="${escapeHtml(statusTip)}">
                <span class="badge ${statusMeta.badgeCls}">${statusMeta.text}</span>
                <span class="row-age tabular" data-rel-ts="${isFiniteNum(r.updated_ts_ms) && r.updated_ts_ms > 0 ? r.updated_ts_ms : ""}">${escapeHtml(ageStr)}</span>
              </div>
            </td>
          </tr>
        `;
      })
      .join("");
  }

  function resetFilters() {
    state.filters.asset = "";
    state.filters.exchange = "all";
    state.filters.pool = "all";
    state.filters.status = "all";
    state.pagination.page = 1;

    dom.filterAsset.value = "";
    dom.filterPool.value = "all";
    syncPillActive(dom.filterExchangePills, "exchange", "all");
    syncPillActive(dom.filterStatusPills, "status", "all");
    renderHeaderAndCollectors();
    applyFiltersAndSort();
  }

  function syncPillActive(container, attrName, activeVal) {
    container.querySelectorAll("button").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset[attrName] === activeVal);
    });
  }

  // ======================== Single-Asset Historical Modal & Dual Canvas Charts ========================
  function openHistoryModal(asset) {
    if (!asset) return;
    state.modal.open = true;
    state.modal.asset = asset;
    state.modal.hiddenSeries.clear();
    state.modal.hoverTsMs = null;
    state.modal.historyData = null;

    dom.modalAssetTitle.textContent = asset;
    renderModalAssetMeta(asset);
    dom.historyModal.hidden = false;
    document.body.style.overflow = "hidden";

    fetchAssetHistory();
  }

  function closeHistoryModal() {
    state.modal.open = false;
    state.modal.hoverTsMs = null;
    dom.chartTooltip.hidden = true;
    if (state.modal.abortCtrl) {
      state.modal.abortCtrl.abort();
      state.modal.abortCtrl = null;
    }
    dom.historyModal.hidden = true;
    document.body.style.overflow = "";
  }

  function renderModalAssetMeta(asset) {
    const rows = Array.isArray(state.dashboard?.rows)
      ? state.dashboard.rows.filter((r) => r.asset === asset)
      : [];
    if (rows.length === 0) {
      dom.modalAssetMeta.innerHTML = `<span class="meta-chip">点击时间跨度拉取 SQLite 历史时序点</span>`;
      return;
    }
    let totalUsdt = 0;
    let hasUsdt = false;
    let hasBound = false;
    let minApr = Infinity;
    let maxApr = -Infinity;

    for (const r of rows) {
      if (r.quota_bound === "lower_bound") hasBound = true;
      if (isFiniteNum(r.usdt_value)) {
        totalUsdt += r.usdt_value;
        hasUsdt = true;
      }
      if (isFiniteNum(r.apr)) {
        if (r.apr < minApr) minApr = r.apr;
        if (r.apr > maxApr) maxApr = r.apr;
      }
    }

    const chips = [`<span class="meta-chip">覆盖借贷池: <strong>${rows.length}</strong> 个</span>`];
    if (hasUsdt) {
      chips.push(
        `<span class="meta-chip">跨所可借总货值: <strong>${escapeHtml(formatUsdt(totalUsdt, false, hasBound))}</strong></span>`
      );
    }
    if (minApr <= maxApr && isFiniteNum(minApr)) {
      const aprSpan =
        Math.abs(maxApr - minApr) < 1e-6
          ? formatApr(minApr)
          : `${formatApr(minApr)} ~ ${formatApr(maxApr)}`;
      chips.push(`<span class="meta-chip">跨所 APR 区间: <strong>${escapeHtml(aprSpan)}</strong></span>`);
    }
    dom.modalAssetMeta.innerHTML = chips.join("");
  }

  async function fetchAssetHistory() {
    if (!state.modal.open || !state.modal.asset) return;
    if (state.modal.abortCtrl) {
      state.modal.abortCtrl.abort();
    }
    const ctrl = new AbortController();
    state.modal.abortCtrl = ctrl;

    const rangeMs = HISTORY_RANGE_MS[state.modal.range] || HISTORY_RANGE_MS["24h"];
    const anchorMs = state.dashboard?.generated_at_ms > 0 ? state.dashboard.generated_at_ms : Date.now();
    const sinceMs = Math.max(0, Math.floor(anchorMs - rangeMs));

    dom.historyStatusMsg.hidden = false;
    dom.historyStatusMsg.className = "modal-status-bar";
    dom.historyStatusMsg.textContent = `正在加载 ${state.modal.asset} 历史曲线数据...`;

    try {
      const url = `/api/history?asset=${encodeURIComponent(state.modal.asset)}&since_ms=${sinceMs}`;
      const resp = await fetch(url, {
        headers: { Accept: "application/json" },
        cache: "no-store",
        signal: ctrl.signal,
      });
      if (!resp.ok) {
        throw new Error(`HTTP ${resp.status} ${resp.statusText}`);
      }
      const data = await resp.json();
      // Normalize & sort each series' points ascending by ts_ms
      if (Array.isArray(data.series)) {
        data.series.forEach((s, idx) => {
          s._key = poolKey(s.exchange, s.pool);
          s._color = seriesColor(s.exchange, s.pool, idx);
          s._label = poolFullZh(s.exchange, s.pool, s.label);
          if (Array.isArray(s.points)) {
            s.points.sort((a, b) => a.ts_ms - b.ts_ms);
          } else {
            s.points = [];
          }
        });
      } else {
        data.series = [];
      }

      state.modal.historyData = data;
      dom.historyStatusMsg.hidden = true;
      renderHistoryLegend();
      drawBothHistoryCharts();
    } catch (err) {
      if (err?.name === "AbortError") return;
      dom.historyStatusMsg.hidden = false;
      dom.historyStatusMsg.className = "modal-status-bar status-err";
      dom.historyStatusMsg.textContent = `加载历史曲线失败: ${err?.message || "网络错误"}`;
      drawBothHistoryCharts();
    }
  }

  function renderHistoryLegend() {
    const seriesList = state.modal.historyData?.series || [];
    dom.btnLegendAll.hidden = state.modal.hiddenSeries.size === 0;

    if (seriesList.length === 0) {
      dom.historyLegend.innerHTML = `<span class="val-muted">当前时间范围内暂无历史池序列</span>`;
      return;
    }

    dom.historyLegend.innerHTML = seriesList
      .map((s) => {
        const isOff = state.modal.hiddenSeries.has(s._key);
        const lastPt = s.points.length > 0 ? s.points[s.points.length - 1] : null;
        const latestHint = lastPt
          ? `${lastPt.quota_bound === "lower_bound" ? ">" : ""}${formatAmount(lastPt.available)}`
          : "0点";
        return `
          <button type="button" class="legend-chip ${isOff ? "series-off" : ""}" data-series-key="${escapeHtml(s._key)}">
            <span class="legend-swatch" style="background:${escapeHtml(s._color)}"></span>
            <span>${escapeHtml(s._label)}</span>
            <span class="legend-count">(${escapeHtml(latestHint)} · ${s.points.length}点)</span>
          </button>
        `;
      })
      .join("");
  }

  function getVisibleHistorySeries() {
    const all = state.modal.historyData?.series || [];
    return all.filter((s) => !state.modal.hiddenSeries.has(s._key) && s.points.length > 0);
  }

  function prepareCanvas(canvas) {
    const rect = canvas.getBoundingClientRect();
    const dpr = Math.min(window.devicePixelRatio || 1, 3);
    const width = Math.max(200, Math.floor(rect.width));
    const height = Math.max(120, Math.floor(rect.height));
    const targetW = Math.floor(width * dpr);
    const targetH = Math.floor(height * dpr);
    if (canvas.width !== targetW || canvas.height !== targetH) {
      canvas.width = targetW;
      canvas.height = targetH;
    }
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return { ctx, width, height };
  }

  // Min-max-first-last per pixel bucket reducer so 30d high-density series render at 60fps
  // without losing spikes, drops to zero, or quota_bound transitions.
  function decimatePoints(points, valueFn, maxBuckets) {
    const valid = [];
    for (let i = 0; i < points.length; i++) {
      const y = valueFn(points[i]);
      if (isFiniteNum(y)) {
        valid.push({ pt: points[i], y });
      }
    }
    if (valid.length <= maxBuckets * 2 || maxBuckets <= 0) {
      return valid;
    }

    const minTs = valid[0].pt.ts_ms;
    const maxTs = valid[valid.length - 1].pt.ts_ms;
    if (maxTs <= minTs) return valid;

    const bucketSpan = (maxTs - minTs) / maxBuckets;
    const out = [];
    let idx = 0;

    for (let b = 0; b < maxBuckets && idx < valid.length; b++) {
      const bucketEnd = b === maxBuckets - 1 ? Infinity : minTs + (b + 1) * bucketSpan;
      if (valid[idx].pt.ts_ms > bucketEnd) continue;

      const first = valid[idx];
      let last = first;
      let minItem = first;
      let maxItem = first;
      const transitions = [];
      let prevBound = first.pt.quota_bound;

      while (idx < valid.length && valid[idx].pt.ts_ms <= bucketEnd) {
        const cur = valid[idx];
        last = cur;
        if (cur.y < minItem.y) minItem = cur;
        if (cur.y > maxItem.y) maxItem = cur;
        if (cur.pt.quota_bound !== prevBound) {
          transitions.push(cur);
          prevBound = cur.pt.quota_bound;
        }
        idx++;
      }

      const candidates = [first, minItem, maxItem, last, ...transitions];
      candidates.sort((a, c) => a.pt.ts_ms - c.pt.ts_ms);
      for (const c of candidates) {
        if (out.length === 0 || out[out.length - 1].pt !== c.pt) {
          out.push(c);
        }
      }
    }
    return out;
  }

  function computeNiceTicks(minVal, maxVal, count = 5) {
    let lo = minVal;
    let hi = maxVal;
    if (!isFiniteNum(lo) || !isFiniteNum(hi)) return { lo: 0, hi: 1, ticks: [0, 0.5, 1] };

    if (Math.abs(hi - lo) < 1e-12) {
      if (hi === 0) {
        lo = 0;
        hi = 1;
      } else {
        lo = Math.max(0, lo * 0.88);
        hi = hi * 1.12;
      }
    } else {
      const pad = (hi - lo) * 0.08;
      lo = lo >= 0 ? Math.max(0, lo - pad) : lo - pad;
      hi = hi + pad;
    }

    const rawStep = (hi - lo) / Math.max(2, count - 1);
    const mag = Math.pow(10, Math.floor(Math.log10(rawStep)));
    const norm = rawStep / mag;
    let step = mag;
    if (norm > 5) step = 10 * mag;
    else if (norm > 2) step = 5 * mag;
    else if (norm > 1) step = 2 * mag;

    const niceLo = Math.floor(lo / step) * step;
    const niceHi = Math.ceil(hi / step) * step;
    const ticks = [];
    for (let v = niceLo; v <= niceHi + step * 0.25 && ticks.length < 10; v += step) {
      ticks.push(Math.abs(v) < 1e-12 ? 0 : v);
    }
    return { lo: niceLo, hi: Math.max(niceHi, niceLo + step), ticks };
  }

  function formatXAxisTime(tsMs, spanMs) {
    const d = new Date(tsMs);
    if (spanMs <= 36 * 3600 * 1000) {
      return `${pad2(d.getHours())}:${pad2(d.getMinutes())}`;
    }
    return `${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}`;
  }

  function findNearestPoint(points, targetTs, edgeSlackMs = 0) {
    if (!points || points.length === 0) return null;
    const firstTs = points[0].ts_ms;
    const lastTs = points[points.length - 1].ts_ms;
    if (edgeSlackMs > 0 && (targetTs < firstTs - edgeSlackMs || targetTs > lastTs + edgeSlackMs)) {
      return null;
    }
    let lo = 0;
    let hi = points.length - 1;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (points[mid].ts_ms < targetTs) lo = mid + 1;
      else hi = mid;
    }
    let best = points[lo];
    if (lo > 0 && Math.abs(points[lo - 1].ts_ms - targetTs) <= Math.abs(best.ts_ms - targetTs)) {
      best = points[lo - 1];
    }
    return best;
  }

  function drawBothHistoryCharts() {
    if (!state.modal.open) return;
    const visibleSeries = getVisibleHistorySeries();

    // Shared X time domain across both canvases so crosshairs align pixel-for-pixel
    let minTs = Infinity;
    let maxTs = -Infinity;
    for (const s of visibleSeries) {
      if (s.points.length > 0) {
        if (s.points[0].ts_ms < minTs) minTs = s.points[0].ts_ms;
        const lastTs = s.points[s.points.length - 1].ts_ms;
        if (lastTs > maxTs) maxTs = lastTs;
      }
    }
    if (!isFiniteNum(minTs) || !isFiniteNum(maxTs) || minTs > maxTs) {
      const now = Date.now();
      minTs = now - 3600 * 1000;
      maxTs = now;
    } else if (minTs === maxTs) {
      minTs -= 1800 * 1000;
      maxTs += 1800 * 1000;
    }

    state.modal.domainMinTs = minTs;
    state.modal.domainMaxTs = maxTs;

    const invUnit = state.modal.unit;
    drawSingleChart({
      canvas: dom.chartInventory,
      seriesList: visibleSeries,
      minTs,
      maxTs,
      isInventory: true,
      valueFn: (pt) => (invUnit === "usdt" ? pt.usdt_value : pt.available),
      yTickFormat: (v) => (invUnit === "usdt" ? formatUsdt(v) : formatAmount(v)),
      emptyMsg:
        (state.modal.historyData?.series || []).length === 0
          ? "当前时间跨度内暂无落盘历史数据"
          : invUnit === "usdt" && visibleSeries.length > 0
            ? "所选借贷池暂无 USDT 折算报价，可切换至「币本位数量」查看"
            : "请在上方图例勾选至少一个借贷池",
    });

    drawSingleChart({
      canvas: dom.chartApr,
      seriesList: visibleSeries,
      minTs,
      maxTs,
      isInventory: false,
      valueFn: (pt) => (isFiniteNum(pt.apr) ? pt.apr * 100 : null),
      yTickFormat: (v) => `${v >= 100 ? v.toFixed(0) : v >= 10 ? v.toFixed(1) : v.toFixed(2)}%`,
      emptyMsg:
        (state.modal.historyData?.series || []).length === 0
          ? "当前时间跨度内暂无利率历史数据"
          : "所选借贷池在当前区间暂无有效 APR 数据",
    });

    updateChartTooltip(visibleSeries, minTs, maxTs);
  }

  function drawSingleChart({
    canvas,
    seriesList,
    minTs,
    maxTs,
    isInventory,
    valueFn,
    yTickFormat,
    emptyMsg,
  }) {
    const { ctx, width, height } = prepareCanvas(canvas);
    ctx.clearRect(0, 0, width, height);

    const plotLeft = CHART_PAD.left;
    const plotRight = width - CHART_PAD.right;
    const plotTop = CHART_PAD.top;
    const plotBottom = height - CHART_PAD.bottom;
    const plotW = Math.max(40, plotRight - plotLeft);
    const plotH = Math.max(40, plotBottom - plotTop);

    // Prepare decimated series points & Y range
    let minY = Infinity;
    let maxY = -Infinity;
    const renderedSeries = [];

    for (const s of seriesList) {
      const pts = decimatePoints(s.points, valueFn, Math.floor(plotW * 0.75));
      if (pts.length === 0) continue;
      for (let i = 0; i < pts.length; i++) {
        if (pts[i].y < minY) minY = pts[i].y;
        if (pts[i].y > maxY) maxY = pts[i].y;
      }
      renderedSeries.push({ series: s, pts });
    }

    // Plot border & background grid
    ctx.strokeStyle = "#182235";
    ctx.lineWidth = 1;
    ctx.strokeRect(plotLeft, plotTop, plotW, plotH);

    if (renderedSeries.length === 0) {
      ctx.fillStyle = "#64748b";
      ctx.font = '12px -apple-system, BlinkMacSystemFont, "PingFang SC", sans-serif';
      ctx.textAlign = "center";
      ctx.textBaseline = "middle";
      ctx.fillText(emptyMsg, plotLeft + plotW / 2, plotTop + plotH / 2);
      return;
    }

    const { lo: yLo, hi: yHi, ticks: yTicks } = computeNiceTicks(minY, maxY, 5);
    const xOf = (ts) => plotLeft + ((ts - minTs) / (maxTs - minTs)) * plotW;
    const yOf = (val) => plotBottom - ((val - yLo) / (yHi - yLo)) * plotH;

    // Horizontal Y gridlines & labels
    ctx.font = '11px "JetBrains Mono", "SF Mono", Consolas, monospace';
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    for (const tick of yTicks) {
      const y = yOf(tick);
      if (y < plotTop - 1 || y > plotBottom + 1) continue;
      ctx.strokeStyle = "#162033";
      ctx.beginPath();
      ctx.moveTo(plotLeft, y);
      ctx.lineTo(plotRight, y);
      ctx.stroke();

      ctx.fillStyle = "#7c8ea6";
      ctx.fillText(yTickFormat(tick), plotLeft - 8, y);
    }

    // Vertical X time ticks
    const xTickCount = Math.max(3, Math.min(7, Math.floor(plotW / 130)));
    const spanMs = maxTs - minTs;
    ctx.textAlign = "center";
    ctx.textBaseline = "top";
    for (let i = 0; i <= xTickCount; i++) {
      const ratio = i / xTickCount;
      const ts = minTs + ratio * spanMs;
      const x = plotLeft + ratio * plotW;

      ctx.strokeStyle = "#141d2e";
      ctx.beginPath();
      ctx.moveTo(x, plotTop);
      ctx.lineTo(x, plotBottom);
      ctx.stroke();

      ctx.fillStyle = "#7c8ea6";
      const align = i === 0 ? "left" : i === xTickCount ? "right" : "center";
      ctx.textAlign = align;
      ctx.fillText(formatXAxisTime(ts, spanMs), x, plotBottom + 7);
    }

    // Clip paths to plot area
    ctx.save();
    ctx.beginPath();
    ctx.rect(plotLeft - 4, plotTop - 4, plotW + 8, plotH + 8);
    ctx.clip();

    // Draw each series
    for (const { series, pts } of renderedSeries) {
      const color = series._color;
      ctx.lineWidth = 2;
      ctx.lineJoin = "round";
      ctx.lineCap = "round";
      ctx.strokeStyle = color;

      if (pts.length >= 2) {
        if (!isInventory) {
          // Solid line for APR
          ctx.setLineDash([]);
          ctx.beginPath();
          ctx.moveTo(xOf(pts[0].pt.ts_ms), yOf(pts[0].y));
          for (let i = 1; i < pts.length; i++) {
            ctx.lineTo(xOf(pts[i].pt.ts_ms), yOf(pts[i].y));
          }
          ctx.stroke();
        } else {
          // Inventory chart: solid segments for exact quota, dashed segments where lower_bound
          let segIdx = 1;
          while (segIdx < pts.length) {
            const isBoundSeg =
              pts[segIdx - 1].pt.quota_bound === "lower_bound" ||
              pts[segIdx].pt.quota_bound === "lower_bound";
            ctx.setLineDash(isBoundSeg ? [6, 4] : []);
            ctx.beginPath();
            ctx.moveTo(xOf(pts[segIdx - 1].pt.ts_ms), yOf(pts[segIdx - 1].y));
            while (segIdx < pts.length) {
              const curBound =
                pts[segIdx - 1].pt.quota_bound === "lower_bound" ||
                pts[segIdx].pt.quota_bound === "lower_bound";
              if (curBound !== isBoundSeg) break;
              ctx.lineTo(xOf(pts[segIdx].pt.ts_ms), yOf(pts[segIdx].y));
              segIdx++;
            }
            ctx.stroke();
          }
          ctx.setLineDash([]);
        }
      }

      // Point markers:
      // - Always draw hollow dots along lower_bound points on inventory chart (spaced cleanly)
      // - Draw solid dots when series is sparse (<= 45 pts) or single-point
      let lastMarkerX = -999;
      for (let i = 0; i < pts.length; i++) {
        const p = pts[i];
        const x = xOf(p.pt.ts_ms);
        const y = yOf(p.y);
        const isLower = isInventory && p.pt.quota_bound === "lower_bound";
        const prevLower = i > 0 && isInventory && pts[i - 1].pt.quota_bound === "lower_bound";
        const isTransition = i > 0 && isLower !== prevLower;

        if (isLower) {
          if (pts.length <= 60 || isTransition || i === 0 || i === pts.length - 1 || x - lastMarkerX >= 28) {
            ctx.setLineDash([]);
            ctx.beginPath();
            ctx.arc(x, y, 3.3, 0, Math.PI * 2);
            ctx.fillStyle = "#0a0f1a";
            ctx.fill();
            ctx.lineWidth = 1.8;
            ctx.strokeStyle = color;
            ctx.stroke();
            lastMarkerX = x;
          }
        } else if (pts.length <= 45 || isTransition) {
          ctx.setLineDash([]);
          ctx.beginPath();
          ctx.arc(x, y, pts.length === 1 ? 4.2 : 2.5, 0, Math.PI * 2);
          ctx.fillStyle = color;
          ctx.fill();
        }
      }
    }

    // Shared Hover Crosshair & Active Point Highlights
    if (isFiniteNum(state.modal.hoverTsMs)) {
      const hoverTs = state.modal.hoverTsMs;
      if (hoverTs >= minTs && hoverTs <= maxTs) {
        const cx = xOf(hoverTs);
        ctx.save();
        ctx.setLineDash([4, 4]);
        ctx.strokeStyle = "rgba(148, 163, 184, 0.65)";
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(cx, plotTop);
        ctx.lineTo(cx, plotBottom);
        ctx.stroke();
        ctx.restore();

        const maxSnapDist = Math.max(120 * 1000, (maxTs - minTs) * 0.06);
        for (const { series } of renderedSeries) {
          const near = findNearestPoint(series.points, hoverTs, maxSnapDist);
          if (!near) continue;
          const val = valueFn(near);
          if (!isFiniteNum(val)) continue;
          const px = xOf(near.ts_ms);
          const py = yOf(val);
          const isLower = isInventory && near.quota_bound === "lower_bound";

          ctx.beginPath();
          ctx.arc(px, py, 5, 0, Math.PI * 2);
          if (isLower) {
            ctx.fillStyle = "#0a0f1a";
            ctx.fill();
            ctx.lineWidth = 2.4;
            ctx.strokeStyle = series._color;
            ctx.stroke();
          } else {
            ctx.fillStyle = series._color;
            ctx.fill();
            ctx.lineWidth = 2;
            ctx.strokeStyle = "#ffffff";
            ctx.stroke();
          }
        }
      }
    }

    ctx.restore();
  }

  function updateChartTooltip(visibleSeries, minTs, maxTs) {
    const hoverTs = state.modal.hoverTsMs;
    if (!isFiniteNum(hoverTs) || visibleSeries.length === 0) {
      dom.chartTooltip.hidden = true;
      return;
    }

    const maxSnapDist = Math.max(120 * 1000, (maxTs - minTs) * 0.06);
    const hits = [];
    let displayTs = hoverTs;
    let bestDist = Infinity;

    for (const s of visibleSeries) {
      const pt = findNearestPoint(s.points, hoverTs, maxSnapDist);
      if (!pt) continue;
      const dist = Math.abs(pt.ts_ms - hoverTs);
      if (dist < bestDist) {
        bestDist = dist;
        displayTs = pt.ts_ms;
      }
      hits.push({ series: s, pt });
    }

    if (hits.length === 0) {
      dom.chartTooltip.hidden = true;
      return;
    }

    const rowsHtml = hits
      .map(({ series, pt }) => {
        const isLower = pt.quota_bound === "lower_bound";
        const amtStr = `${isLower ? ">" : ""}${formatAmount(pt.available)}`;
        const usdtStr = isFiniteNum(pt.usdt_value) ? ` (${formatUsdt(pt.usdt_value, false, isLower)})` : "";
        const aprStr = isFiniteNum(pt.apr) ? formatApr(pt.apr) : "—";
        const boundTag = isLower ? ` [OKX下界]` : "";
        return `
          <div class="chart-tt-row">
            <span class="chart-tt-series">
              <span class="chart-tt-dot ${isLower ? "hollow" : ""}" style="background:${escapeHtml(series._color)};color:${escapeHtml(series._color)}"></span>
              ${escapeHtml(series._label)}
            </span>
            <span class="chart-tt-vals">
              <strong>${escapeHtml(amtStr)}</strong>${escapeHtml(usdtStr)}${escapeHtml(boundTag)} · APR <strong>${escapeHtml(aprStr)}</strong>
            </span>
          </div>
        `;
      })
      .join("");

    dom.chartTooltip.innerHTML = `
      <div class="chart-tt-time">${escapeHtml(formatFullDateTime(displayTs))}</div>
      ${rowsHtml}
    `;
    dom.chartTooltip.hidden = false;

    // Position tooltip cleanly inside chartsStack without clipping
    const stackRect = dom.chartsStack.getBoundingClientRect();
    const targetCanvas = state.modal.hoverTarget || dom.chartInventory;
    const canvasRect = targetCanvas.getBoundingClientRect();
    const relX = (state.modal.hoverCanvasX || CHART_PAD.left) + (canvasRect.left - stackRect.left);
    const relY = (state.modal.hoverCanvasY || 30) + (canvasRect.top - stackRect.top);

    const ttWidth = dom.chartTooltip.offsetWidth || 280;
    const ttHeight = dom.chartTooltip.offsetHeight || 110;
    let left = relX + 16;
    if (left + ttWidth > stackRect.width - 8) {
      left = Math.max(8, relX - ttWidth - 16);
    }
    let top = relY - 12;
    if (top + ttHeight > stackRect.height - 6) {
      top = Math.max(6, stackRect.height - ttHeight - 6);
    }
    dom.chartTooltip.style.left = `${Math.round(left)}px`;
    dom.chartTooltip.style.top = `${Math.round(top)}px`;
  }

  function handleCanvasPointerMove(ev, canvas) {
    if (!state.modal.open) return;
    const rect = canvas.getBoundingClientRect();
    const x = ev.clientX - rect.left;
    const y = ev.clientY - rect.top;
    const plotLeft = CHART_PAD.left;
    const plotRight = rect.width - CHART_PAD.right;
    const plotW = Math.max(1, plotRight - plotLeft);

    if (x < plotLeft - 6 || x > plotRight + 6) {
      if (state.modal.hoverTsMs !== null) {
        state.modal.hoverTsMs = null;
        drawBothHistoryCharts();
      }
      return;
    }

    const ratio = Math.min(1, Math.max(0, (x - plotLeft) / plotW));
    const rawTs =
      state.modal.domainMinTs + ratio * (state.modal.domainMaxTs - state.modal.domainMinTs);

    // Snap crosshair to closest actual data point timestamp if within 24px
    const visible = getVisibleHistorySeries();
    const pxMs = ((state.modal.domainMaxTs - state.modal.domainMinTs) / plotW) * 24;
    let snappedTs = rawTs;
    let bestDiff = pxMs;
    for (const s of visible) {
      const near = findNearestPoint(s.points, rawTs, pxMs);
      if (near && Math.abs(near.ts_ms - rawTs) <= bestDiff) {
        bestDiff = Math.abs(near.ts_ms - rawTs);
        snappedTs = near.ts_ms;
      }
    }

    state.modal.hoverTsMs = snappedTs;
    state.modal.hoverCanvasX = x;
    state.modal.hoverCanvasY = y;
    state.modal.hoverTarget = canvas;
    drawBothHistoryCharts();
  }

  function handleCanvasPointerLeave() {
    if (state.modal.hoverTsMs !== null) {
      state.modal.hoverTsMs = null;
      drawBothHistoryCharts();
    }
  }

  // ======================== Live Relative-Age & Auto-Refresh Ticker ========================
  function updateCountdownBadge() {
    if (!state.autoRefresh) {
      dom.autoRefreshCountdown.textContent = "已暂停";
      dom.autoRefreshCountdown.classList.add("paused");
    } else {
      dom.autoRefreshCountdown.textContent = `${state.countdownSecs}s`;
      dom.autoRefreshCountdown.classList.remove("paused");
    }
  }

  function refreshLiveTimestamps() {
    const now = referenceNowMs();
    document.querySelectorAll("[data-rel-ts]").forEach((el) => {
      const raw = Number(el.dataset.relTs);
      if (Number.isFinite(raw) && raw > 0) {
        el.textContent = formatRelativeAge(raw, now);
      }
    });
  }

  function startSecondTicker() {
    setInterval(() => {
      refreshLiveTimestamps();
      if (state.autoRefresh && !state.isFetchingDashboard) {
        state.countdownSecs -= 1;
        if (state.countdownSecs <= 0) {
          state.countdownSecs = AUTO_REFRESH_SECS;
          fetchDashboard();
        }
        updateCountdownBadge();
      }
    }, 1000);
  }

  // ======================== Instant Floating Tooltip Wiring ========================
  function initFloatingTooltip() {
    document.addEventListener("mouseover", (ev) => {
      const target = ev.target.closest("[data-tip]");
      if (!target) {
        dom.floatingTooltip.hidden = true;
        return;
      }
      const tip = target.getAttribute("data-tip");
      if (!tip) {
        dom.floatingTooltip.hidden = true;
        return;
      }
      dom.floatingTooltip.textContent = tip;
      dom.floatingTooltip.hidden = false;
      positionFloatingTooltip(ev);
    });

    document.addEventListener("mousemove", (ev) => {
      if (!dom.floatingTooltip.hidden) {
        positionFloatingTooltip(ev);
      }
    });

    document.addEventListener("mouseout", (ev) => {
      const target = ev.target.closest("[data-tip]");
      if (target && !target.contains(ev.relatedTarget)) {
        dom.floatingTooltip.hidden = true;
      }
    });
  }

  function positionFloatingTooltip(ev) {
    const pad = 14;
    const w = dom.floatingTooltip.offsetWidth || 220;
    const h = dom.floatingTooltip.offsetHeight || 48;
    let x = ev.clientX + pad;
    let y = ev.clientY + pad;
    if (x + w > window.innerWidth - 8) x = Math.max(8, ev.clientX - w - pad);
    if (y + h > window.innerHeight - 8) y = Math.max(8, ev.clientY - h - pad);
    dom.floatingTooltip.style.left = `${x}px`;
    dom.floatingTooltip.style.top = `${y}px`;
  }

  // ======================== Event Listeners ========================
  function bindEvents() {
    // Top bar refresh controls
    dom.btnRefreshNow.addEventListener("click", () => {
      state.countdownSecs = AUTO_REFRESH_SECS;
      fetchDashboard();
    });
    dom.btnErrorRetry.addEventListener("click", () => {
      fetchDashboard();
    });
    dom.autoRefreshToggle.addEventListener("change", () => {
      state.autoRefresh = dom.autoRefreshToggle.checked;
      if (state.autoRefresh) state.countdownSecs = AUTO_REFRESH_SECS;
      updateCountdownBadge();
    });

    // Clicking collector card toggles quick (exchange, pool) table filter
    dom.collectorGrid.addEventListener("click", (ev) => {
      const card = ev.target.closest(".collector-card");
      if (!card) return;
      const ex = card.dataset.exchange;
      const pool = card.dataset.pool;
      if (!ex || !pool) return;

      if (isCardActiveFilter(ex, pool)) {
        state.filters.exchange = "all";
        state.filters.pool = "all";
      } else {
        state.filters.exchange = ex;
        state.filters.pool = poolKey(ex, pool);
      }
      state.pagination.page = 1;
      syncPillActive(dom.filterExchangePills, "exchange", state.filters.exchange);
      dom.filterPool.value = state.filters.pool;
      renderHeaderAndCollectors();
      applyFiltersAndSort();
    });

    // Anomaly window tabs
    dom.anomalyWindowTabs.addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-window]");
      if (!btn) return;
      state.anomalyWindow = btn.dataset.window;
      dom.anomalyWindowTabs.querySelectorAll(".seg-btn").forEach((b) => {
        const active = b === btn;
        b.classList.toggle("active", active);
        b.setAttribute("aria-selected", active ? "true" : "false");
      });
      renderAnomalies();
    });

    // Click or Enter on any anomaly item or table row opens Asset History Modal
    document.addEventListener("click", (ev) => {
      const trigger = ev.target.closest("[data-open-asset]");
      if (!trigger) return;
      // Do not hijack drag-to-copy text selection
      const sel = window.getSelection ? window.getSelection().toString() : "";
      if (sel && sel.length > 0) return;
      openHistoryModal(trigger.dataset.openAsset);
    });

    document.addEventListener("keydown", (ev) => {
      if (ev.key === "Escape" && state.modal.open) {
        closeHistoryModal();
        return;
      }
      if ((ev.key === "Enter" || ev.key === " ") && ev.target?.dataset?.openAsset) {
        ev.preventDefault();
        openHistoryModal(ev.target.dataset.openAsset);
      }
    });

    // Table Filter Controls
    dom.filterAsset.addEventListener("input", () => {
      state.filters.asset = dom.filterAsset.value;
      state.pagination.page = 1;
      applyFiltersAndSort();
    });
    dom.btnClearSearch.addEventListener("click", () => {
      state.filters.asset = "";
      dom.filterAsset.value = "";
      state.pagination.page = 1;
      applyFiltersAndSort();
      dom.filterAsset.focus();
    });

    dom.filterExchangePills.addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-exchange]");
      if (!btn) return;
      const nextEx = btn.dataset.exchange;
      state.filters.exchange = nextEx;
      if (
        nextEx !== "all" &&
        state.filters.pool.includes(":") &&
        !state.filters.pool.startsWith(`${nextEx}:`)
      ) {
        state.filters.pool = "all";
        dom.filterPool.value = "all";
      }
      state.pagination.page = 1;
      syncPillActive(dom.filterExchangePills, "exchange", state.filters.exchange);
      renderHeaderAndCollectors();
      applyFiltersAndSort();
    });

    dom.filterPool.addEventListener("change", () => {
      const nextPool = dom.filterPool.value;
      state.filters.pool = nextPool;
      if (nextPool.includes(":")) {
        const [poolEx] = nextPool.split(":");
        if (state.filters.exchange !== "all" && state.filters.exchange !== poolEx) {
          state.filters.exchange = poolEx;
          syncPillActive(dom.filterExchangePills, "exchange", poolEx);
        }
      }
      state.pagination.page = 1;
      renderHeaderAndCollectors();
      applyFiltersAndSort();
    });

    dom.filterStatusPills.addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-status]");
      if (!btn) return;
      state.filters.status = btn.dataset.status;
      state.pagination.page = 1;
      syncPillActive(dom.filterStatusPills, "status", state.filters.status);
      applyFiltersAndSort();
    });

    dom.filterDeltaTabs.addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-delta]");
      if (!btn) return;
      state.filters.deltaWindow = btn.dataset.delta;
      dom.filterDeltaTabs.querySelectorAll(".seg-btn").forEach((b) => {
        b.classList.toggle("active", b === btn);
      });
      document.querySelectorAll(".js-delta-col-label").forEach((el) => {
        el.textContent = state.filters.deltaWindow;
      });
      applyFiltersAndSort();
    });

    dom.btnResetFilters.addEventListener("click", resetFilters);

    // Table Sort Headers
    dom.overviewThead.addEventListener("click", (ev) => {
      const th = ev.target.closest("th.sortable");
      if (!th) return;
      const key = th.dataset.sort;
      if (!key) return;
      if (state.sort.key === key) {
        state.sort.dir = state.sort.dir === "asc" ? "desc" : "asc";
      } else {
        state.sort.key = key;
        state.sort.dir = key === "asset" || key === "pool" ? "asc" : "desc";
      }
      state.pagination.page = 1;
      applyFiltersAndSort();
    });

    // Pagination
    dom.pageSizeSelect.addEventListener("change", () => {
      state.pagination.pageSize = Number(dom.pageSizeSelect.value) || 100;
      state.pagination.page = 1;
      renderTablePage();
    });
    dom.btnPageFirst.addEventListener("click", () => {
      state.pagination.page = 1;
      renderTablePage();
    });
    dom.btnPagePrev.addEventListener("click", () => {
      state.pagination.page = Math.max(1, state.pagination.page - 1);
      renderTablePage();
    });
    dom.btnPageNext.addEventListener("click", () => {
      state.pagination.page += 1;
      renderTablePage();
    });
    dom.btnPageLast.addEventListener("click", () => {
      const totalPages = Math.max(
        1,
        Math.ceil(state.filteredRows.length / state.pagination.pageSize)
      );
      state.pagination.page = totalPages;
      renderTablePage();
    });

    // Modal Controls
    dom.btnModalClose.addEventListener("click", closeHistoryModal);
    dom.historyModal.addEventListener("click", (ev) => {
      if (ev.target === dom.historyModal) closeHistoryModal();
    });
    dom.btnModalRefresh.addEventListener("click", fetchAssetHistory);

    dom.historyRangeTabs.addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-range]");
      if (!btn) return;
      state.modal.range = btn.dataset.range;
      dom.historyRangeTabs.querySelectorAll(".seg-btn").forEach((b) => {
        b.classList.toggle("active", b === btn);
      });
      fetchAssetHistory();
    });

    dom.historyUnitTabs.addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-unit]");
      if (!btn) return;
      state.modal.unit = btn.dataset.unit;
      dom.historyUnitTabs.querySelectorAll(".seg-btn").forEach((b) => {
        b.classList.toggle("active", b === btn);
      });
      drawBothHistoryCharts();
    });

    dom.historyLegend.addEventListener("click", (ev) => {
      const chip = ev.target.closest("button[data-series-key]");
      if (!chip) return;
      const key = chip.dataset.seriesKey;
      if (state.modal.hiddenSeries.has(key)) {
        state.modal.hiddenSeries.delete(key);
      } else {
        state.modal.hiddenSeries.add(key);
      }
      renderHistoryLegend();
      drawBothHistoryCharts();
    });

    dom.btnLegendAll.addEventListener("click", () => {
      state.modal.hiddenSeries.clear();
      renderHistoryLegend();
      drawBothHistoryCharts();
    });

    // Dual Canvas Shared Crosshair
    [dom.chartInventory, dom.chartApr].forEach((canvas) => {
      canvas.addEventListener("mousemove", (ev) => handleCanvasPointerMove(ev, canvas));
      canvas.addEventListener("mouseleave", handleCanvasPointerLeave);
    });

    window.addEventListener("resize", () => {
      if (state.modal.open) {
        drawBothHistoryCharts();
      }
    });

    if (typeof ResizeObserver !== "undefined") {
      const ro = new ResizeObserver(() => {
        if (state.modal.open) {
          drawBothHistoryCharts();
        }
      });
      ro.observe(dom.chartsStack);
    }
  }

  // ======================== Bootstrap ========================
  function init() {
    bindEvents();
    initFloatingTooltip();
    updateCountdownBadge();
    startSecondTicker();
    fetchDashboard();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
