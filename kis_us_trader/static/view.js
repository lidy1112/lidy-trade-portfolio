const $ = (id) => document.getElementById(id);
    const escapeHtml = (value) => String(value ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#039;");
    const UI_STATE_KEY = "lidy-us-trader-ui-state-v3";
    const savedUiState = readSavedUiState();
    const TARGETS = [
      {symbol: "NVDA", exchange: "NAS"},
      {symbol: "AAPL", exchange: "NAS"},
      {symbol: "GOOGL", exchange: "NAS"},
      {symbol: "MSFT", exchange: "NAS"},
      {symbol: "AMZN", exchange: "NAS"},
      {symbol: "META", exchange: "NAS"},
      {symbol: "AVGO", exchange: "NAS"},
      {symbol: "TSLA", exchange: "NAS"},
      {symbol: "TSM", exchange: "NYS"},
      {symbol: "BRK.B", exchange: "NYS"}
    ];
    const KR_TARGETS = [
      {symbol: "005930.KS", exchange: "YAHOO", name: "삼성전자"},
      {symbol: "000660.KS", exchange: "YAHOO", name: "SK하이닉스"},
      {symbol: "091160.KS", exchange: "YAHOO", name: "KODEX 반도체"},
      {symbol: "091230.KS", exchange: "YAHOO", name: "TIGER 반도체"}
    ];
    let timer = null;
    let systemStatusTimer = null;
    let liveUsTimer = null;
    let liveKrTimer = null;
    let monitorState = "idle";
    const chartSeries = new Map();
    let activeChartSymbol = "";
    let chartMode = ["tick", "minute", "day"].includes(savedUiState.chartMode) ? savedUiState.chartMode : "minute";
    let hoverIndex = null;
    let selectedSymbol = savedUiState.selectedSymbol || "005930.KS";
    let selectedExchange = savedUiState.selectedExchange || "KIWOOM";
    let lastChartLoad = 0;
    let paperPositionsState = [];
    let paperAccountsState = [];
    let paperReturnPoints = [];
    let paperReturnSymbols = [];
    let paperReturnMode = ["minute", "day"].includes(savedUiState.paperReturnMode) ? savedUiState.paperReturnMode : "minute";
    let selectedPaperAccount = savedUiState.selectedPaperAccount || "";
    let selectedReturnSymbol = savedUiState.selectedReturnSymbol || "";
    let priceScrollManualUntil = 0;
    let returnScrollManualUntil = 0;
    let latestRealtimeTicks = [];
    const miniChartCache = new Map();
    const miniChartLoading = new Set();
    let activePositionTooltipKey = "";
    const symbolNames = new Map();
    const tradeCalendarStates = new Map();

    function marketMatchesSymbol(symbol, market = selectedMarket) {
      const isKoreaSymbol = /\.K[QS]$/i.test(String(symbol || "").trim());
      return market === "KR" ? isKoreaSymbol : !isKoreaSymbol;
    }

    function symbolLabel(symbol, name = "") {
      const resolvedName = name || symbolNames.get(symbol) || "";
      if (selectedMarket === "KR") {
        return `<strong>${resolvedName || symbol}</strong>`;
      }
      return `<strong>${symbol}</strong>${resolvedName ? `<span class="symbol-name">${resolvedName}</span>` : ""}`;
    }

    function symbolDisplayText(symbol, name = "") {
      const resolvedName = name || symbolNames.get(symbol) || "";
      return selectedMarket === "KR" ? (resolvedName || symbol) : symbol;
    }

    function paperSymbolName(row) {
      const symbol = String(row?.symbol || "").trim();
      const supplied = String(row?.name || "").trim();
      // Kiwoom sometimes sends the ticker as the security name.  Treat that
      // as missing so a cached instrument name can still be displayed.
      if (supplied && supplied.toUpperCase() !== symbol.toUpperCase()) return supplied;
      const comparable = symbol.toUpperCase().replace(/\.(KS|KQ)$/, "").replace(/^A(?=[0-9A-Z]{6}$)/, "");
      return symbolNames.get(symbol) || symbolNames.get(comparable) || supplied || "";
    }

    function paperSymbolText(row) {
      return symbolDisplayText(row.symbol, paperSymbolName(row));
    }

    function formatQuantity(value, _digits = 0) {
      const quantity = Number(value || 0);
      if (!Number.isFinite(quantity)) return "-";
      // Kiwoom stock orders are whole-share orders.  Keep any fractional
      // allocation in the ledger for accounting, but never present it as an
      // orderable quantity in the trading UI.
      return Math.trunc(quantity).toLocaleString(selectedMarket === "KR" ? "ko-KR" : "en-US");
    }

    function marketLocale() {
      return selectedMarket === "KR" ? "ko-KR" : "en-US";
    }

    function marketTimeZone() {
      return selectedMarket === "KR" ? "Asia/Seoul" : "America/New_York";
    }

    function formatMarketDateTime(value, timeOnly = false) {
      const date = new Date(value);
      if (Number.isNaN(date.getTime())) return "-";
      const options = timeOnly
        ? {timeZone: marketTimeZone(), hour: "2-digit", minute: "2-digit", second: "2-digit"}
        : {timeZone: marketTimeZone(), year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit"};
      return new Intl.DateTimeFormat(marketLocale(), options).format(date);
    }

    function marketDateValue(market = selectedMarket) {
      const timeZone = market === "KR" ? "Asia/Seoul" : "America/New_York";
      const parts = new Intl.DateTimeFormat("en-US", {
        timeZone, year: "numeric", month: "2-digit", day: "2-digit"
      }).formatToParts(new Date());
      const values = Object.fromEntries(
        parts.filter((part) => part.type !== "literal").map((part) => [part.type, part.value])
      );
      return `${values.year}-${values.month}-${values.day}`;
    }

    function padCalendarPart(value) {
      return String(value).padStart(2, "0");
    }

    function calendarMonthKey(year, monthIndex) {
      return `${year}-${padCalendarPart(monthIndex + 1)}`;
    }

    function normalizeCalendarMonth(value, fallback) {
      const candidate = String(value || "");
      if (/^\d{4}-\d{2}-\d{2}$/.test(candidate)) return candidate.slice(0, 7);
      if (/^\d{4}-\d{2}$/.test(candidate)) return candidate;
      return String(fallback || "").slice(0, 7);
    }

    function closeTradeCalendars(exceptId = "") {
      tradeCalendarStates.forEach((state, id) => {
        if (id === exceptId) return;
        state.popover.hidden = true;
        state.toggle.setAttribute("aria-expanded", "false");
      });
    }

    function selectTradeCalendarDate(id, value) {
      const state = tradeCalendarStates.get(id);
      if (!state || !state.available.has(value) || value > state.today) return;
      state.input.value = value;
      state.input.dataset.previousDate = value;
      state.month = value.slice(0, 7);
      closeTradeCalendars();
      const status = $(state.stateId);
      if (status) status.textContent = value === state.today ? "오늘" : "조회 중";
      if (typeof state.onSelect === "function") {
        Promise.resolve(state.onSelect(value)).catch((error) => {
          console.error("trade date load failed", error);
          if (status) status.textContent = "조회 실패";
        });
      }
    }

    function renderTradeCalendar(id) {
      const state = tradeCalendarStates.get(id);
      if (!state) return;
      const todayMonth = state.today.slice(0, 7);
      state.month = normalizeCalendarMonth(state.month, state.today);
      const monthDate = new Date(`${state.month}-01T00:00:00Z`);
      if (Number.isNaN(monthDate.getTime())) {
        state.month = todayMonth;
        return renderTradeCalendar(id);
      }
      const year = monthDate.getUTCFullYear();
      const monthIndex = monthDate.getUTCMonth();
      const firstWeekday = new Date(Date.UTC(year, monthIndex, 1)).getUTCDay();
      const dayCount = new Date(Date.UTC(year, monthIndex + 1, 0)).getUTCDate();
      const locale = state.market === "KR" ? "ko-KR" : "en-US";
      const monthTitle = new Intl.DateTimeFormat(locale, {
        year: "numeric", month: "long", timeZone: "UTC"
      }).format(monthDate);
      const weekdays = state.market === "KR"
        ? ["일", "월", "화", "수", "목", "금", "토"]
        : ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
      const cells = [];
      for (let index = 0; index < firstWeekday; index += 1) {
        cells.push('<span class="trade-calendar-empty" aria-hidden="true"></span>');
      }
      for (let day = 1; day <= dayCount; day += 1) {
        const value = `${calendarMonthKey(year, monthIndex)}-${padCalendarPart(day)}`;
        const enabled = state.available.has(value) && value <= state.today;
        const selected = state.input.value === value;
        const classes = ["trade-calendar-day"];
        if (selected) classes.push("selected");
        if (value === state.today) classes.push("today");
        cells.push(`<button type="button" class="${classes.join(" ")}" data-calendar-date="${value}"${enabled ? "" : " disabled"} title="${enabled ? "거래내역 조회" : "거래내역 없음"} aria-label="${value}${enabled ? " 거래내역 조회" : " 거래내역 없음"}">${day}</button>`);
      }
      state.popover.innerHTML = `
        <div class="trade-calendar-header">
          <button type="button" class="trade-calendar-nav" data-calendar-prev aria-label="이전 달">‹</button>
          <strong class="trade-calendar-title">${escapeHtml(monthTitle)}</strong>
          <button type="button" class="trade-calendar-nav" data-calendar-next aria-label="다음 달">›</button>
        </div>
        <div class="trade-calendar-weekdays">${weekdays.map((day) => `<span class="trade-calendar-weekday">${day}</span>`).join("")}</div>
        <div class="trade-calendar-grid">${cells.join("")}</div>
        <p class="trade-calendar-hint">거래내역이 있는 날짜만 선택할 수 있습니다.</p>`;

      const previous = state.popover.querySelector("[data-calendar-prev]");
      const next = state.popover.querySelector("[data-calendar-next]");
      const currentMonth = calendarMonthKey(year, monthIndex);
      previous.disabled = false;
      next.disabled = currentMonth >= todayMonth;
      previous.addEventListener("click", () => {
        state.month = calendarMonthKey(monthIndex === 0 ? year - 1 : year, monthIndex === 0 ? 11 : monthIndex - 1);
        renderTradeCalendar(id);
      });
      next.addEventListener("click", () => {
        if (next.disabled) return;
        state.month = calendarMonthKey(monthIndex === 11 ? year + 1 : year, monthIndex === 11 ? 0 : monthIndex + 1);
        renderTradeCalendar(id);
      });
      state.popover.querySelectorAll("[data-calendar-date]").forEach((button) => {
        button.addEventListener("click", () => selectTradeCalendarDate(id, button.dataset.calendarDate));
      });
    }

    function toggleTradeCalendar(id) {
      const state = tradeCalendarStates.get(id);
      if (!state) return;
      const opening = state.popover.hidden;
      closeTradeCalendars(opening ? id : "");
      if (!opening) return;
      renderTradeCalendar(id);
      state.popover.hidden = false;
      state.toggle.setAttribute("aria-expanded", "true");
    }

    function ensureTradeCalendarInput(id) {
      const input = $(id);
      if (!input) return null;
      const existing = tradeCalendarStates.get(id);
      if (existing) return existing;
      input.type = "text";
      input.readOnly = true;
      input.inputMode = "none";
      input.autocomplete = "off";
      input.classList.add("trade-date-input");
      input.setAttribute("role", "combobox");
      input.setAttribute("aria-haspopup", "dialog");
      const toggle = document.createElement("button");
      toggle.type = "button";
      toggle.className = "calendar-toggle";
      toggle.setAttribute("aria-label", "달력 열기");
      toggle.setAttribute("aria-expanded", "false");
      toggle.textContent = "📅";
      const popover = document.createElement("div");
      popover.className = "trade-calendar";
      popover.hidden = true;
      popover.setAttribute("role", "dialog");
      popover.setAttribute("aria-label", "거래내역 날짜 선택");
      input.insertAdjacentElement("afterend", toggle);
      toggle.insertAdjacentElement("afterend", popover);
      const state = {input, toggle, popover, month: "", available: new Set(), today: "", market: "", stateId: "", onSelect: null};
      tradeCalendarStates.set(id, state);
      input.addEventListener("click", (event) => {
        event.preventDefault();
        event.stopPropagation();
        toggleTradeCalendar(id);
      });
      input.addEventListener("keydown", (event) => {
        if (event.key === "Enter" || event.key === " ") {
          event.preventDefault();
          toggleTradeCalendar(id);
        } else if (event.key === "Escape") {
          closeTradeCalendars();
        }
      });
      toggle.addEventListener("click", (event) => {
        event.preventDefault();
        event.stopPropagation();
        toggleTradeCalendar(id);
      });
      popover.addEventListener("click", (event) => event.stopPropagation());
      if (!document.documentElement.dataset.tradeCalendarBound) {
        document.addEventListener("click", () => closeTradeCalendars());
        document.addEventListener("keydown", (event) => {
          if (event.key === "Escape") closeTradeCalendars();
        });
        document.documentElement.dataset.tradeCalendarBound = "1";
      }
      return state;
    }

    function configureTradeDateInput(id, stateId, selected, dates, onSelect, market = selectedMarket) {
      const calendar = ensureTradeCalendarInput(id);
      if (!calendar) return;
      const input = calendar.input;
      const today = marketDateValue(market);
      const available = new Set((dates || []).map((value) => String(value).slice(0, 10)).filter((value) => /^\d{4}-\d{2}-\d{2}$/.test(value)));
      input.value = selected || today;
      input.dataset.previousDate = input.value;
      input.dataset.availableDates = JSON.stringify([...available]);
      calendar.today = today;
      calendar.available = available;
      calendar.market = market;
      calendar.stateId = stateId;
      calendar.onSelect = onSelect;
      calendar.month = normalizeCalendarMonth(input.value, today);
      const status = $(stateId);
      if (status) status.textContent = available.size ? `${available.size} 거래일` : "거래일 없음";
      renderTradeCalendar(id);
    }

    function compactTradeDate(value) {
      return String(value || "").replaceAll("-", "");
    }

    function initializeTradeDateDefaults() {
      paperTradeDate = paperTradeDate || marketDateValue(selectedMarket);
      kisTradeDate = kisTradeDate || marketDateValue("KR");
      kisUsTradeDate = kisUsTradeDate || marketDateValue("US");
      liveUsTradeDate = liveUsTradeDate || marketDateValue("US");
      liveKrTradeDate = liveKrTradeDate || marketDateValue("KR");
      [["paperTradeDate", paperTradeDate], ["kisTradeDate", kisTradeDate], ["kisUsTradeDate", kisUsTradeDate], ["liveUsTradeDate", liveUsTradeDate], ["liveKrTradeDate", liveKrTradeDate]].forEach(([id, value]) => {
        const calendar = ensureTradeCalendarInput(id);
        if (calendar) {
          calendar.input.value = value;
          calendar.input.dataset.previousDate = value;
          calendar.month = normalizeCalendarMonth(value, value);
        }
      });
    }

    function formatMarketPrice(value, showCurrency = true) {
      const price = Math.abs(Number(value));
      if (!Number.isFinite(price)) return "-";
      if (selectedMarket === "KR") {
        const number = Math.round(price).toLocaleString("ko-KR", {maximumFractionDigits: 0});
        return showCurrency ? `₩${number}` : number;
      }
      return formatUsdPrice(price, showCurrency);
    }

    function formatUsdPrice(value, showCurrency = true) {
      const price = Math.abs(Number(value));
      if (!Number.isFinite(price)) return "-";
      // Keep precision for low-priced US stocks/ETFs so entry and exit
      // bases are not hidden by a two-decimal display.
      const lowPrice = price > 0 && price < 10;
      const digits = lowPrice ? 4 : 2;
      const number = price.toLocaleString("en-US", {minimumFractionDigits: digits, maximumFractionDigits: digits});
      return showCurrency ? `$${number}` : number;
    }
    let authState = {authenticated: false, needs_signup: false, user: null, pages: {}, actions: {}};
    let authMode = "login";
    const routeLiveUs = window.location.pathname === "/live/us";
    const routeLiveKr = window.location.pathname === "/live/kr";
    const routeMarket = window.location.pathname === "/trade/kr" ? "KR" : window.location.pathname === "/trade/us" ? "US" : "";
    let selectedMarket = routeMarket || (["US", "KR"].includes(savedUiState.selectedMarket) ? savedUiState.selectedMarket : "KR");
    let activeMainTab = ["portal", "trading-us", "trading-kr", "trading", "live-us", "live-kr", "kis", "kis-us", "account", "admin"].includes(savedUiState.activeMainTab) ? savedUiState.activeMainTab : "portal";
    if (activeMainTab === "trading") activeMainTab = selectedMarket === "KR" ? "trading-kr" : "trading-us";
    if (routeMarket) activeMainTab = routeMarket === "KR" ? "trading-kr" : "trading-us";
    if (routeLiveUs) activeMainTab = "live-us";
    if (routeLiveKr) activeMainTab = "live-kr";
    let paperTradeDate = savedUiState.paperTradeDate || "";
    let kisTradeDate = savedUiState.kisTradeDate || "";
    let kisUsTradeDate = savedUiState.kisUsTradeDate || "";
    let liveUsTradeDate = savedUiState.liveUsTradeDate || "";
    let liveKrTradeDate = savedUiState.liveKrTradeDate || "";
    let portalState = null;
    let latestPaperState = null;
    let latestSystemServices = [];
    const previousStrategyFingerprints = new Map();
    let previousTradeKeys = null;
    let previousPositionFingerprints = null;
    let paperChanges = {strategies: new Set(), trades: new Set(), positions: new Set()};
    let persistUiTimer = null;
    let uiScrollRestorePending = true;

    function isTradingTab(tab = activeMainTab) {
      return tab === "trading-us" || tab === "trading-kr" || tab === "trading";
    }

    function marketForTradingTab(tab = activeMainTab) {
      return tab === "trading-kr" ? "KR" : "US";
    }

    function marketRoute(market) {
      return market === "KR" ? "/trade/kr" : "/trade/us";
    }

    function syncMarketRoute(market, replace = false) {
      const target = marketRoute(market);
      if (window.location.pathname === target) return;
      const method = replace ? "replaceState" : "pushState";
      window.history[method]({market}, "", target);
    }

    function readSavedUiState() {
      try {
        return JSON.parse(sessionStorage.getItem(UI_STATE_KEY) || "{}") || {};
      } catch (_err) {
        return {};
      }
    }

    function scrollState(element) {
      if (!element) return null;
      const maxLeft = Math.max(0, element.scrollWidth - element.clientWidth);
      const maxTop = Math.max(0, element.scrollHeight - element.clientHeight);
      return {
        left: element.scrollLeft,
        top: element.scrollTop,
        leftRatio: maxLeft ? element.scrollLeft / maxLeft : 0,
        topRatio: maxTop ? element.scrollTop / maxTop : 0
      };
    }

    function persistUiState() {
      if (persistUiTimer) clearTimeout(persistUiTimer);
      persistUiTimer = null;
      const pageMax = Math.max(0, document.documentElement.scrollHeight - window.innerHeight);
      const state = {
        activeMainTab,
        chartMode,
        paperReturnMode,
        selectedPaperAccount,
        selectedReturnSymbol,
        selectedSymbol,
        selectedExchange,
        selectedMarket,
        paperTradeDate,
        kisTradeDate,
        kisUsTradeDate,
        liveUsTradeDate,
        liveKrTradeDate,
        pageScroll: {top: window.scrollY, topRatio: pageMax ? window.scrollY / pageMax : 0},
        scrolls: {
          priceChartScroll: scrollState($("priceChartScroll")),
          paperReturnScroll: scrollState($("paperReturnScroll")),
          paperTradesScroll: scrollState($("paperTradesScroll"))
        }
      };
      try {
        sessionStorage.setItem(UI_STATE_KEY, JSON.stringify(state));
      } catch (_err) {
      }
    }

    function schedulePersistUiState() {
      if (persistUiTimer) clearTimeout(persistUiTimer);
      persistUiTimer = setTimeout(persistUiState, 120);
    }

    function restoreElementScroll(id, state) {
      const element = $(id);
      if (!element || !state) return;
      const maxLeft = Math.max(0, element.scrollWidth - element.clientWidth);
      const maxTop = Math.max(0, element.scrollHeight - element.clientHeight);
      element.scrollLeft = maxLeft ? Math.min(maxLeft, maxLeft * Number(state.leftRatio || 0)) : Number(state.left || 0);
      element.scrollTop = maxTop ? Math.min(maxTop, maxTop * Number(state.topRatio || 0)) : Number(state.top || 0);
    }

    function restoreUiScrolls() {
      if (!uiScrollRestorePending) return;
      uiScrollRestorePending = false;
      requestAnimationFrame(() => requestAnimationFrame(() => {
        const pageMax = Math.max(0, document.documentElement.scrollHeight - window.innerHeight);
        const page = savedUiState.pageScroll || {};
        window.scrollTo(0, pageMax ? pageMax * Number(page.topRatio || 0) : Number(page.top || 0));
        const scrolls = savedUiState.scrolls || {};
        restoreElementScroll("priceChartScroll", scrolls.priceChartScroll);
        restoreElementScroll("paperReturnScroll", scrolls.paperReturnScroll);
        restoreElementScroll("paperTradesScroll", scrolls.paperTradesScroll);
        if (scrolls.priceChartScroll) priceScrollManualUntil = Date.now() + 60000;
        if (scrolls.paperReturnScroll) returnScrollManualUntil = Date.now() + 60000;
      }));
    }

    function applySavedControlState() {
      document.querySelectorAll("[data-chart-mode]").forEach((button) => {
        button.classList.toggle("active", button.dataset.chartMode === chartMode);
      });
      document.querySelectorAll("[data-return-mode]").forEach((button) => {
        button.classList.toggle("active", button.dataset.returnMode === paperReturnMode);
      });
      document.querySelectorAll("[data-market]").forEach((button) => {
        button.classList.toggle("active", button.dataset.market === selectedMarket);
      });
      document.querySelectorAll("[data-us-only]").forEach((node) => {
        node.style.display = selectedMarket === "US" ? "" : "none";
      });
      document.querySelectorAll("[data-kr-only]").forEach((node) => {
        node.style.display = selectedMarket === "KR" ? "" : "none";
      });
      if ($("marketUniverse")) {
        $("marketUniverse").textContent = selectedMarket === "KR" ? "KR · 상승률 상위 30 + 단일종목 ETF" : "US · S&P 500 + 단일종목 레버리지·인버스 ETF";
      }
      if ($("marketIntelligenceTitle")) {
        $("marketIntelligenceTitle").textContent = selectedMarket === "KR" ? "전일 미국장·뉴스·OpenDART 전략" : "시장 뉴스·장전 전략";
      }
    }

    async function setMarket(market) {
      if (!["US", "KR"].includes(market) || market === selectedMarket) return;
      const requestedMarket = market;
      selectedMarket = market;
      applyPermissions();
      selectedPaperAccount = "";
      selectedReturnSymbol = "";
      paperTradeDate = marketDateValue(market);
      selectedSymbol = "";
      selectedExchange = "YAHOO";
      $("detailSymbol").value = "";
      activeChartSymbol = "";
      latestRealtimeTicks = [];
      paperPositionsState = [];
      paperAccountsState = [];
      paperReturnPoints = [];
      paperReturnSymbols = [];
      latestPaperState = null;
      chartSeries.clear();
      lastChartLoad = 0;
      applySavedControlState();
      await refreshMarketIntelligence();
      persistUiState();
      setMonitor("running", `${requestedMarket} switching`);
      show({market: requestedMarket, status: "switching"}, "Market");
      renderRealtimeRows([]);
      $("paperState").textContent = "Loading market account";
      $("strategyTabs").innerHTML = "";
      $("strategyControl").hidden = true;
      $("paperEquity").textContent = "-";
      $("paperCash").textContent = "-";
      $("paperSettlementPending").textContent = "-";
      $("paperPositionValue").textContent = "-";
      $("paperRealizedPnl").textContent = "-";
      $("paperUnrealizedPnl").textContent = "-";
      $("paperPnl").textContent = "-";
      $("paperRealizedPnl").className = "";
      $("paperUnrealizedPnl").className = "";
      $("paperPnl").className = "";
      $("paperPositions").innerHTML = `<tr><td colspan="9" class="muted">Loading</td></tr>`;
      $("paperTrades").innerHTML = "";
      $("paperReturnState").textContent = "Waiting";
      $("paperReturnTabs").innerHTML = "";
      drawChart();
      drawPaperReturnChart();
      await refreshTradingDashboard();
    }

    function show(data, state = "OK") {
      $("resultState").textContent = state;
      $("output").textContent = JSON.stringify(data, null, 2);
    }

    function showKis(data, state = "OK") {
      $("kisResultState").textContent = state;
      $("kisOutput").textContent = JSON.stringify(data, null, 2);
    }

    async function refreshKisDomestic() {
      try {
        const data = await api("/api/kis/domestic/status");
        $("kisApiState").textContent = `${data.environment} · ${data.credentials_ready ? "credentials ready" : "credentials missing"}`;
        $("kisApiState").className = data.environment === "live" && data.live_trading_enabled ? "danger-text" : "muted";
        const tick = data.latest_websocket_tick;
        $("kisStatusGrid").innerHTML = [
          metric("환경", data.environment || "-", data.environment === "live" ? "danger-text" : ""),
          metric("계좌", data.account || "-"),
          metric("실전 주문", data.live_trading_enabled ? "UNLOCKED" : "LOCKED", data.live_trading_enabled ? "danger-text" : "ok"),
          metric("WebSocket", tick ? `${tick.symbol} · ${formatMoney(tick.price, "KRW")}` : "No KIS tick")
        ].join("");
        configureTradeDateInput("kisTradeDate", "kisTradeDateState", kisTradeDate || marketDateValue("KR"), data.trade_dates || [], async (value) => { kisTradeDate = value; persistUiState(); await loadKisLedger(false); await loadKisExecutions(); }, "KR");
        showKis(data, "Status");
        await loadKisLedger(false);
        await loadKisStrategyLedger("KR", false);
      } catch (err) {
        $("kisApiState").textContent = err.error || "Status error";
        showKis(err, "Status error");
      }
    }

    async function loadKisQuote() {
      try {
        const symbol = $("kisQuoteSymbol").value.trim();
        const market = $("kisMarketDivision").value;
        const data = await api(`/api/kis/domestic/quote?symbol=${encodeURIComponent(symbol)}&market_division=${market}`);
        $("kisQuoteState").textContent = `${symbolNames.get(data.symbol) || data.symbol} · ${formatMoney(data.price, "KRW")}`;
        $("kisQuoteSummary").innerHTML = [metric("종목", data.symbol), metric("현재가", formatMoney(data.price, "KRW")), metric("시장", data.exchange)].join("");
        showKis(data, "Quote");
      } catch (err) { $("kisQuoteState").textContent = err.error || "Quote error"; showKis(err, "Quote error"); }
    }

    async function loadKisChart() {
      try {
        const symbol = $("kisQuoteSymbol").value.trim();
        const market = $("kisMarketDivision").value;
        const data = await api(`/api/kis/domestic/chart?symbol=${encodeURIComponent(symbol)}&market_division=${market}`);
        const points = data.points || [];
        $("kisChartRows").innerHTML = points.slice().reverse().map((row) => `<tr><td>${new Date(row.time).toLocaleTimeString()}</td><td>${formatMoney(row.open, "KRW")}</td><td>${formatMoney(row.high, "KRW")}</td><td>${formatMoney(row.low, "KRW")}</td><td>${formatMoney(row.close, "KRW")}</td><td>${formatVolume(row.volume)}</td></tr>`).join("") || `<tr><td colspan="6" class="muted">분봉 없음</td></tr>`;
        $("kisQuoteState").textContent = `${symbolNames.get(data.symbol) || data.symbol} · ${points.length} bars`;
        showKis(data, "Minute chart");
      } catch (err) { $("kisQuoteState").textContent = err.error || "Chart error"; showKis(err, "Chart error"); }
    }

    async function loadKisBalance() {
      try {
        const data = await api("/api/kis/domestic/balance");
        const rows = data.output1 || [];
        const summary = Array.isArray(data.output2) ? (data.output2[0] || {}) : (data.output2 || {});
      $("kisBalanceRows").innerHTML = rows.map((row) => `<tr><td>${row.pdno || row.prdt_no || "-"}</td><td>${row.prdt_name || "-"}</td><td>${formatQuantity(row.hldg_qty || 0)}</td><td>${formatMoney(row.pchs_avg_pric, "KRW")}</td><td>${formatMoney(row.prpr, "KRW")}</td><td>${formatSignedMoney(row.evlu_pfls_amt || 0, "KRW")}</td></tr>`).join("") || `<tr><td colspan="6" class="muted">보유종목 없음</td></tr>`;
        $("kisBalanceSummary").innerHTML = [metric("예수금", formatMoney(summary.dnca_tot_amt, "KRW")), metric("평가금", formatMoney(summary.tot_evlu_amt, "KRW")), metric("보유종목", rows.length)].join("");
        $("kisBalanceState").textContent = `${rows.length} positions`;
        showKis(data, "Balance");
      } catch (err) { $("kisBalanceState").textContent = err.error || "Balance error"; showKis(err, "Balance error"); }
    }

    async function loadKisBuyable() {
      try {
        const symbol = $("kisBuyableSymbol").value.trim();
        const price = $("kisBuyablePrice").value;
        const data = await api(`/api/kis/domestic/buyable?symbol=${encodeURIComponent(symbol)}&price=${encodeURIComponent(price)}`);
        const row = data.output || {};
        $("kisBalanceSummary").innerHTML = [metric("미수없는 가능수량", formatQuantity(row.nrcvb_buy_qty || 0)), metric("미수없는 가능금액", formatMoney(row.nrcvb_buy_amt, "KRW")), metric("최대 가능수량", formatQuantity(row.max_buy_qty || 0))].join("");
        $("kisBalanceState").textContent = `${symbolNames.get(symbol) || symbol} buyable`;
        showKis(data, "Buyable");
      } catch (err) { $("kisBalanceState").textContent = err.error || "Buyable error"; showKis(err, "Buyable error"); }
    }

    async function submitKisOrder() {
      const execute = $("kisOrderExecute").checked;
      if (execute && !confirm("KIS API로 주문 요청을 전송하시겠습니까?")) return;
      const body = {idempotency_key: crypto.randomUUID ? crypto.randomUUID() : `${Date.now()}-${Math.random()}`, strategy: $("kisOrderStrategy").value.trim(), side: $("kisOrderSide").value, symbol: $("kisOrderSymbol").value.trim(), quantity: Number($("kisOrderQty").value), price: $("kisOrderPrice").value, order_type: $("kisOrderType").value, exchange: $("kisOrderExchange").value, execute};
      try {
        const data = await api("/api/kis/domestic/order", {method: "POST", body: JSON.stringify(body)});
        $("kisOrderState").textContent = data.status || "OK";
        const output = data.response?.output || {};
        if (output.ODNO) $("kisCancelOrderNo").value = output.ODNO;
        if (output.KRX_FWDG_ORD_ORGNO) $("kisCancelOrgNo").value = output.KRX_FWDG_ORD_ORGNO;
        showKis(data, execute ? "Order submitted" : "Order dry-run");
        await loadKisLedger(false);
      } catch (err) { $("kisOrderState").textContent = err.error || "Order error"; showKis(err, "Order error"); }
    }

    async function submitKisCancel() {
      const execute = $("kisCancelExecute").checked;
      if (execute && !confirm("KIS API로 정정·취소 요청을 전송하시겠습니까?")) return;
      const body = {order_no: $("kisCancelOrderNo").value.trim(), organization_no: $("kisCancelOrgNo").value.trim(), quantity: Number($("kisCancelQty").value), price: $("kisCancelPrice").value, exchange: $("kisCancelExchange").value, revise: $("kisCancelMode").value === "revise", all_remaining: true, execute};
      try { const data = await api("/api/kis/domestic/cancel", {method: "POST", body: JSON.stringify(body)}); $("kisCancelState").textContent = execute ? "Submitted" : "Dry-run"; showKis(data, "Cancel/revise"); }
      catch (err) { $("kisCancelState").textContent = err.error || "Cancel error"; showKis(err, "Cancel error"); }
    }

    async function loadKisExecutions() {
      try {
        if (!kisTradeDate) kisTradeDate = marketDateValue("KR");
        const data = await api(`/api/kis/domestic/executions?start_date=${compactTradeDate(kisTradeDate)}&end_date=${compactTradeDate(kisTradeDate)}`);
        configureTradeDateInput("kisTradeDate", "kisTradeDateState", kisTradeDate, data.trade_dates || [], async (value) => { kisTradeDate = value; persistUiState(); await loadKisExecutions(); }, "KR");
        renderKisExecutions(data.output1 || []); showKis(data, "KIS executions");
      }
      catch (err) { showKis(err, "Execution error"); }
    }

    function renderKisExecutions(rows) {
      $("kisLedgerRows").innerHTML = rows.map((row) => `<tr><td>${row.ord_dt || ""} ${row.ord_tmd || ""}</td><td>KIS</td><td>${row.ccld_dvsn_name || row.ord_dvsn_name || "-"}</td><td>${row.sll_buy_dvsn_cd === "01" ? "SELL" : "BUY"}</td><td>${row.pdno || "-"}</td><td>${formatQuantity(row.ord_qty || 0)}</td><td>${formatMoney(row.ord_unpr || row.avg_prvs, "KRW")}</td><td>${row.odno || "-"}</td><td>-</td></tr>`).join("") || `<tr><td colspan="9" class="muted">체결내역 없음</td></tr>`;
    }

    async function loadKisLedger(showOutput = true) {
      try {
        if (!kisTradeDate) kisTradeDate = marketDateValue("KR");
        const data = await api(`/api/kis/domestic/ledger?limit=100&date=${encodeURIComponent(kisTradeDate)}`);
        configureTradeDateInput("kisTradeDate", "kisTradeDateState", kisTradeDate, data.trade_dates || [], async (value) => { kisTradeDate = value; persistUiState(); await loadKisLedger(showOutput); }, "KR");
        $("kisLedgerRows").innerHTML = (data.orders || []).map((row) => `<tr><td>${new Date(row.created_at).toLocaleString()}</td><td>${row.environment}</td><td>${row.status}</td><td>${row.side.toUpperCase()}</td><td>${symbolLabel(row.symbol, symbolNames.get(row.symbol) || "")}</td><td>${Math.trunc(Number(row.quantity || 0)).toLocaleString("ko-KR")}</td><td>${formatMoney(row.price, "KRW")}</td><td>${row.order_no || "-"}</td><td>${row.strategy}</td></tr>`).join("") || `<tr><td colspan="9" class="muted">주문 원장 없음</td></tr>`;
        if (showOutput) showKis(data, "Order ledger");
      } catch (err) { if (showOutput) showKis(err, "Ledger error"); }
    }

    function renderLiveStrategyLedger(data, market) {
      const overseas = market === "US";
      const strategyRowsId = overseas ? "kisUsStrategyRows" : "kisStrategyRows";
      const positionRowsId = overseas ? "kisUsStrategyPositionRows" : "kisStrategyPositionRows";
      const stateId = overseas ? "kisUsStrategyLedgerState" : "kisStrategyLedgerState";
      const strategies = data.strategies || [];
      const positions = data.positions || [];
      $(strategyRowsId).innerHTML = strategies.map((row) => {
        const currency = row.currency || (overseas ? "USD" : "KRW");
        const costState = Number(row.estimated_cost_fills || 0) > 0 ? `추정 ${row.estimated_cost_fills}건` : "실제/0";
        const priceState = Number(row.unpriced_positions || 0) > 0 ? ` · 미평가 ${row.unpriced_positions}` : "";
        return `<tr><td>${escapeHtml(row.strategy)}</td><td>${escapeHtml(currency)}</td><td>${formatSignedMoney(row.realized_pnl, currency)}</td><td>${formatSignedMoney(row.unrealized_pnl, currency)}</td><td>${formatSignedMoney(row.total_pnl, currency)}</td><td>${formatMoney(row.fees, currency)}</td><td>${formatMoney(row.taxes, currency)}</td><td>${Number(row.fill_count || 0).toLocaleString("ko-KR")}</td><td>${costState}${priceState}</td></tr>`;
      }).join("") || `<tr><td colspan="9" class="muted">대사된 전략별 실체결이 없습니다.</td></tr>`;
      $(positionRowsId).innerHTML = positions.map((row) => {
        const currency = row.currency || (overseas ? "USD" : "KRW");
        const quantity = Number(row.quantity || 0);
        return `<tr><td>${escapeHtml(row.strategy)}</td><td>${escapeHtml(row.symbol)}</td><td>${escapeHtml(row.exchange || "-")}</td><td>${formatQuantity(quantity)}</td><td>${formatMoney(row.avg_cost, currency)}</td><td>${row.mark_price == null ? "-" : formatMoney(row.mark_price, currency)}</td><td>${row.unrealized_pnl == null ? "-" : formatSignedMoney(row.unrealized_pnl, currency)}</td><td>${formatMoney(row.cost_basis, currency)}</td></tr>`;
      }).join("") || `<tr><td colspan="8" class="muted">전략별 보유 포지션이 없습니다.</td></tr>`;
      const unmatched = data.accounting?.unmatched_external_orders_are_excluded ? " · 외부주문 제외" : "";
      $(stateId).textContent = `${strategies.length}개 전략 · ${positions.length}개 포지션${unmatched}`;
    }

    async function loadKisStrategyLedger(market, showOutput = true) {
      const overseas = market === "US";
      try {
        const data = await api(`/api/kis/strategy-ledger?market=${market}&limit=200`);
        renderLiveStrategyLedger(data, market);
        if (showOutput) (overseas ? showKisUs : showKis)(data, "Strategy ledger");
        return data;
      } catch (err) {
        $(overseas ? "kisUsStrategyLedgerState" : "kisStrategyLedgerState").textContent = err.error || "원장 조회 오류";
        if (showOutput) (overseas ? showKisUs : showKis)(err, "Strategy ledger error");
        return null;
      }
    }

    async function reconcileKisExecutions(market) {
      const overseas = market === "US";
      const stateId = overseas ? "kisUsStrategyLedgerState" : "kisStrategyLedgerState";
      $(stateId).textContent = "KIS 체결 대사 중";
      try {
        const data = await api("/api/kis/reconcile", {method: "POST", body: JSON.stringify({market})});
        renderLiveStrategyLedger(data.ledger || {}, market);
        const status = `신규 ${data.inserted || 0} · 중복 ${data.duplicates || 0} · 미귀속 ${(data.unmatched || []).length} · 오류 ${(data.errors || []).length}`;
        $(stateId).textContent = status;
        (overseas ? showKisUs : showKis)(data, "Execution reconciliation");
      } catch (err) {
        $(stateId).textContent = err.error || "대사 오류";
        (overseas ? showKisUs : showKis)(err, "Reconciliation error");
      }
    }

    async function adjustKisFees(market) {
      const overseas = market === "US";
      const orderNo = $(overseas ? "kisUsFeeOrderNo" : "kisFeeOrderNo").value.trim();
      const fee = $(overseas ? "kisUsActualFee" : "kisActualFee").value;
      const tax = $(overseas ? "kisUsActualTax" : "kisActualTax").value;
      if (!orderNo) return;
      try {
        const data = await api("/api/kis/fees", {
          method: "POST",
          body: JSON.stringify({market, order_no: orderNo, fee, tax})
        });
        renderLiveStrategyLedger(data.ledger || {}, market);
        (overseas ? showKisUs : showKis)(data, "Actual costs applied");
      } catch (err) {
        (overseas ? showKisUs : showKis)(err, "Cost adjustment error");
      }
    }

    function showKisUs(data, state = "OK") { $("kisUsResultState").textContent = state; $("kisUsOutput").textContent = JSON.stringify(data, null, 2); }
    async function refreshKisOverseas() {
      try {
        const d = await api("/api/kis/overseas/status");
        const ws = d.websocket || {};
        const wsLabel = ws.active
          ? `${ws.state} · ${ws.subscribed_symbols || 0}종목`
          : ws.configured ? (ws.detail || ws.state || "미연결") : "미기동";
        $("kisUsState").textContent = `${d.env} · ${d.account_no}`;
        $("kisUsStatusGrid").innerHTML = [
          metric("환경", d.env),
          metric("계좌", d.account_no),
          metric("토큰", d.token?.valid ? "Valid" : "Not ready", d.token?.valid ? "ok" : "warn"),
          metric("미국 WebSocket", wsLabel, ws.active ? "ok" : "warn"),
          metric("마지막 실시간 수신", ws.last_tick_at ? new Date(ws.last_tick_at).toLocaleString() : "-"),
          metric("실전 주문", d.live_trading_enabled ? "UNLOCKED" : "LOCKED", d.live_trading_enabled ? "danger-text" : "ok")
        ].join("");
        configureTradeDateInput("kisUsTradeDate", "kisUsTradeDateState", kisUsTradeDate || marketDateValue("US"), d.trade_dates || [], async (value) => { kisUsTradeDate = value; persistUiState(); await loadKisUsExecutions(); }, "US");
        showKisUs(d, "Status");
        await loadKisStrategyLedger("US", false);
      }
      catch (e) { $("kisUsState").textContent = e.error || "Error"; showKisUs(e, "Status error"); }
    }
    async function loadKisUsQuote() {
      try { const s=$("kisUsSymbol").value.trim(), x=$("kisUsQuoteExchange").value, d=await api(`/api/kis/overseas/quote?symbol=${encodeURIComponent(s)}&exchange=${x}`); $("kisUsQuoteState").textContent=`${d.symbol} · ${formatUsdPrice(d.price)}`; $("kisUsQuoteSummary").innerHTML=[metric("Symbol",d.symbol),metric("Price",formatUsdPrice(d.price)),metric("Exchange",d.exchange)].join(""); showKisUs(d,"Quote"); }
      catch(e){$("kisUsQuoteState").textContent=e.error||"Error";showKisUs(e,"Quote error");}
    }
    async function loadKisUsChart() {
      try { const s=$("kisUsSymbol").value.trim(), x=$("kisUsQuoteExchange").value, d=await api(`/api/kis/overseas/chart?symbol=${encodeURIComponent(s)}&exchange=${x}`), p=d.points||[]; $("kisUsChartRows").innerHTML=p.slice().reverse().map(r=>`<tr><td>${new Date(r.time).toLocaleString()}</td><td>${formatUsdPrice(r.price??r.close)}</td><td>${formatVolume(r.volume)}</td></tr>`).join("")||`<tr><td colspan="3" class="muted">분봉 없음</td></tr>`; $("kisUsQuoteState").textContent=`${s} · ${p.length} bars`; showKisUs(d,"Minute chart"); }
      catch(e){$("kisUsQuoteState").textContent=e.error||"Error";showKisUs(e,"Chart error");}
    }
    async function loadKisUsBalance() {
      try { const x=$("kisUsOrderExchange").value,d=await api(`/api/kis/overseas/balance?exchange=${x}`),rows=d.output2||[]; $("kisUsBalanceRows").innerHTML=rows.map(r=>`<tr><td>${r.ovrs_pdno||"-"}</td><td>${r.ovrs_item_name||"-"}</td><td>${formatQuantity(r.ovrs_cblc_qty||0)}</td><td>${formatUsdPrice(r.pchs_avg_pric)}</td><td>${formatUsdPrice(r.now_pric2)}</td></tr>`).join("")||`<tr><td colspan="5" class="muted">보유종목 없음</td></tr>`; $("kisUsBalanceState").textContent=`${rows.length} positions`; showKisUs(d,"Balance"); }
      catch(e){$("kisUsBalanceState").textContent=e.error||"Error";showKisUs(e,"Balance error");}
    }
    async function loadKisUsBuyable() {
      try { const s=$("kisUsSymbol").value.trim(),x=$("kisUsOrderExchange").value,p=$("kisUsBuyablePrice").value,d=await api(`/api/kis/overseas/buyable?symbol=${encodeURIComponent(s)}&price=${p}&exchange=${x}`),r=d.output||{}; $("kisUsBalanceSummary").innerHTML=[metric("가능금액",formatMoney(r.frcr_ord_psbl_amt1||r.ovrs_ord_psbl_amt,"USD")),metric("가능수량",formatQuantity(r.max_ord_psbl_qty||r.ord_psbl_qty||0)),metric("종목",s)].join(""); showKisUs(d,"Buyable"); }
      catch(e){showKisUs(e,"Buyable error");}
    }
    async function submitKisUsOrder() {
      const execute=$("kisUsExecute").checked;if(execute&&!confirm("KIS API로 미국주식 주문을 전송하시겠습니까?"))return;
      const b={idempotency_key:crypto.randomUUID?crypto.randomUUID():`${Date.now()}-${Math.random()}`,strategy:$("kisUsStrategy").value.trim(),side:$("kisUsSide").value,symbol:$("kisUsSymbol").value.trim(),quantity:Number($("kisUsQty").value),price:$("kisUsPrice").value,order_type:$("kisUsOrderType").value,exchange:$("kisUsOrderExchange").value,execute};
      try{const d=await api("/api/kis/overseas/order",{method:"POST",body:JSON.stringify(b)});$("kisUsOrderState").textContent=execute?"Submitted":"Dry-run";if(d.output?.ODNO)$("kisUsOrderNo").value=d.output.ODNO;showKisUs(d,"Order");}catch(e){$("kisUsOrderState").textContent=e.error||"Error";showKisUs(e,"Order error");}
    }
    async function submitKisUsCancel() {
      const execute=$("kisUsCancelExecute").checked;if(execute&&!confirm("KIS API로 미국주식 정정·취소를 전송하시겠습니까?"))return;
      const b={symbol:$("kisUsSymbol").value.trim(),order_no:$("kisUsOrderNo").value.trim(),quantity:Number($("kisUsCancelQty").value),price:$("kisUsCancelPrice").value,exchange:$("kisUsOrderExchange").value,revise:$("kisUsCancelMode").value==="revise",execute};
      try{const d=await api("/api/kis/overseas/cancel",{method:"POST",body:JSON.stringify(b)});$("kisUsCancelState").textContent=execute?"Submitted":"Dry-run";showKisUs(d,"Cancel/revise");}catch(e){$("kisUsCancelState").textContent=e.error||"Error";showKisUs(e,"Cancel error");}
    }
    async function loadKisUsExecutions(){
      try {
        if (!kisUsTradeDate) kisUsTradeDate = marketDateValue("US");
        const data = await api(`/api/kis/overseas/executions?start_date=${compactTradeDate(kisUsTradeDate)}&end_date=${compactTradeDate(kisUsTradeDate)}`);
        configureTradeDateInput("kisUsTradeDate", "kisUsTradeDateState", kisUsTradeDate, data.trade_dates || [], async (value) => { kisUsTradeDate = value; persistUiState(); await loadKisUsExecutions(); }, "US");
        const rows = data.output || [];
        $("kisUsExecutionRows").innerHTML=rows.map(r=>`<tr><td>${r.ord_dt||""} ${r.ord_tmd||""}</td><td>${r.ccld_nccs_dvsn_name||"-"}</td><td>${r.sll_buy_dvsn_cd==="01"?"SELL":"BUY"}</td><td>${r.pdno||r.ovrs_pdno||"-"}</td><td>${formatQuantity(r.ord_qty||0)}</td><td>${formatMoney(r.ovrs_ord_unpr,"USD")}</td><td>${r.odno||"-"}</td></tr>`).join("")||`<tr><td colspan="7" class="muted">주문·체결내역 없음</td></tr>`;
        showKisUs(data,"Executions");
      } catch(e){showKisUs(e,"Execution error");}
    }

    function liveUsd(value) {
      return formatMoney(Number(value || 0), "USD");
    }

    function liveUsdPrice(value) {
      return formatUsdPrice(Number(value || 0), true);
    }

    function liveSignedUsd(value) {
      return formatSignedMoney(Number(value || 0), "USD");
    }

    function liveTime(value) {
      const date = new Date(value);
      if (Number.isNaN(date.getTime())) return escapeHtml(value || "-");
      return new Intl.DateTimeFormat("en-US", {
        timeZone: "America/New_York", month: "2-digit", day: "2-digit",
        hour: "2-digit", minute: "2-digit", second: "2-digit"
      }).format(date);
    }

    function renderLiveUs(data) {
      const limits = data.limits || {};
      const locked = Boolean(data.order_locked);
      $("liveUsLockBadge").textContent = locked ? "주문 잠금" : "실거래 활성";
      $("liveUsLockBadge").className = `runtime-badge ${locked ? "stopped" : "running"}`;
      $("liveUsAccount").textContent = data.account || "-";
      $("liveUsEquity").textContent = liveUsd(data.equity);
      $("liveUsCash").textContent = liveUsd(data.orderable_cash);
      $("liveUsPositionValue").textContent = liveUsd(data.position_value);
      $("liveUsUnrealized").textContent = liveSignedUsd(data.unrealized_pnl);
      $("liveUsUnrealized").className = Number(data.unrealized_pnl || 0) >= 0 ? "ok" : "danger-text";
      $("liveUsDailyLimit").textContent = `${liveUsd(limits.daily_buy_notional_used)} / ${liveUsd(limits.max_daily_buy_notional)}`;
      $("liveUsLimitSummary").innerHTML = [
        metric("주문당 상한", liveUsd(limits.max_order_notional)),
        metric("주문당 수량", `${Number(limits.max_order_quantity || 0)}주 이하`),
        metric("시장가 매수", limits.allow_market_buy ? "허용" : "차단", limits.allow_market_buy ? "warn" : "ok"),
        metric("계좌 연결", data.connected && !data.account_mismatch ? "정상" : "점검 필요", data.connected && !data.account_mismatch ? "ok" : "danger-text")
      ].join("");

      const positions = data.positions || [];
      $("liveUsPositionState").textContent = `${positions.length}종목 · ${liveUsd(data.position_value)}`;
      $("liveUsPositionRows").innerHTML = positions.map((row) => {
        const pnl = Number(row.unrealized_pnl || 0);
        const pct = Number(row.return_pct || 0);
        return `<tr><td><strong>${escapeHtml(row.symbol || "-")}</strong></td><td>${escapeHtml(row.name || "-")}</td><td>${Math.trunc(Number(row.quantity || 0)).toLocaleString("en-US")}</td><td>${liveUsdPrice(row.avg_price)}</td><td>${liveUsdPrice(row.current_price)}</td><td>${liveUsd(row.market_value)}</td><td class="${pnl >= 0 ? "ok" : "danger-text"}">${liveSignedUsd(pnl)}</td><td class="${pct >= 0 ? "ok" : "danger-text"}">${pct >= 0 ? "+" : ""}${pct.toFixed(2)}%</td></tr>`;
      }).join("") || `<tr><td colspan="8" class="muted">실계좌 보유종목 없음</td></tr>`;

      const openOrders = data.open_orders || [];
      $("liveUsOpenOrderState").textContent = `${openOrders.length}건`;
      $("liveUsOpenOrderRows").innerHTML = openOrders.map((row) => `<tr><td>${escapeHtml(row.order_no || "-")}</td><td>${escapeHtml(row.side || "-")}</td><td><strong>${escapeHtml(row.symbol || "-")}</strong></td><td>${Number(row.quantity || 0).toLocaleString("en-US")}</td><td>${Number(row.filled_quantity || 0).toLocaleString("en-US")}</td><td>${Number(row.remaining_quantity || 0).toLocaleString("en-US")}</td><td>${liveUsdPrice(row.price)}</td><td>${escapeHtml(row.time || "-")}</td></tr>`).join("") || `<tr><td colspan="8" class="muted">미체결 주문 없음</td></tr>`;

      const trades = data.trades || [];
      $("liveUsTradeState").textContent = `${trades.length}건 · ${data.trade_date || "오늘"}`;
      $("liveUsTradeRows").innerHTML = trades.map((row) => {
        const realized = row.realized_pnl == null ? null : Number(row.realized_pnl);
        return `<tr><td>${liveTime(row.time)}</td><td class="${row.side === "SELL" ? "trade-sell" : "trade-buy"}">${escapeHtml(row.side || "-")}</td><td><strong>${escapeHtml(row.symbol || "-")}</strong></td><td>${escapeHtml(row.name || "-")}</td><td>${Math.trunc(Number(row.qty || 0)).toLocaleString("en-US")}</td><td>${liveUsdPrice(row.price)}</td><td>${row.entry_price == null ? "-" : liveUsdPrice(row.entry_price)}</td><td class="${realized == null || realized >= 0 ? "ok" : "danger-text"}">${realized == null ? "-" : liveSignedUsd(realized)}</td></tr>`;
      }).join("") || `<tr><td colspan="8" class="muted">당일 체결 없음</td></tr>`;

      const audit = data.audit || [];
      $("liveUsAuditRows").innerHTML = audit.map((row) => `<tr><td>${liveTime(row.created_at)}</td><td><span class="engine-order-state ${String(row.status || "").toLowerCase()}">${escapeHtml(row.status || "-")}</span></td><td>${escapeHtml(row.action || "-")}</td><td>${escapeHtml(row.side || "-")}</td><td><strong>${escapeHtml(row.symbol || "-")}</strong></td><td>${Number(row.quantity || 0).toLocaleString("en-US")}</td><td>${liveUsdPrice(row.reference_price)}</td><td>${liveUsd(row.requested_notional)}</td><td>${escapeHtml(row.order_no || "-")}</td><td class="danger-text">${escapeHtml(row.error || "")}</td></tr>`).join("") || `<tr><td colspan="10" class="muted">실거래 주문 감사기록 없음</td></tr>`;
      $("liveUsAuditState").textContent = `${audit.length}건 · ${liveTime(data.time)}`;
    }

    function liveKrMoney(value) {
      return formatMoney(Number(value || 0), "KRW");
    }

    function liveKrSignedMoney(value) {
      return formatSignedMoney(Number(value || 0), "KRW");
    }

    function renderLiveKr(data) {
      const connected = Boolean(data.connected) && !data.account_mismatch;
      $("liveKrState").textContent = data.stale ? "지연된 마지막 정상값" : (connected ? "정상" : "점검 필요");
      $("liveKrState").className = `runtime-badge ${connected ? "running" : "stopped"}`;
      $("liveKrAccount").textContent = data.account || "-";
      $("liveKrEquity").textContent = liveKrMoney(data.equity);
      $("liveKrCash").textContent = liveKrMoney(data.orderable_cash);
      $("liveKrDeposit").textContent = liveKrMoney(data.deposit_balance);
      $("liveKrSettledCash").textContent = liveKrMoney(data.settled_cash);
      $("liveKrPositionValue").textContent = liveKrMoney(data.position_value);
      const reconciliation = data.account_reconciliation || {};
      const orderableGap = Number(reconciliation.settlement_cash_gap);
      $("liveKrOrderableGap").textContent = Number.isFinite(orderableGap)
        ? liveKrMoney(orderableGap)
        : "-";
      $("liveKrUnrealized").textContent = liveKrSignedMoney(data.unrealized_pnl);
      $("liveKrUnrealized").className = Number(data.unrealized_pnl || 0) >= 0 ? "ok" : "danger-text";
      $("liveKrRealized").textContent = liveKrSignedMoney(data.realized_pnl);
      $("liveKrRealized").className = Number(data.realized_pnl || 0) >= 0 ? "ok" : "danger-text";

      const positions = data.positions || [];
      $("liveKrPositionState").textContent = `${positions.length}종목 · ${liveKrMoney(data.position_value)}`;
      $("liveKrPositionRows").innerHTML = positions.map((row) => {
        const pnl = Number(row.unrealized_pnl || 0);
        const pct = Number(row.return_pct || 0);
        return `<tr><td><strong>${escapeHtml(row.symbol || "-")}</strong></td><td>${escapeHtml(row.name || "-")}</td><td>${formatQuantity(row.quantity)}</td><td>${liveKrMoney(row.avg_price)}</td><td>${liveKrMoney(row.current_price)}</td><td>${liveKrMoney(row.market_value)}</td><td class="${pnl >= 0 ? "ok" : "danger-text"}">${liveKrSignedMoney(pnl)}</td><td class="${pct >= 0 ? "ok" : "danger-text"}">${pct >= 0 ? "+" : ""}${pct.toFixed(2)}%</td></tr>`;
      }).join("") || `<tr><td colspan="8" class="muted">실계좌 보유종목 없음</td></tr>`;

      const trades = data.trades || [];
      $("liveKrTradeState").textContent = `${trades.length}건 · ${data.trade_date || data.trades_session_date || "오늘"}`;
      $("liveKrTradeRows").innerHTML = trades.map((row) => {
        const realized = row.realized_pnl == null ? null : Number(row.realized_pnl);
        const side = String(row.side || "").toUpperCase();
        return `<tr><td>${formatMarketDateTime(row.time, true)}</td><td class="${side === "SELL" ? "trade-sell" : "trade-buy"}">${escapeHtml(side || "-")}</td><td><strong>${escapeHtml(row.symbol || "-")}</strong></td><td>${escapeHtml(row.name || "-")}</td><td>${formatQuantity(row.qty)}</td><td>${liveKrMoney(row.price)}</td><td>${row.entry_price == null ? "-" : liveKrMoney(row.entry_price)}</td><td class="${realized == null || realized >= 0 ? "ok" : "danger-text"}">${realized == null ? "-" : liveKrSignedMoney(realized)}</td><td>${escapeHtml(row.order_no || "-")}</td><td>${escapeHtml(row.status || "체결")}</td></tr>`;
      }).join("") || `<tr><td colspan="10" class="muted">당일 실계좌 체결 없음</td></tr>`;
    }

    async function refreshLiveUs(force = false) {
      if (!authState.authenticated || !hasPage("page.live_us")) return;
      try {
        $("liveUsLockBadge").textContent = "계좌 조회 중";
        if (!liveUsTradeDate) liveUsTradeDate = marketDateValue("US");
        const params = new URLSearchParams({date: liveUsTradeDate});
        if (force) params.set("force", "1");
        const data = await api(`/api/kiwoom/live/us/status?${params.toString()}`, {loading: force});
        liveUsTradeDate = data.trade_date || liveUsTradeDate;
        configureTradeDateInput("liveUsTradeDate", "liveUsTradeState", liveUsTradeDate, data.trade_dates || [], async (value) => { liveUsTradeDate = value; persistUiState(); await refreshLiveUs(true); }, "US");
        renderLiveUs(data);
      } catch (err) {
        $("liveUsLockBadge").textContent = "계좌 점검 필요";
        $("liveUsLockBadge").className = "runtime-badge stopped";
        $("liveUsAuditState").textContent = err.error || "실계좌 조회 실패";
      }
    }

    async function refreshLiveKr(force = false) {
      if (!authState.authenticated || !hasPage("page.live_kr")) return;
      try {
        $("liveKrState").textContent = "계좌 조회 중";
        if (!liveKrTradeDate) liveKrTradeDate = marketDateValue("KR");
        const params = new URLSearchParams({date: liveKrTradeDate});
        if (force) params.set("force", "1");
        const data = await api(`/api/kiwoom/live/kr/status?${params.toString()}`, {loading: force});
        liveKrTradeDate = data.trade_date || liveKrTradeDate;
        configureTradeDateInput("liveKrTradeDate", "liveKrTradeState", liveKrTradeDate, data.trade_dates || [], async (value) => { liveKrTradeDate = value; persistUiState(); await refreshLiveKr(true); }, "KR");
        renderLiveKr(data);
      } catch (err) {
        $("liveKrState").textContent = err.error || "조회 실패";
        $("liveKrState").className = "runtime-badge stopped";
      }
    }

    function syncLiveUsPolling() {
      if (liveUsTimer) clearInterval(liveUsTimer);
      liveUsTimer = null;
      if (liveKrTimer) clearInterval(liveKrTimer);
      liveKrTimer = null;
      if (!authState.authenticated || activeMainTab !== "live-us" || !hasPage("page.live_us")) return;
      // Kiwoom overseas account TRs are flow-limited; a 15-second refresh
      // keeps the page useful without creating a browser-side request loop.
      liveUsTimer = setInterval(() => refreshLiveUs(false), 15000);
    }

    function syncLiveKrPolling() {
      if (liveKrTimer) clearInterval(liveKrTimer);
      liveKrTimer = null;
      if (!authState.authenticated || activeMainTab !== "live-kr" || !hasPage("page.live_kr")) return;
      liveKrTimer = setInterval(() => refreshLiveKr(false), 15000);
    }

    function followLatestScroll(scroll, manualUntil) {
      if (!scroll) return;
      if (Date.now() < manualUntil) return;
      scroll.scrollLeft = Math.max(0, scroll.scrollWidth - scroll.clientWidth);
    }

    function markManualChartScroll(kind) {
      const scroll = kind === "price" ? $("priceChartScroll") : $("paperReturnScroll");
      if (!scroll) return;
      const nearLatest = scroll.scrollLeft + scroll.clientWidth >= scroll.scrollWidth - 8;
      const until = nearLatest ? 0 : Date.now() + 60000;
      if (kind === "price") priceScrollManualUntil = until;
      else returnScrollManualUntil = until;
    }

    let loadingRequestCount = 0;

    function loadingLabel(path) {
      if (String(path).includes("paper")) return "모의투자 거래내역 조회 중";
      if (String(path).includes("execution") || String(path).includes("ledger")) return "거래내역 조회 중";
      if (String(path).includes("balance") || String(path).includes("account")) return "계좌정보 조회 중";
      return "데이터 조회 중";
    }

    function setLoadingModal(visible, path = "") {
      const modal = $("loadingModal");
      if (!modal) return;
      if (visible) {
        loadingRequestCount += 1;
        $("loadingModalTitle").textContent = loadingLabel(path);
        $("loadingModalDetail").textContent = "잠시만 기다려 주세요. 다른 조작은 잠시 잠깁니다.";
        modal.hidden = false;
        modal.setAttribute("aria-hidden", "false");
        document.body.classList.add("loading-locked");
        [document.querySelector("header"), $("authGate"), document.querySelector("main")]
          .filter(Boolean)
          .forEach((element) => { element.inert = true; });
      } else {
        loadingRequestCount = Math.max(0, loadingRequestCount - 1);
        if (loadingRequestCount > 0) return;
        modal.hidden = true;
        modal.setAttribute("aria-hidden", "true");
        document.body.classList.remove("loading-locked");
        [document.querySelector("header"), $("authGate"), document.querySelector("main")]
          .filter(Boolean)
          .forEach((element) => { element.inert = false; });
      }
    }

    async function api(path, options = {}) {
      const showLoading = options.loading !== false;
      const requestOptions = {...options};
      delete requestOptions.loading;
      if (showLoading) setLoadingModal(true, path);
      try {
        const res = await fetch(path, {
          ...requestOptions,
          credentials: "same-origin",
          headers: {"content-type": "application/json", ...(requestOptions.headers || {})}
        });
        const data = await res.json();
        if (res.status === 401 && !path.startsWith("/api/auth/")) {
          await refreshAuth();
        }
        if (!res.ok) throw data;
        return data;
      } finally {
        if (showLoading) setLoadingModal(false, path);
      }
    }

    function hasPage(permission) {
      const user = authState.user || {};
      if (user.role === "admin") return true;
      return Boolean(user.permissions?.pages?.[permission]);
    }

    function hasAction(permission) {
      const user = authState.user || {};
      if (user.role === "admin") return true;
      return Boolean(user.permissions?.actions?.[permission]);
    }

    function applyPermissions() {
      const signedIn = Boolean(authState.authenticated);
      const hasAccounts = Boolean(authState.user?.has_accounts);
      const isAdmin = authState.user?.role === "admin";
      if (isTradingTab() && !hasAccounts) activeMainTab = "portal";
      if (activeMainTab === "admin" && !isAdmin) activeMainTab = "portal";
      $("authGate").style.display = signedIn ? "none" : "grid";
      $("logoutButton").style.display = signedIn ? "" : "none";
      $("authUser").textContent = signedIn ? `${authState.user.username} · ${authState.user.role}` : "Guest";
      document.querySelectorAll("[data-page-permission]").forEach((node) => {
        const allowed = signedIn && hasPage(node.dataset.pagePermission);
        const tabMatch = !node.dataset.tabPanel || (node.dataset.tabPanel === "trading" ? isTradingTab() : node.dataset.tabPanel === activeMainTab);
        node.style.display = allowed && tabMatch ? "" : "none";
      });
      document.querySelectorAll("[data-action-permission]").forEach((node) => {
        node.disabled = !signedIn || !hasAction(node.dataset.actionPermission);
      });
      document.querySelectorAll("[data-admin-only]").forEach((node) => {
        const tabMatch = !node.dataset.tabPanel || (node.dataset.tabPanel === "trading" ? isTradingTab() : node.dataset.tabPanel === activeMainTab);
        node.style.display = signedIn && isAdmin && tabMatch ? "" : "none";
      });
      document.querySelectorAll("[data-main-tab]").forEach((button) => {
        if (isTradingTab(button.dataset.mainTab)) {
          button.style.display = signedIn && hasAccounts ? "" : "none";
        }
        if (button.dataset.mainTab === "admin") {
          button.style.display = signedIn && isAdmin ? "" : "none";
        }
        if (button.dataset.pageTab) {
          button.style.display = signedIn && hasPage(button.dataset.pageTab) ? "" : "none";
        }
        button.classList.toggle("active", button.dataset.mainTab === activeMainTab);
      });
    }

    async function switchMainTab(tab) {
      const tradingTab = isTradingTab(tab);
      if (tradingTab && !authState.user?.has_accounts) return;
      if (tab === "admin" && authState.user?.role !== "admin") return;
      if (tradingTab) {
        const market = marketForTradingTab(tab);
        activeMainTab = market === "KR" ? "trading-kr" : "trading-us";
        syncMarketRoute(market);
        if (selectedMarket !== market) {
          await setMarket(market);
          return;
        }
      } else {
        activeMainTab = tab;
        if (window.location.pathname.startsWith("/trade/")) window.history.pushState({}, "", "/");
      }
      persistUiState();
      applyPermissions();
      if (!authState.authenticated) return;
      if (tab === "portal") {
        await refreshPortal();
        await refreshSystemStatus();
      }
      if (tab === "account") await refreshAccountInfo();
      if (tradingTab) {
        await refreshMarketIntelligence();
        drawChart();
        drawPaperReturnChart();
      }
      if (tab === "kis") await refreshKisDomestic();
      if (tab === "kis-us") await refreshKisOverseas();
      if (tab === "live-us") await refreshLiveUs(true);
      if (tab === "live-kr") await refreshLiveKr(true);
      syncLiveUsPolling();
      syncLiveKrPolling();
      if (tab === "admin") await loadUsers();
    }

    function setAuthMode(mode) {
      authMode = mode;
      $("authTitle").textContent = mode === "signup" ? "회원가입" : "로그인";
      $("authSubmit").textContent = mode === "signup" ? "가입하고 시작" : "로그인";
      $("authMode").textContent = mode === "signup" ? "로그인으로 전환" : "회원가입";
      $("authPassword").autocomplete = mode === "signup" ? "new-password" : "current-password";
    }

    async function refreshAuth() {
      authState = await api("/api/auth/me");
      if (!authState.authenticated && authState.needs_signup) setAuthMode("signup");
      applyPermissions();
      return authState;
    }

    async function submitAuth(event) {
      event.preventDefault();
      const username = $("authUsername").value.trim();
      const password = $("authPassword").value;
      const remember = $("authRemember").checked;
      const path = authMode === "signup" ? "/api/auth/signup" : "/api/auth/login";
      try {
        $("authState").textContent = authMode === "signup" ? "가입 중" : "로그인 중";
        await api(path, {method: "POST", body: JSON.stringify({username, password, remember})});
        $("authPassword").value = "";
        $("authState").textContent = "OK";
        await refreshAuth();
        await startWatch();
      } catch (err) {
        $("authState").textContent = err.error || "Auth error";
      }
    }

    async function logout() {
      await api("/api/auth/logout", {method: "POST", body: "{}"});
      stopWatch();
      if (systemStatusTimer) clearInterval(systemStatusTimer);
      systemStatusTimer = null;
      if (liveUsTimer) clearInterval(liveUsTimer);
      liveUsTimer = null;
      portalState = null;
      latestPaperState = null;
      await refreshAuth();
    }

    async function refreshPortal() {
      if (!hasPage("page.portal")) return;
      try {
        portalState = await api("/api/portal");
        renderPortal(portalState);
      } catch (err) {
        $("portalState").textContent = err.error || "Portal error";
      }
    }

    async function refreshAccountInfo() {
      if (!hasPage("page.account")) return;
      const liveRequests = [];
      if (hasPage("page.live_us")) {
        liveRequests.push(api("/api/kiwoom/live/us/status?force=1").catch((error) => ({connected: false, error: error.error || "조회 실패", market: "US", environment: "live"})));
      } else {
        liveRequests.push(Promise.resolve(null));
      }
      if (hasPage("page.live_kr")) {
        liveRequests.push(api("/api/kiwoom/live/kr/status?force=1").catch((error) => ({connected: false, error: error.error || "조회 실패", market: "KR", environment: "live"})));
      } else {
        liveRequests.push(Promise.resolve(null));
      }
      try {
        const [paper, liveUs, liveKr] = await Promise.all([
          api("/api/portal"),
          ...liveRequests,
        ]);
        portalState = paper;
        renderAccountInfo(paper, {US: liveUs, KR: liveKr});
      } catch (err) {
        $("accountInfoState").textContent = err.error || "계좌 조회 실패";
        $("accountInfoState").className = "danger-text";
      }
    }

    async function changeAccountPassword(event) {
      event.preventDefault();
      const currentPassword = $("accountCurrentPassword").value;
      const newPassword = $("accountNewPassword").value;
      const confirmation = $("accountNewPasswordConfirm").value;
      const state = $("accountPasswordState");
      if (newPassword !== confirmation) {
        state.textContent = "새 비밀번호가 일치하지 않습니다.";
        state.className = "danger-text";
        return;
      }
      if (newPassword.length < 8) {
        state.textContent = "새 비밀번호는 8자 이상이어야 합니다.";
        state.className = "danger-text";
        return;
      }
      try {
        state.textContent = "변경 중";
        state.className = "muted";
        await api("/api/auth/password", {
          method: "POST",
          body: JSON.stringify({current_password: currentPassword, new_password: newPassword}),
        });
        $("accountPasswordForm").reset();
        state.textContent = "변경 완료 · 다른 세션은 로그아웃됨";
        state.className = "ok";
      } catch (err) {
        state.textContent = err.error || "비밀번호 변경 실패";
        state.className = "danger-text";
      }
    }

    async function refreshSystemStatus({loading = true} = {}) {
      if (!authState.authenticated || (!hasPage("page.portal") && !hasPage("page.paper"))) return;
      try {
        const data = await api("/api/system-status", {loading});
        const services = data.services || [];
        latestSystemServices = services;
        $("systemStatusUpdated").textContent = `${data.ok ? "전체 정상" : "점검 필요"} · ${data.time || ""}`;
        $("systemStatusUpdated").className = data.ok ? "ok" : "danger-text";
        $("systemStatusGrid").innerHTML = services.map((service) => {
          const cardState = !service.running || ["stopped", "error"].includes(service.engine_state)
            ? "stopped"
            : ["delayed", "warming_up", "waiting_entry", "market_closed", "off", "scheduled", "waiting_credentials", "disabled"].includes(service.engine_state) ? "waiting" : "running";
          const detail = service.detail || (service.running ? `정상 기동 · PID ${service.pid || "-"}` : `비정상 · ${service.state || "stopped"}`);
          const stages = (service.status_stages || []).map((stage) => `
            <span class="system-status-stage ${escapeHtml(stage.state || "waiting")}">
              ${escapeHtml(stage.label || "-")} ${escapeHtml(stage.value || "-")}
            </span>
          `).join("");
          return `
          <div class="system-status-card ${cardState}">
            <span class="system-status-dot"></span>
            <div><strong>${escapeHtml(service.name)}</strong><small>${escapeHtml(detail)}</small>${stages ? `<div class="system-status-stages">${stages}</div>` : ""}</div>
          </div>
        `;
        }).join("");
        renderEngineActivityBoard(services);
        await refreshMarketIntelligence({loading});
      } catch (err) {
        $("systemStatusUpdated").textContent = err.error || "상태 확인 실패";
        $("systemStatusUpdated").className = "danger-text";
        if ($("engineActivityState")) {
          $("engineActivityState").textContent = err.error || "엔진 상태 확인 실패";
          $("engineActivityState").className = "danger-text";
        }
      }
    }

    function renderEngineActivityBoard(services) {
      const grid = $("engineActivityGrid");
      const state = $("engineActivityState");
      if (!grid || !state) return;
      const marketPrefix = selectedMarket === "KR" ? "kr" : "us";
      const engine = (services || []).find((service) => service.key === `${marketPrefix}_paper`) || {};
      const executor = (services || []).find((service) => service.key === `${marketPrefix}_kiwoom_mock`) || {};
      const activities = engine.strategy_activities || [];
      const activityLabels = {
        evaluating_entry: "진입 조건 평가",
        managing_position: "포지션 관리",
        order_pending: "주문 전달 중",
        order_unknown: "주문 확인 필요",
        order_rejected: "주문 거절",
        order_blocked: "주문 차단",
        running: "조건 평가 중",
        delayed: "응답 지연",
        stopped: "엔진 정지",
        off: "전략 OFF",
        market_closed: "장 시간 대기"
      };
      const warningStates = new Set(["order_rejected", "order_blocked", "order_unknown", "delayed"]);
      const stoppedStates = new Set(["stopped", "off"]);
      grid.innerHTML = activities.map((activity) => {
        const candidate = activity.candidate || {};
        const order = activity.broker_order || {};
        const activityState = activity.activity_state || activity.runtime_status || "stopped";
        const cardState = stoppedStates.has(activityState) ? "stopped" : warningStates.has(activityState) ? "waiting" : "running";
        const evaluatedAt = activity.last_evaluation_at ? formatMarketDateTime(activity.last_evaluation_at, true) : "응답 없음";
        const candidateText = candidate.symbol
          ? `${symbolLabel(candidate.symbol)} · ${escapeHtml(candidate.signal || "WAIT")} · ${Number(candidate.points || 0)}분`
          : "후보 데이터 없음";
        const orderText = order.status
          ? `<span class="engine-order-state ${escapeHtml(String(order.status).toLowerCase())}" title="${escapeHtml(order.error || order.reason || "")}">키움 ${escapeHtml(order.status)}</span>`
          : "";
        const positionText = Number(activity.open_positions || 0) > 0
          ? `<span>보유 ${Number(activity.open_positions)}개 · ${escapeHtml((activity.position_symbols || []).join(", "))}</span>`
          : "";
        const strategyAccount = (latestPaperState?.accounts || []).find((row) => row.account_id === activity.account_id) || {};
        const brokerMetrics = latestPaperState?.broker_strategy_metrics?.[activity.account_id];
        const allocatedAssets = Number(brokerMetrics?.equity ?? strategyAccount.starting_cash);
        const availableCash = Number(brokerMetrics?.cash ?? strategyAccount.cash);
        const positionValue = Number(
          brokerMetrics?.position_value
          ?? strategyBrokerPositions(latestPaperState || {}, activity.account_id)
            .reduce((total, position) => total + Number(position.market_value || 0), 0)
        );
        const currency = strategyAccount.currency || (selectedMarket === "KR" ? "KRW" : "USD");
        const allocationText = Number.isFinite(allocatedAssets)
          ? `<span class="engine-activity-allocation">배정자산 <b>${formatMoney(allocatedAssets, currency)}</b> · 가용현금 ${formatMoney(availableCash, currency)} · 보유평가 ${formatMoney(positionValue, currency)}</span>`
          : `<span class="engine-activity-allocation">배정자산 조회 중</span>`;
        return `
          <div class="engine-activity-card ${cardState}">
            <div class="engine-activity-title"><strong>${escapeHtml(activity.name || activity.account_id || "전략")}</strong><span>${escapeHtml(activityLabels[activityState] || activityState)}</span></div>
            <div class="engine-activity-meta">${allocationText}<span>최근 평가 ${escapeHtml(evaluatedAt)}</span><span>${candidateText}</span>${positionText}</div>
            ${candidate.reason ? `<p>${escapeHtml(candidate.reason)}</p>` : ""}
            ${orderText}
            ${order.error ? `<p class="engine-order-error">${escapeHtml(order.error)}</p>` : ""}
          </div>
        `;
      }).join("") || `<div class="engine-activity-empty">표시할 전략이 없습니다.</div>`;
      const executorOkay = executor.running && !["stopped", "error", "waiting_credentials", "waiting_account"].includes(executor.engine_state);
      const engineLabel = engine.detail || "엔진 상태 확인 중";
      const executorLabel = executor.detail || "주문 실행기 상태 확인 중";
      state.textContent = `${engineLabel} · ${executorLabel}`;
      state.className = engine.running && executorOkay ? "ok" : "warn";
    }

    async function refreshMarketIntelligence({loading = true} = {}) {
      if (!authState.authenticated || !hasPage("page.strategy")) return;
      try {
        const data = await api("/api/market-intelligence", {loading});
        const strategy = selectedMarket === "KR" ? (data.korea_strategy || data.strategy || {}) : (data.strategy || {});
        const premarket = data.premarket || {};
        const direction = strategy.direction || premarket.direction || "neutral";
        const risk = strategy.risk_level || premarket.risk_level || "normal";
        const directionLabels = {bullish: "상승·롱 우선", bearish: "하락·인버스 우선", neutral: "중립"};
        const riskLabels = {high: "고위험", elevated: "주의", normal: "정상"};
        const marketPrefix = selectedMarket === "KR" ? "한국 개장 준비 · " : "";
        $("marketIntelligenceState").textContent = data.ok
          ? `${marketPrefix}정상 · ${Math.round(Number(data.age_seconds || 0))}초 전 갱신`
          : data.generated_at ? "수집 지연 · 마지막 데이터 유지" : "수집 준비 중";
        $("marketIntelligenceState").className = data.ok ? "ok" : data.generated_at ? "warn" : "muted";
        $("marketDirection").textContent = directionLabels[direction] || direction;
        $("marketDirection").className = direction === "bullish" ? "ok" : direction === "bearish" ? "danger-text" : "warn";
        $("marketRisk").textContent = riskLabels[risk] || risk;
        $("marketRisk").className = risk === "high" ? "danger-text" : risk === "elevated" ? "warn" : "ok";
        $("marketSizeMultiplier").textContent = `${Math.round(Number(strategy.position_size_multiplier ?? 1) * 100)}%`;
        $("marketSourceCount").textContent = `${data.running_sources || 0}/${Math.max(Number(data.configured_sources || 0), 1)} 정상`;
        if ($("marketDartState")) {
          const filingCount = Number(strategy.dart_filing_count || 0);
          const blockedCount = Number(strategy.dart_high_risk_count || 0);
          const cautionCount = Array.isArray(strategy.dart_caution_codes) ? strategy.dart_caution_codes.length : 0;
          $("marketDartState").textContent = `${filingCount}건 · 차단 ${blockedCount}`;
          $("marketDartState").className = blockedCount > 0 ? "danger-text" : cautionCount > 0 ? "warn" : "ok";
        }
        const strategySummary = strategy.summary || premarket.summary || "전략 중립";
        $("marketStrategySummary").textContent = selectedMarket === "KR"
          ? `09:00 첫 국내 시세 확인 후 적용 · ${strategySummary}`
          : strategySummary;

        const headlines = (data.headlines || [])
          .filter((row) => selectedMarket === "KR" ? row.source === "dart" : row.source !== "dart")
          .slice()
          .sort((a, b) => String(b.time || "").localeCompare(String(a.time || "")))
          .slice(0, 10);
        $("marketHeadlineList").innerHTML = headlines.map((row) => {
          const title = escapeHtml(row.title || "-");
          const url = /^https?:\/\//i.test(String(row.url || "")) ? escapeHtml(row.url) : "";
          const linkedTitle = url ? `<a href="${url}" target="_blank" rel="noopener noreferrer">${title}</a>` : `<strong>${title}</strong>`;
          const sentimentClass = Number(row.sentiment || 0) > 0 ? "ok" : Number(row.sentiment || 0) < 0 ? "danger-text" : "muted";
          return `<div class="market-intelligence-item">${linkedTitle}<span><b class="${sentimentClass}">${escapeHtml(row.source_name || row.source || "-")}</b> · ${formatMarketDateTime(row.time || "", false)}</span></div>`;
        }).join("") || `<span class="muted">${selectedMarket === "KR" ? "최근 OpenDART 공시가 없습니다." : "최신 뉴스·SEC 공시가 없습니다."}</span>`;

        const currentTime = Date.now();
        const events = (data.events || []).filter((row) => new Date(row.time).getTime() >= currentTime - 15 * 60 * 1000).slice(0, 10);
        $("marketEventList").innerHTML = events.map((row) => {
          const important = Number(row.importance || 0) >= 4;
          return `<div class="market-intelligence-item ${important ? "important" : ""}"><strong>${escapeHtml(row.title || "-")}</strong><span>${escapeHtml(row.source_name || row.source || "-")} · ${formatMarketDateTime(row.time || "", false)}${important ? " · 주요" : ""}</span></div>`;
        }).join("") || `<span class="muted">예정된 주요 일정 없음</span>`;

        $("marketSourceList").innerHTML = (data.sources || []).map((source) => {
          const state = source.state || "error";
          const cls = state === "running" ? "running" : state === "not_configured" ? "waiting" : "stopped";
          return `<span class="market-source ${cls}"><i></i>${escapeHtml(source.name || source.key)} · ${escapeHtml(source.detail || state)}</span>`;
        }).join("");
      } catch (err) {
        $("marketIntelligenceState").textContent = err.error || "시장정보 조회 실패";
        $("marketIntelligenceState").className = "danger-text";
      }
    }

    function renderPortal(data) {
      const counts = data.counts || {};
      const total = data.total || {};
      const marketTotals = data.market_totals || [];
      $("portalState").textContent = data.time || "Updated";
      $("portalUsers").textContent = `${counts.active_users ?? 0}/${counts.users ?? 0}`;
      $("portalAccounts").textContent = counts.accounts ?? "-";
      $("portalReturn").textContent = marketTotals.length > 1
        ? marketTotals.map((row) => `${row.market} ${formatSignedPct(row.return_pct || 0)}`).join(" · ")
        : formatSignedPct(total.return_pct || 0);
      $("portalReturn").className = "";
      $("portalPnl").textContent = marketTotals.length > 1
        ? marketTotals.map((row) => `${row.market} ${formatSignedMoney(row.pnl || 0, row.currency)}`).join(" · ")
        : formatSignedMoney(total.pnl || 0);
      $("portalPnl").className = "";
      $("portalStrategies").innerHTML = (data.strategies || []).map((row) => {
        const cls = Number(row.return_pct || 0) >= 0 ? "ok" : "danger-text";
        return `
          <div class="portal-strategy-card">
            <strong>${row.name}</strong>
            <p>${row.description || ""}</p>
            <div class="portal-strategy-meta">
              <span>수익률 <b class="${cls}">${formatSignedPct(row.return_pct || 0)}</b></span>
              <span>손익 <b class="${cls}">${formatSignedMoney(row.pnl || 0, row.currency)}</b></span>
              <span>평가금 <b>${formatMoney(row.equity || 0, row.currency)}</b></span>
              <span>포지션 <b>${row.open_positions ?? 0}</b></span>
            </div>
          </div>
        `;
      }).join("") || `<span class="muted">전략 데이터 없음</span>`;
    }

    function renderAccountInfo(data = {}, liveAccounts = {}) {
      const counts = data.counts || {};
      const user = authState.user || {};
      $("accountInfoState").textContent = data.time || "Read only";
      $("accountInfoState").className = "muted";
      $("accountUser").textContent = user.username || "-";
      $("accountRole").textContent = user.role || "-";
      const paperAccounts = Object.values(data.broker_accounts || {}).filter((row) => row && row.environment === "mock");
      const liveRows = Object.values(liveAccounts || {}).filter(Boolean);
      $("accountPaperCount").textContent = `${paperAccounts.length}개`;
      $("accountLiveCount").textContent = `${liveRows.filter((row) => row.connected).length}개 연결`;

      const renderGroup = (title, subtitle, broker, live = false) => {
        const connected = Boolean(broker?.connected);
        const currency = broker?.currency || (broker?.market === "KR" ? "KRW" : "USD");
        const account = broker?.account || broker?.actual_account || broker?.actual_account_masked || "-";
        if (!broker) {
          return `<section class="account-balance-group ${live ? "live" : "paper"}"><div class="account-balance-head"><div><strong>${title}</strong><small>${subtitle}</small></div><span class="runtime-badge stopped">미연결</span></div><div class="account-balance-empty">조회 권한 또는 계좌 정보가 없습니다.</div></section>`;
        }
        const stateLabel = connected ? "연결됨" : "조회 실패";
        const stateClass = connected ? "running" : "stopped";
        const metrics = live && broker.market === "US" ? [
          ["달러 평가자산", formatMoney(broker.equity || 0, "USD")],
          ["USD 주문가능", formatMoney(broker.orderable_cash || 0, "USD")],
          ["원화 예수금", formatMoney(broker.krw_cash || 0, "KRW")],
          ["보유평가", formatMoney(broker.position_value || 0, "USD")],
          ["평가손익", formatSignedMoney(broker.total_pnl ?? broker.unrealized_pnl ?? 0, "USD")],
          ["보유종목", `${(broker.positions || []).length}개`],
        ] : [
          ["평가자산", formatMoney(broker.equity || 0, currency)],
          ["주문가능", formatMoney(broker.orderable_cash ?? broker.cash ?? 0, currency)],
          ["예수금", formatMoney(broker.deposit_balance ?? broker.cash ?? 0, currency)],
          ["보유평가", formatMoney(broker.position_value || 0, currency)],
          ["평가손익", formatSignedMoney(broker.total_pnl ?? broker.unrealized_pnl ?? 0, currency)],
          ["보유종목", `${(broker.positions || []).length}개`],
        ];
        return `<section class="account-balance-group ${live ? "live" : "paper"}">
          <div class="account-balance-head"><div><strong>${title}</strong><small>${subtitle} · ${escapeHtml(account)}</small></div><span class="runtime-badge ${stateClass}">${stateLabel}</span></div>
          ${connected ? `<div class="account-balance-metrics">${metrics.map(([label, value]) => `<div><span>${label}</span><b>${value}</b></div>`).join("")}</div>` : `<div class="account-balance-empty">${escapeHtml(broker.error || "계좌 잔고를 조회하지 못했습니다.")}</div>`}
        </section>`;
      };

      const paper = data.broker_accounts || {};
      $("accountInfoList").innerHTML = [
        renderGroup("키움 국내 모의계좌", "KRW · 모의투자", paper.KR, false),
        renderGroup("키움 미국 모의계좌", "USD · 모의투자", paper.US, false),
        renderGroup("키움 국내 실계좌", "KRW · 실거래", liveAccounts.KR, true),
        renderGroup("키움 미국 실계좌", "USD · 실거래", liveAccounts.US, true),
      ].join("");
    }

    async function loadUsers() {
      if (authState.user?.role !== "admin") return;
      try {
        const data = await api("/api/auth/users");
        renderUsers(data);
        $("adminState").textContent = `${data.users.length} users`;
      } catch (err) {
        $("adminState").textContent = err.error || "Admin error";
      }
    }

    function renderUsers(data) {
      const users = data.users || [];
      const pageEntries = Object.entries(data.pages || {});
      const actionEntries = Object.entries(data.actions || {});
      $("userAdminList").innerHTML = users.map((user) => {
        const disabled = user.role === "admin" ? "disabled" : "";
        const pageChecks = pageEntries.map(([key, label]) => permissionCheck(user, "pages", key, label, disabled)).join("");
        const actionChecks = actionEntries.map(([key, label]) => permissionCheck(user, "actions", key, label, disabled)).join("");
        return `
          <div class="user-admin-card" data-user-id="${user.id}">
            <div class="user-admin-head">
              <strong>${user.username}</strong>
              <select data-user-role ${user.id === authState.user?.id ? "disabled" : ""}>
                <option value="user" ${user.role === "user" ? "selected" : ""}>user</option>
                <option value="admin" ${user.role === "admin" ? "selected" : ""}>admin</option>
              </select>
              <label class="switch"><input type="checkbox" data-user-active ${user.active ? "checked" : ""} ${user.id === authState.user?.id ? "disabled" : ""}> active</label>
              <button data-save-user="${user.id}" class="primary">Save</button>
            </div>
            <div class="permission-grid"><div><h3>페이지</h3>${pageChecks}</div><div><h3>동작</h3>${actionChecks}</div></div>
          </div>
        `;
      }).join("") || `<span class="muted">No users</span>`;
      document.querySelectorAll("[data-save-user]").forEach((button) => {
        button.addEventListener("click", () => saveUserPermissions(button.dataset.saveUser));
      });
    }

    function permissionCheck(user, group, key, label, disabled) {
      const checked = user.role === "admin" || Boolean(user.permissions?.[group]?.[key]);
      return `<label class="permission-check"><input type="checkbox" data-permission-group="${group}" data-permission-key="${key}" ${checked ? "checked" : ""} ${disabled}> ${label}</label>`;
    }

    async function saveUserPermissions(userId) {
      const card = document.querySelector(`[data-user-id="${userId}"]`);
      if (!card) return;
      const permissions = {pages: {}, actions: {}};
      card.querySelectorAll("[data-permission-key]").forEach((item) => {
        permissions[item.dataset.permissionGroup][item.dataset.permissionKey] = item.checked;
      });
      const body = {
        id: Number(userId),
        role: card.querySelector("[data-user-role]").value,
        active: card.querySelector("[data-user-active]").checked,
        permissions
      };
      try {
        const data = await api("/api/auth/users", {method: "POST", body: JSON.stringify(body)});
        show(data, "User saved");
        await loadUsers();
      } catch (err) {
        show(err, "User save error");
      }
    }

    function metric(label, value, cls = "") {
      return `<div class="metric"><span>${label}</span><strong class="${cls}">${value}</strong></div>`;
    }

    function formatVolume(value) {
      const volume = Number(value);
      if (!Number.isFinite(volume)) return "-";
      if (volume >= 1_000_000_000) return `${(volume / 1_000_000_000).toFixed(2)}B`;
      if (volume >= 1_000_000) return `${(volume / 1_000_000).toFixed(2)}M`;
      if (volume >= 1_000) return `${(volume / 1_000).toFixed(1)}K`;
      return Math.round(volume).toLocaleString();
    }

    function formatMoney(value, currency = selectedMarket === "KR" ? "KRW" : "USD") {
      const number = Number(value);
      if (!Number.isFinite(number)) return "-";
      return new Intl.NumberFormat(currency === "KRW" ? "ko-KR" : "en-US", {
        style: "currency",
        currency,
        minimumFractionDigits: currency === "KRW" ? 0 : 2,
        maximumFractionDigits: currency === "KRW" ? 0 : 2
      }).format(number);
    }

    function formatSignedMoney(value, currency = selectedMarket === "KR" ? "KRW" : "USD") {
      const number = Number(value);
      if (!Number.isFinite(number)) return "-";
      return `${number >= 0 ? "+" : ""}${formatMoney(number, currency)}`;
    }

    function strategyName(accountId) {
      const names = {
        "paper-scalp": "scalp-fast",
        "paper-trend": "trend-protect",
        "paper-conservative": "conservative-one",
        "paper-breakout": "volume-breakout",
        "kr-paper-scalp": "scalp-fast",
        "kr-paper-trend": "trend-protect",
        "kr-paper-conservative": "conservative-one",
        "kr-paper-breakout": "volume-breakout"
      };
      return names[accountId] || accountId || "paper";
    }

    function strategyDetails(accountId) {
      const normalizedAccountId = String(accountId || "").replace(/^kr-/, "");
      const details = {
        "": {
          title: "전체 전략",
          lines: [
            "4개 전략 계좌의 합산 성과입니다.",
            "각 전략은 동일 유니버스에서 독립적으로 진입/청산합니다.",
            "한국은 전략별 1,000만원, 미국은 전략별 $10,000 기준입니다."
          ]
        },
        "paper-scalp": {
          title: "scalp-fast",
          lines: [
            "목표: 비용을 이길 수 있는 단타 수익 실현",
            "보유: 최대 2종목, 종목당 계좌의 20% 배분",
            "진입: VWAP 회복 HOT 롱, 확정 약세장은 HOT/UP 인버스 조기진입",
            "수익관리: +0.8%에서 50% 실현, 추가 +0.4% 상승 확인 시 1회 추가매수",
            "잔여 청산: -0.5% 손절 · 고점 대비 -0.35% · 최대 60분"
          ]
        },
        "paper-trend": {
          title: "trend-protect",
          lines: [
            "목표: 상승 추세는 길게 보유",
            "보유: 최대 2종목, +1.2%에서 50% 수익실현",
            "보호: 최고 수익 +0.4% 이후 순수익 +0.2% 보호선",
            "추세관리: 부분익절 후 추가 +0.4% 상승 확인 시 1회 추가매수",
            "손절 -0.6% · 최대 120분, 상승 중이면 리밸런싱 지연"
          ]
        },
        "paper-conservative": {
          title: "conservative-one",
          lines: [
            "목표: 강한 후보에 선별 집중",
            "보유: 최대 2종목, 종목당 계좌의 40% 배분",
            "진입: 최근 60분 +0.25%, 15분 +0.08% 이상",
            "수익관리: +0.8%에서 50% 실현, 추가 +0.4% 상승 확인 시 1회 추가매수",
            "트레일링: +0.6% 이후 고점 대비 -0.35% · 최대 90분"
          ]
        },
        "paper-breakout": {
          title: "volume-breakout",
          lines: [
            "목표: 거래량이 동반된 돌파 추세 포착",
            "진입: 거래량 1.1배 이상 + 5분 모멘텀 확인",
            "수익관리: +0.8%에서 50% 실현, 추가 +0.4% 상승 확인 시 1회 추가매수",
            "트레일링: +0.6% 이후 고점 대비 -0.4% · 최대 60분"
          ]
        },
        "kr-paper-breakout": {
          title: "volume-breakout · 국내 단일 전략",
          lines: [
            "선정: 국내 실행 로그 승률 1위(17회 청산 · 7승 · 41.18%)",
            "자금: 키움 모의계좌 1,000만원 통합 운용",
            "노출: 종목별 미수 한도 확인 후 최대 2배 · 개장 직후 최대 1.5배",
            "진입: 거래량 1.1배 이상 + 5분 모멘텀 확인",
            "수익관리: +0.8%에서 50% 실현 · 상승 지속 시 1회 추가매수 · 15:20 전량청산"
          ]
        }
      };
      const detail = details[String(accountId || "")] || details[normalizedAccountId] || {
        title: strategyName(accountId),
        lines: ["전략 상세 정보가 없습니다."]
      };
      if (String(accountId || "").startsWith("kr-")) {
        return {...detail, lines: [...detail.lines, "시장: 핵심 대형주·유동성 모멘텀·지수 헤지 · 15:20 KST 전량청산"]};
      }
      return detail;
    }

    function setMonitor(state, text) {
      monitorState = state;
      $("monitorBadge").className = `monitor ${state === "running" ? "running" : state === "error" ? "error" : ""}`;
      $("monitorBadge").title = text;
      $("monitorText").textContent = text;
    }

    function recordPrice(data) {
      const price = Number(data.price);
      if (!Number.isFinite(price)) return;
      const symbol = data.symbol;
      const volume = Number(data.volume);
      const points = chartSeries.get(symbol) || [];
      points.push({time: data.time, price, volume: Number.isFinite(volume) ? volume : null});
      while (points.length > 80) points.shift();
      chartSeries.set(symbol, points);
      activeChartSymbol = symbol;
      drawChart();
    }

    function replaceChart(symbol, points) {
      const normalized = points
        .filter((point) => Number.isFinite(Number(point.price)))
        .map((point) => {
          const volume = Number(point.volume);
          const open = Number(point.open);
          const high = Number(point.high);
          const low = Number(point.low);
          const close = Number(point.close ?? point.price);
          return {
            time: point.time,
            price: Number(point.price),
            open: Number.isFinite(open) ? open : null,
            high: Number.isFinite(high) ? high : null,
            low: Number.isFinite(low) ? low : null,
            close: Number.isFinite(close) ? close : Number(point.price),
            volume: Number.isFinite(volume) ? volume : null,
            session: point.session || null
          };
        });
      chartSeries.set(symbol, normalized);
      activeChartSymbol = symbol;
      hoverIndex = null;
      priceScrollManualUntil = 0;
      drawChart();
    }

    function targetItems() {
      const defaults = selectedMarket === "KR" ? KR_TARGETS : TARGETS;
      const base = defaults;
      const items = [];
      const seen = new Set();
      paperPositionsState.filter((position) => marketMatchesSymbol(position.symbol)).forEach((position) => {
        const symbol = position.symbol;
        if (!symbol || seen.has(symbol)) return;
        const baseItem = base.find((item) => item.symbol === symbol) || {};
        seen.add(symbol);
        items.push({symbol, exchange: position.exchange || baseItem.exchange || "YAHOO", name: position.name || baseItem.name || symbolNames.get(symbol) || "", held: true});
      });
      base.forEach((item) => {
        if (seen.has(item.symbol)) return;
        seen.add(item.symbol);
        items.push({...item, name: item.name || symbolNames.get(item.symbol) || ""});
      });
      return items;
    }

    function targetSymbols() {
      return targetItems().map((item) => item.symbol);
    }

    function targetExchange(symbol) {
      const item = targetItems().find((entry) => entry.symbol === symbol);
      return item ? item.exchange : selectedExchange;
    }

    function setActiveSymbol(symbol, exchange) {
      selectedSymbol = symbol;
      selectedExchange = exchange;
      schedulePersistUiState();
      $("detailSymbol").value = symbol;
      $("quoteExchange").value = exchange;
      document.querySelectorAll("#watchRows tr[data-symbol]").forEach((row) => {
        row.classList.toggle("active", row.dataset.symbol === symbol);
      });
    }

    function chartModeLabel() {
      if (chartMode === "tick") return "Tick";
      if (chartMode === "day") return "1D";
      return "1m";
    }

    function setChartMode(mode) {
      chartMode = mode;
      persistUiState();
      document.querySelectorAll("[data-chart-mode]").forEach((button) => {
        button.classList.toggle("active", button.dataset.chartMode === mode);
      });
      loadChart(true);
    }

    function updateChartTooltip(event) {
      const canvas = $("priceChart");
      const tooltip = $("chartTooltip");
      const points = chartSeries.get(activeChartSymbol) || [];
      if (!points.length) return;
      const rect = canvas.getBoundingClientRect();
      const x = event.clientX - rect.left;
      const padLeft = 54;
      const padRight = 16;
      const plotW = rect.width - padLeft - padRight;
      const ratio = Math.max(0, Math.min(1, (x - padLeft) / Math.max(plotW, 1)));
      hoverIndex = Math.round(ratio * (points.length - 1));
      const point = points[hoverIndex];
      tooltip.innerHTML = chartTooltipHtml(point);
      tooltip.style.display = "block";
      placeChartTooltip(tooltip, event);
      drawChart();
    }

    function placeChartTooltip(tooltip, event) {
      const margin = 8;
      const gap = 12;
      const width = tooltip.offsetWidth || 200;
      const height = tooltip.offsetHeight || 96;
      let left = event.clientX + gap;
      let top = event.clientY + gap;
      if (left + width + margin > window.innerWidth) left = event.clientX - width - gap;
      if (top + height + margin > window.innerHeight) top = event.clientY - height - gap;
      tooltip.style.left = `${Math.min(Math.max(margin, left), Math.max(margin, window.innerWidth - width - margin))}px`;
      tooltip.style.top = `${Math.min(Math.max(margin, top), Math.max(margin, window.innerHeight - height - margin))}px`;
    }

    function hideChartTooltip() {
      hoverIndex = null;
      $("chartTooltip").style.display = "none";
      drawChart();
    }

    function chartTooltipHtml(point) {
      const close = point.close ?? point.price;
      const lines = [
        `<strong>${formatMarketDateTime(point.time)} · ${selectedMarket === "KR" ? "KST" : "ET"}</strong>`,
        `<span>${selectedMarket === "KR" ? "종가" : "Close"} <b>${formatMarketPrice(close)}</b></span>`,
      ];
      if (point.open !== null || point.high !== null || point.low !== null) {
        lines.push(`<span>${selectedMarket === "KR" ? "시" : "O"} ${fmtPoint(point.open)} · ${selectedMarket === "KR" ? "고" : "H"} ${fmtPoint(point.high)} · ${selectedMarket === "KR" ? "저" : "L"} ${fmtPoint(point.low)}</span>`);
      }
      lines.push(`<span>${selectedMarket === "KR" ? "거래량" : "Volume"} ${formatVolume(point.volume)}</span>`);
      if (point.session) lines.push(`<span>${selectedMarket === "KR" ? "장 구분" : "Session"} ${point.session}</span>`);
      const position = activePosition();
      if (position) lines.push(`<span>${selectedMarket === "KR" ? "보유" : "Position"} ${formatQuantity(position.qty, 2)} @ ${formatMarketPrice(position.avg_entry)}</span>`);
      return lines.join("");
    }

    function fmtPoint(value) {
      return formatMarketPrice(value, false);
    }

    function formatAxisTime(value, mode = chartMode) {
      const date = new Date(value);
      if (Number.isNaN(date.getTime())) return "";
      if (mode === "day") {
        return date.toLocaleDateString(marketLocale(), {timeZone: marketTimeZone(), month: "2-digit", day: "2-digit"});
      }
      return date.toLocaleTimeString(marketLocale(), {timeZone: marketTimeZone(), hour: "2-digit", minute: "2-digit"});
    }

    function hourlyAxisMarks(points) {
      const marks = [];
      let previousHour = "";
      let previousDate = "";
      points.forEach((point, index) => {
        const date = new Date(point.time);
        if (Number.isNaN(date.getTime())) return;
        const dateKey = `${date.getFullYear()}-${date.getMonth()}-${date.getDate()}`;
        const hourKey = `${dateKey}-${date.getHours()}`;
        if (hourKey === previousHour) return;
        const hour = String(date.getHours()).padStart(2, "0");
        const month = String(date.getMonth() + 1).padStart(2, "0");
        const day = String(date.getDate()).padStart(2, "0");
        marks.push({index, label: dateKey !== previousDate ? `${month}/${day} ${hour}:00` : `${hour}:00`});
        previousHour = hourKey;
        previousDate = dateKey;
      });
      return marks;
    }

    function drawTimeAxis(ctx, points, xFor, y, alignTop = false, mode = chartMode) {
      if (!points.length) return;
      const marks = mode === "day"
        ? Array.from(new Set([
            0,
            Math.floor((points.length - 1) * 0.25),
            Math.floor((points.length - 1) * 0.5),
            Math.floor((points.length - 1) * 0.75),
            points.length - 1,
          ]))
            .filter((index) => index >= 0 && index < points.length)
            .map((index) => ({index, label: formatAxisTime(points[index].time, mode)}))
        : hourlyAxisMarks(points);
      ctx.fillStyle = "#667085";
      ctx.font = "11px system-ui";
      ctx.textBaseline = alignTop ? "top" : "alphabetic";
      marks.forEach(({index, label}) => {
        if (!label) return;
        const x = xFor(index);
        ctx.textAlign = index === 0 ? "left" : index === points.length - 1 ? "right" : "center";
        ctx.fillText(label, x, y);
        ctx.strokeStyle = "rgba(102, 112, 133, 0.32)";
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(x, alignTop ? y - 4 : y - 10);
        ctx.lineTo(x, alignTop ? y + 3 : y - 5);
        ctx.stroke();
      });
      ctx.textAlign = "left";
      ctx.textBaseline = "alphabetic";
    }

    function activePosition() {
      return paperPositionsState.find((position) => position.symbol === activeChartSymbol) || null;
    }

    function drawChart() {
      const canvas = $("priceChart");
      const ctx = canvas.getContext("2d");
      const points = chartSeries.get(activeChartSymbol) || [];
      const scroll = $("priceChartScroll");
      if (scroll) {
        const pointWidth = chartMode === "tick" ? 5 : chartMode === "day" ? 14 : 7;
        const targetWidth = Math.max(scroll.clientWidth, Math.min(6000, 120 + points.length * pointWidth));
        canvas.style.width = `${targetWidth}px`;
      }
      const dpr = window.devicePixelRatio || 1;
      const rect = canvas.getBoundingClientRect();
      canvas.width = Math.max(1, Math.floor(rect.width * dpr));
      canvas.height = Math.max(1, Math.floor(rect.height * dpr));
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

      const width = rect.width;
      const height = rect.height;
      ctx.clearRect(0, 0, width, height);
      const pad = {left: 54, right: 16, top: 18, bottom: 30};
      const gap = 20;
      const volumeHeight = Math.max(54, Math.floor((height - pad.top - pad.bottom) * 0.26));
      const priceBottom = height - pad.bottom - volumeHeight - gap;
      const volumeTop = priceBottom + gap;
      ctx.strokeStyle = "#d7dde5";
      ctx.lineWidth = 1;
      ctx.beginPath();
      for (let i = 0; i < 4; i += 1) {
        const y = pad.top + ((priceBottom - pad.top) * i / 3);
        ctx.moveTo(pad.left, y);
        ctx.lineTo(width - pad.right, y);
      }
      ctx.moveTo(pad.left, volumeTop);
      ctx.lineTo(width - pad.right, volumeTop);
      ctx.moveTo(pad.left, height - pad.bottom);
      ctx.lineTo(width - pad.right, height - pad.bottom);
      ctx.stroke();

      if (points.length === 0) {
        $("chartSymbol").textContent = "No data";
        $("chartLast").textContent = "-";
        $("chartLow").textContent = "-";
        $("chartHigh").textContent = "-";
        $("chartVolume").textContent = "-";
        ctx.fillStyle = "#667085";
        ctx.font = "14px system-ui";
        ctx.fillText("Start monitoring or click a target stock.", pad.left, height / 2);
        return;
      }

      const prices = points.flatMap((p) => [p.high, p.low, p.close, p.price].map(Number).filter(Number.isFinite));
      const min = Math.min(...prices);
      const max = Math.max(...prices);
      const range = Math.max(max - min, 0.01);
      const volumes = points.map((p) => Number(p.volume)).filter(Number.isFinite);
      const maxVolume = Math.max(...volumes, 0);
      const plotW = width - pad.left - pad.right;
      const plotH = priceBottom - pad.top;
      const xFor = (index) => pad.left + (points.length === 1 ? plotW : plotW * index / (points.length - 1));
      const yFor = (price) => pad.top + plotH - ((price - min) / range) * plotH;

      ctx.fillStyle = "#667085";
      ctx.font = "12px system-ui";
      ctx.fillText(formatMarketPrice(max, false), 8, pad.top + 4);
      ctx.fillText(formatMarketPrice(min, false), 8, priceBottom);
      ctx.fillText("Vol", 8, volumeTop + 12);
      if (maxVolume > 0) ctx.fillText(formatVolume(maxVolume), 8, height - pad.bottom);

      const barW = Math.max(2, Math.min(10, plotW / Math.max(points.length, 1) * 0.62));
      points.forEach((point, index) => {
        const volume = Number(point.volume);
        if (!Number.isFinite(volume) || maxVolume <= 0) return;
        const x = xFor(index);
        const barH = Math.max(1, (volume / maxVolume) * volumeHeight);
        const open = Number(point.open ?? points[Math.max(0, index - 1)].price);
        const close = Number(point.close ?? point.price);
        ctx.fillStyle = close >= open ? "rgba(15, 118, 110, 0.38)" : "rgba(180, 35, 24, 0.34)";
        ctx.fillRect(x - barW / 2, height - pad.bottom - barH, barW, barH);
      });

      const hasOhlc = points.some((point) => point.open !== null && point.high !== null && point.low !== null && point.close !== null);
      if (hasOhlc && chartMode !== "tick") {
        const candleW = Math.max(3, Math.min(14, plotW / Math.max(points.length, 1) * 0.62));
        points.forEach((point, index) => {
          const open = Number(point.open);
          const high = Number(point.high);
          const low = Number(point.low);
          const close = Number(point.close ?? point.price);
          if (![open, high, low, close].every(Number.isFinite)) return;
          const x = xFor(index);
          const up = close >= open;
          const color = up ? "#0f766e" : "#b42318";
          const bodyTop = yFor(Math.max(open, close));
          const bodyBottom = yFor(Math.min(open, close));
          ctx.strokeStyle = color;
          ctx.fillStyle = up ? "rgba(15, 118, 110, 0.72)" : "rgba(180, 35, 24, 0.72)";
          ctx.lineWidth = 1.25;
          ctx.beginPath();
          ctx.moveTo(x, yFor(high));
          ctx.lineTo(x, yFor(low));
          ctx.stroke();
          ctx.fillRect(x - candleW / 2, bodyTop, candleW, Math.max(2, bodyBottom - bodyTop));
        });
      } else {
        const gradient = ctx.createLinearGradient(0, pad.top, 0, priceBottom);
        gradient.addColorStop(0, "rgba(15, 118, 110, 0.24)");
        gradient.addColorStop(1, "rgba(15, 118, 110, 0.02)");
        ctx.beginPath();
        points.forEach((point, index) => {
          const x = xFor(index);
          const y = yFor(point.close ?? point.price);
          if (index === 0) ctx.moveTo(x, y);
          else ctx.lineTo(x, y);
        });
        ctx.lineTo(xFor(points.length - 1), priceBottom);
        ctx.lineTo(xFor(0), priceBottom);
        ctx.closePath();
        ctx.fillStyle = gradient;
        ctx.fill();

        ctx.beginPath();
        points.forEach((point, index) => {
          const x = xFor(index);
          const y = yFor(point.close ?? point.price);
          if (index === 0) ctx.moveTo(x, y);
          else ctx.lineTo(x, y);
        });
        ctx.strokeStyle = "#0f766e";
        ctx.lineWidth = 2;
        ctx.stroke();
      }

      const position = activePosition();
      if (position) {
        const entry = Number(position.avg_entry);
        if (Number.isFinite(entry) && entry >= min && entry <= max) {
          const entryY = yFor(entry);
          ctx.strokeStyle = "#1d4ed8";
          ctx.lineWidth = 1.5;
          ctx.setLineDash([6, 5]);
          ctx.beginPath();
          ctx.moveTo(pad.left, entryY);
          ctx.lineTo(width - pad.right, entryY);
          ctx.stroke();
          ctx.setLineDash([]);
          ctx.fillStyle = "#1d4ed8";
          ctx.font = "12px system-ui";
          ctx.fillText(`${selectedMarket === "KR" ? "보유" : "Position"} ${paperSymbolText(position)} ${formatQuantity(position.qty, 2)} @ ${formatMarketPrice(entry, false)}`, pad.left + 8, Math.max(pad.top + 14, entryY - 8));
        }
      }

      const last = points[points.length - 1];
      const lastX = xFor(points.length - 1);
      const lastY = yFor(last.close ?? last.price);
      ctx.fillStyle = "#0f766e";
      ctx.beginPath();
      ctx.arc(lastX, lastY, 4, 0, Math.PI * 2);
      ctx.fill();

      if (hoverIndex !== null && points[hoverIndex]) {
        const point = points[hoverIndex];
        const x = xFor(hoverIndex);
        const y = yFor(point.close ?? point.price);
        ctx.strokeStyle = "rgba(29, 78, 216, 0.45)";
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(x, pad.top);
        ctx.lineTo(x, height - pad.bottom);
        ctx.stroke();
        ctx.fillStyle = "#1d4ed8";
        ctx.beginPath();
        ctx.arc(x, y, 4, 0, Math.PI * 2);
        ctx.fill();
      }

      drawTimeAxis(ctx, points, xFor, height - 9);
      $("chartSymbol").textContent = `${symbolDisplayText(activeChartSymbol)} · ${chartModeLabel()} · ${points.length} points`;
      $("chartLast").textContent = formatMarketPrice(last.close ?? last.price);
      $("chartLow").textContent = formatMarketPrice(min);
      $("chartHigh").textContent = formatMarketPrice(max);
      $("chartVolume").textContent = formatVolume(last.volume);
      followLatestScroll(scroll, priceScrollManualUntil);
    }

    function renderRealtimeRows(ticks) {
      const tickMap = new Map(ticks.map((tick) => [tick.symbol, tick]));
      const positionMap = new Map(paperPositionsState.map((position) => [position.symbol, position]));
      $("watchRows").innerHTML = targetItems().map((item) => {
        const tick = tickMap.get(item.symbol);
        const position = positionMap.get(item.symbol);
        const held = Boolean(position);
        const name = item.name || tick?.name || position?.name || symbolNames.get(item.symbol) || "";
        const price = tick?.price ?? "-";
        const volume = formatVolume(tick?.volume);
        const session = tick?.session || "unknown";
        const updated = tick?.time ? formatMarketDateTime(tick.time, true) : "-";
        const strategy = held ? (position.strategy_snapshot?.strategy || "paper strategy") : "";
        const source = tick?.exchange || item.exchange;
        const positionDetail = held
          ? `<span>${strategy}</span><span>${source}</span><span>${selectedMarket === "KR" ? "수량" : "qty"} ${formatQuantity(position.qty, 2)} · ${selectedMarket === "KR" ? "평균" : "avg"} ${formatMarketPrice(position.avg_entry)}</span><span class="${Number(position.return_pct || 0) >= 0 ? "ok" : "danger-text"}">${formatSignedPct(position.return_pct || 0)}</span>`
          : `<span>${source}</span>`;
        return `
          <tr data-symbol="${item.symbol}" data-exchange="${item.exchange}" class="${item.symbol === selectedSymbol ? "active" : ""} ${held ? "held-position" : ""}">
            <td>${symbolLabel(item.symbol, name)}${held ? `<span class="position-pill">HELD</span>` : ""}</td>
            <td>${Number.isFinite(Number(price)) ? formatMarketPrice(price) : price}</td>
            <td>${volume}</td>
            <td><span class="session-pill ${session}">${session}</span></td>
            <td>${updated}</td>
            <td><div class="position-detail">${positionDetail}</div></td>
          </tr>
        `;
      }).join("");
      document.querySelectorAll("#watchRows tr[data-symbol]").forEach((row) => {
        row.addEventListener("click", () => selectSymbol(row.dataset.symbol, row.dataset.exchange));
        row.addEventListener("mousemove", (event) => showQuoteTooltip(event, row.dataset.symbol, row.dataset.exchange));
        row.addEventListener("mouseleave", hideQuoteTooltip);
      });
    }

    function showQuoteTooltip(event, symbol, exchange) {
      const tooltip = $("quoteTooltip");
      if (!tooltip) return;
      const tick = latestRealtimeTicks.find((row) => row.symbol === symbol) || {};
      const target = targetItems().find((row) => row.symbol === symbol) || {};
      const position = paperPositionsState.find((row) => row.symbol === symbol);
      const name = target.name || tick.name || position?.name || "";
      const price = Number(tick.price);
      const volume = Number(tick.volume);
      const updated = tick.time ? `${formatMarketDateTime(tick.time)} ${selectedMarket === "KR" ? "KST" : "ET"}` : "-";
      const session = tick.session || "unknown";
      const source = tick.exchange || exchange || "-";
      const lines = [
        selectedMarket === "KR" && name ? `<strong>${name}</strong>` : `<strong>${symbol}${name ? ` · ${name}` : ""}</strong>`,
        `<span>현재가 <b>${Number.isFinite(price) ? formatMarketPrice(price) : "-"}</b></span>`,
        `<span>거래량 <b>${Number.isFinite(volume) ? formatVolume(volume) : "-"}</b></span>`,
        `<span>세션 <b>${session}</b> · 출처 <b>${source}</b></span>`,
        `<span>업데이트 <b>${updated}</b></span>`
      ];
      if (position) {
        const pnlClass = Number(position.position_pnl || 0) >= 0 ? "ok" : "danger-text";
        const strategy = position.strategy_snapshot?.strategy || strategyName(position.account_id);
        lines.push(`<span>보유 <b>${formatQuantity(position.qty, 2)}</b> · 평균 <b>${formatMarketPrice(position.avg_entry)}</b></span>`);
        lines.push(`<span>매수총액 <b>${formatMoney(Number(position.qty || 0) * Number(position.avg_entry || 0))}</b></span>`);
        lines.push(`<span>전략 <b>${strategy}</b> · 계좌 <b>${strategyName(position.account_id)}</b></span>`);
        lines.push(`<span>손익 <b class="${pnlClass}">${formatSignedMoney(position.position_pnl || 0)} (${formatSignedPct(position.return_pct || 0)})</b></span>`);
      } else {
        lines.push(`<span>보유 상태 <b>미보유</b></span>`);
      }
      tooltip.innerHTML = lines.join("");
      tooltip.style.display = "block";
      const margin = 14;
      const width = tooltip.offsetWidth || 260;
      const height = tooltip.offsetHeight || 150;
      let left = event.clientX + margin;
      let top = event.clientY + margin;
      if (left + width + margin > window.innerWidth) left = event.clientX - width - margin;
      if (top + height + margin > window.innerHeight) top = event.clientY - height - margin;
      tooltip.style.left = `${Math.max(margin, left)}px`;
      tooltip.style.top = `${Math.max(margin, top)}px`;
    }

    function hideQuoteTooltip() {
      const tooltip = $("quoteTooltip");
      if (tooltip) {
        tooltip.style.display = "none";
        tooltip.classList.remove("chart-preview");
      }
    }

    // Position/trade rows are rebuilt whenever the account is refreshed. Bind
    // the hover behavior to the newly-created symbol element each time, and
    // use Pointer Events so mouse, trackpad, stylus, and tablet pointers all
    // open the same detail + chart preview. The title is a native fallback.
    function bindPaperSymbolTooltip(item, show, hide) {
      if (!item || item.dataset.paperTooltipBound === "1") return;
      item.dataset.paperTooltipBound = "1";
      item.title = item.title || "상세정보·차트 보기";
      const clear = hide || (() => {
        activePositionTooltipKey = "";
        hideQuoteTooltip();
      });
      if (window.PointerEvent) {
        item.addEventListener("pointerenter", show);
        item.addEventListener("pointermove", show);
        item.addEventListener("pointerleave", clear);
        // A tap on a touch-only tablet should still reveal the same preview.
        item.addEventListener("pointerdown", (event) => {
          if (event.pointerType === "touch") show(event);
        });
      } else {
        item.addEventListener("mouseenter", show);
        item.addEventListener("mousemove", show);
        item.addEventListener("mouseleave", clear);
      }
    }

    function placeFloatingTooltip(tooltip, event, fallbackWidth = 260, fallbackHeight = 150) {
      const margin = 14;
      const width = tooltip.offsetWidth || fallbackWidth;
      const height = tooltip.offsetHeight || fallbackHeight;
      let left = event.clientX + margin;
      let top = event.clientY + margin;
      if (left + width + margin > window.innerWidth) left = event.clientX - width - margin;
      if (top + height + margin > window.innerHeight) top = event.clientY - height - margin;
      tooltip.style.left = `${Math.max(margin, left)}px`;
      tooltip.style.top = `${Math.max(margin, top)}px`;
    }

    function updateSelectedPrice(ticks) {
      return;
    }

    async function refreshRealtime() {
      const requestedMarket = selectedMarket;
      const symbols = targetSymbols().join(",");
      const data = await api(`/api/realtime/latest?symbols=${encodeURIComponent(symbols)}`);
      if (requestedMarket !== selectedMarket) return [];
      const ticks = (data.ticks || []).filter((tick) => marketMatchesSymbol(tick.symbol, requestedMarket));
      ticks.forEach((tick) => {
        if (tick.name) {
          symbolNames.set(tick.symbol, tick.name);
          const comparable = String(tick.symbol || "").toUpperCase().replace(/\.(KS|KQ)$/, "").replace(/^A(?=[0-9A-Z]{6}$)/, "");
          if (comparable) symbolNames.set(comparable, tick.name);
        }
      });
      latestRealtimeTicks = ticks;
      renderRealtimeRows(ticks);
      updateSelectedPrice(ticks);
      show({
        provider: data.provider,
        time: data.time,
        selected: selectedSymbol,
        ticks: ticks.length
      }, "Realtime");
      return ticks;
    }

    async function refreshTradingDashboard({loading = true} = {}) {
      if (!isTradingTab()) return;
      const requestedMarket = selectedMarket;
      try {
        if (loading) await refreshPaper();
        else await refreshPaper({loading: false});
        if (requestedMarket !== selectedMarket) return;
        setMonitor("running", "계좌·전략 동기화");
      } catch (err) {
        if (requestedMarket !== selectedMarket) return;
        setMonitor("error", "Dashboard error");
        show(err, "Dashboard error");
      }
    }

    async function startWatch() {
      stopWatch();
      setMonitor("running", "계좌·전략 동기화");
      await refreshTradingDashboard();
      timer = setInterval(() => refreshTradingDashboard({loading: false}), Math.max(Number($("interval").value || 10), 2) * 1000);
    }

    function stopWatch() {
      if (timer) clearInterval(timer);
      timer = null;
      if (monitorState === "running") setMonitor("idle", "Stopped");
    }

    function selectSymbol(symbol, exchange) {
      setActiveSymbol(symbol, exchange || targetExchange(symbol));
      loadChart(true);
    }

    async function loadChart(showOutput = true) {
      const requestedMarket = selectedMarket;
      const detailSymbol = $("detailSymbol").value.trim();
      const symbol = selectedSymbol || (marketMatchesSymbol(detailSymbol, requestedMarket) ? detailSymbol : "") || targetSymbols()[0];
      const exchange = selectedExchange || $("quoteExchange").value;
      if (!symbol || !marketMatchesSymbol(symbol, requestedMarket)) return;
      try {
        const chartName = symbolNames.get(symbol.toUpperCase()) || "";
        $("chartSymbol").textContent = `${selectedMarket === "KR" && chartName ? chartName : symbol.toUpperCase()} ${chartModeLabel()} loading`;
        const data = await api(`/api/chart?symbol=${encodeURIComponent(symbol)}&exchange=${exchange}&type=${chartMode}&limit=2000`);
        if (requestedMarket !== selectedMarket || !marketMatchesSymbol(data.symbol, requestedMarket) || (selectedSymbol && symbol !== selectedSymbol)) return;
        replaceChart(data.symbol, data.points || []);
        lastChartLoad = Date.now();
        if (showOutput) {
          show({
            symbol: data.symbol,
            provider: data.provider,
            chart_type: data.chart_type,
            points: (data.points || []).length,
            first: (data.points || [])[0],
            last: (data.points || [])[Math.max((data.points || []).length - 1, 0)]
          }, "Chart");
        }
      } catch (err) {
        if (requestedMarket !== selectedMarket) return;
        setMonitor("error", "Chart error");
        show(err, "Chart error");
      }
    }

    function formatPct(value) {
      if (value === null || value === undefined) return "-";
      return `${Number(value).toFixed(2)}%`;
    }

    function formatSignedPct(value) {
      const number = Number(value);
      if (!Number.isFinite(number)) return "-";
      return `${number >= 0 ? "+" : ""}${number.toFixed(2)}%`;
    }

    async function refreshPaper({loading = true} = {}) {
      const requestedMarket = selectedMarket;
      try {
        if (!paperTradeDate) paperTradeDate = marketDateValue(requestedMarket);
        const data = await api(`/api/paper/status?market=${requestedMarket}&date=${encodeURIComponent(paperTradeDate)}`, {loading});
        if (requestedMarket !== selectedMarket) return;
        paperTradeDate = data.trade_date || paperTradeDate;
        configureTradeDateInput(
          "paperTradeDate",
          "paperTradeDateState",
          paperTradeDate,
          data.trade_dates || [],
          async (value) => { paperTradeDate = value; persistUiState(); await refreshPaper(); },
          requestedMarket,
        );
        latestPaperState = data;
        renderEngineActivityBoard(latestSystemServices);
        paperPositionsState = (data.positions || []).filter((position) => marketMatchesSymbol(position.symbol, requestedMarket));
        paperAccountsState = data.accounts || [];
        if (selectedPaperAccount && !paperAccountsState.some((row) => row.account_id === selectedPaperAccount)) {
          selectedPaperAccount = "";
          selectedReturnSymbol = "";
          persistUiState();
        }
        capturePaperChanges(data);
        if (latestRealtimeTicks.length) renderRealtimeRows(latestRealtimeTicks);
        renderStrategyTabs(data);
        renderPaperSummary(data);
        drawChart();
        await refreshPaperReturns(loading);
        restoreUiScrolls();
      } catch (err) {
        $("paperState").textContent = "키움 모의투자 조회 오류";
      }
    }

    function filteredPaperPositions() {
      if (!selectedPaperAccount) return paperPositionsState;
      return paperPositionsState.filter((position) => position.account_id === selectedPaperAccount);
    }

    function filteredPaperTrades(trades) {
      if (!selectedPaperAccount) return trades || [];
      return (trades || []).filter((trade) => trade.account_id === selectedPaperAccount);
    }

    function brokerPaperPositions(data) {
      const broker = data.broker_account || {};
      return (broker.positions || []).map((row) => ({
        account_id: "kiwoom-mock-broker",
        broker_position: true,
        symbol: row.symbol || "",
        name: paperSymbolName(row),
        qty: Number(row.quantity || 0),
        avg_entry: Number(row.avg_price || 0),
        current_price: Number(row.current_price || row.avg_price || 0),
        market_value: Number(row.market_value || 0),
        position_pnl: Number(row.unrealized_pnl || 0),
        return_pct: Number(row.return_pct || 0),
        opened_at: null
      }));
    }

    function comparablePaperSymbol(symbol) {
      return String(symbol || "").toUpperCase().replace(/\.(KS|KQ)$/, "").replace(/^A(?=[0-9A-Z]{6}$)/, "");
    }

    function comparableOrderNumber(orderNumber) {
      return String(orderNumber || "").replace(/^0+/, "");
    }

    function strategyBrokerTrades(data, accountId) {
      const orderAccounts = new Map();
      (data.broker_orders || [])
        .filter((order) => Number(order.filled_quantity || 0) > 0 || ["PARTIAL", "PARTIALLY_FILLED", "FILLED"].includes(String(order.status || "").toUpperCase()))
        .forEach((order) => {
          (order.order_numbers?.length ? order.order_numbers : [order.order_no])
            .filter(Boolean)
            .forEach((orderNumber) => orderAccounts.set(comparableOrderNumber(orderNumber), order.account_id));
        });
      return (data.broker_account?.trades || []).filter((trade) => (
        orderAccounts.get(comparableOrderNumber(trade.order_no)) === accountId
      ));
    }

    function strategyBrokerPositionsRaw(data, accountId) {
      const inventory = new Map();
      strategyBrokerTrades(data, accountId)
        .slice()
        .sort((left, right) => String(left.time || "").localeCompare(String(right.time || "")))
        .forEach((trade) => {
          const key = comparablePaperSymbol(trade.symbol);
          const signed = Number(trade.qty || 0) * (trade.side === "BUY" ? 1 : -1);
          inventory.set(key, Math.max(0, Number(inventory.get(key) || 0) + signed));
        });
      return brokerPaperPositions(data).flatMap((position) => {
        const actualQty = Number(position.qty || 0);
        const allocatedQty = Math.min(actualQty, Number(inventory.get(comparablePaperSymbol(position.symbol)) || 0));
        if (allocatedQty <= 0 || actualQty <= 0) return [];
        const fraction = allocatedQty / actualQty;
        return [{
          ...position,
          account_id: accountId,
          qty: allocatedQty,
          market_value: Number(position.market_value || 0) * fraction,
          position_pnl: Number(position.position_pnl || 0) * fraction
        }];
      });
    }

    function strategyBrokerAllocations(data) {
      const accounts = data.accounts || [];
      const brokerPositions = brokerPaperPositions(data);
      const rawPositions = new Map(accounts.map((account) => [account.account_id, strategyBrokerPositionsRaw(data, account.account_id)]));
      const actualBySymbol = new Map(brokerPositions.map((position) => [comparablePaperSymbol(position.symbol), position]));
      const rawBySymbol = new Map();
      rawPositions.forEach((positions, accountId) => positions.forEach((position) => {
        const key = comparablePaperSymbol(position.symbol);
        if (!rawBySymbol.has(key)) rawBySymbol.set(key, []);
        rawBySymbol.get(key).push({accountId, position});
      }));

      const allocatedPositions = new Map(accounts.map((account) => [account.account_id, []]));
      rawBySymbol.forEach((rows, symbol) => {
        const actual = actualBySymbol.get(symbol);
        const rawQty = rows.reduce((total, row) => total + Number(row.position.qty || 0), 0);
        const actualQty = Number(actual?.qty || 0);
        const scale = rawQty > 0 && actualQty > 0 ? Math.min(1, actualQty / rawQty) : 0;
        rows.forEach(({accountId, position}) => {
          const qty = Number(position.qty || 0) * scale;
          if (qty <= 0) return;
          const fraction = Number(position.qty || 0) ? qty / Number(position.qty || 0) : 0;
          allocatedPositions.get(accountId).push({
            ...position,
            qty,
            market_value: Number(position.market_value || 0) * fraction,
            position_pnl: Number(position.position_pnl || 0) * fraction
          });
        });
      });

      const rawPerformance = new Map();
      let rawCashTotal = 0;
      let totalStart = 0;
      accounts.forEach((account) => {
        const trades = strategyBrokerTrades(data, account.account_id);
        const start = Number(account.starting_cash || 0);
        const realized = trades.reduce((total, trade) => total + Number(trade.realized_pnl || 0), 0);
        const openCost = (rawPositions.get(account.account_id) || []).reduce(
          (total, position) => total + Number(position.qty || 0) * Number(position.avg_entry || 0),
          0,
        );
        // Turnover is not P/L.  Cash is the starting allocation less the
        // cost basis still held, plus realized P/L; this prevents frequent
        // BUY orders from rendering as an artificial large loss.
        const cash = Math.max(0, start + realized - openCost);
        rawCashTotal += cash;
        totalStart += start;
        rawPerformance.set(account.account_id, {account, trades, start, cash, realized});
      });
      const allocatedPositionValue = [...allocatedPositions.values()].flat().reduce((total, position) => total + Number(position.market_value || 0), 0);
      const brokerEquity = Number(data.broker_account?.equity || 0);
      const cashAdjustment = (brokerEquity - allocatedPositionValue - rawCashTotal);
      const result = new Map();
      rawPerformance.forEach(({trades, start, cash, realized}, accountId) => {
        const positions = allocatedPositions.get(accountId) || [];
        const adjustedCash = Math.max(0, cash + (totalStart ? cashAdjustment * start / totalStart : 0));
        const positionValue = positions.reduce((total, position) => total + Number(position.market_value || 0), 0);
        const unrealized = positions.reduce((total, position) => total + Number(position.position_pnl || 0), 0);
        const equity = adjustedCash + positionValue;
        const totalPnl = equity - start;
        result.set(accountId, {
          start,
          cash: adjustedCash,
          realized,
          positionValue,
          unrealized,
          equity,
          totalPnl,
          returnPct: start ? (totalPnl / start) * 100 : 0,
          positions,
          trades
        });
      });
      return result;
    }

    function strategyBrokerPositions(data, accountId) {
      const canonical = data.broker_strategy_positions?.[accountId];
      if (Array.isArray(canonical)) return canonical;
      return strategyBrokerAllocations(data).get(accountId)?.positions || [];
    }

    function strategyBrokerPerformance(data, accountId) {
      const metrics = data.broker_strategy_metrics?.[accountId];
      if (metrics) {
        return {
          start: Number(metrics.starting_equity || 0),
          cash: Number(metrics.cash || 0),
          realized: Number(metrics.realized_pnl || 0),
          positionValue: Number(metrics.position_value || 0),
          unrealized: Number(metrics.unrealized_pnl || 0),
          equity: Number(metrics.equity || 0),
          totalPnl: Number(metrics.total_pnl || 0),
          returnPct: Number(metrics.return_pct || 0),
          positions: strategyBrokerPositions(data, accountId),
          trades: strategyBrokerTrades(data, accountId)
        };
      }
      return strategyBrokerAllocations(data).get(accountId) || {
        start: 0, cash: 0, realized: 0, positionValue: 0, unrealized: 0,
        equity: 0, totalPnl: 0, returnPct: 0, positions: [], trades: []
      };
    }

    function tradePriceCell(row) {
      const price = formatMarketPrice(row.price);
      if (row.side !== "SELL") return price;
      const qty = Number(row.qty || 0);
      const hasRealizedPnl = row.realized_pnl !== null && row.realized_pnl !== undefined;
      const pnl = hasRealizedPnl ? Number(row.realized_pnl) : null;
      const derivedEntry = qty && pnl !== null ? Number(row.price || 0) - (pnl / qty) : null;
      const entryValue = row.entry_price ?? derivedEntry;
      const entry = entryValue === null || entryValue === undefined
        ? "-"
        : formatMarketPrice(entryValue);
      const exit = formatMarketPrice(row.exit_price ?? row.price);
      return `<span class="trade-price-pair"><span><em>매수</em><b>${entry}</b></span><span><em>청산</em><b>${exit}</b></span></span>`;
    }

    function tradePnlCell(row) {
      if (row.side !== "SELL") return `<span class="muted">-</span>`;
      if (row.realized_pnl === null || row.realized_pnl === undefined) return `<span class="muted">-</span>`;
      const pnl = Number(row.realized_pnl || 0);
      const proceeds = Math.abs(Number(row.notional || 0));
      const costBasis = proceeds - pnl;
      const returnPct = row.return_pct !== null && row.return_pct !== undefined
        ? Number(row.return_pct)
        : (costBasis > 0 ? (pnl / costBasis) * 100 : 0);
      const cls = pnl >= 0 ? "ok" : "danger-text";
      return `<span class="${cls}">${formatSignedMoney(pnl)} <b>(${formatSignedPct(returnPct)})</b></span>`;
    }

    function accountPerformance(row, positions) {
      const start = Number(row.starting_cash || 0);
      const cash = Number(row.cash || 0);
      const realized = Number(row.realized_pnl || 0);
      const positionValue = positions.reduce((sum, position) => {
        return sum + Number(position.current_price ?? position.avg_entry ?? 0) * Number(position.qty || 0);
      }, 0);
      const unrealized = positions.reduce((sum, position) => sum + Number(position.position_pnl || 0), 0);
      const equity = cash + positionValue;
      const totalPnl = Number(row.realized_pnl || 0) + positions.reduce((sum, position) => sum + Number(position.position_pnl || 0), 0);
      const returnPct = start ? (totalPnl / start) * 100 : 0;
      return {start, cash, realized, positionValue, unrealized, equity, totalPnl, returnPct};
    }

    function tradeKey(row) {
      return [row.account_id || "", row.time || "", row.side || "", row.symbol || "", row.qty || 0, row.price || 0].join("|");
    }

    function positionKey(row) {
      return `${row.account_id || ""}|${row.symbol || ""}`;
    }

    function positionFingerprint(row) {
      return [row.qty || 0, row.avg_entry || 0, row.opened_at || ""].join("|");
    }

    function strategyFingerprint(account, positions) {
      const holdings = positions
        .map((row) => `${row.symbol}:${row.qty}:${row.avg_entry}`)
        .sort()
        .join(",");
      return [account.runtime_status || "stopped", account.trading_enabled !== false, account.cash || 0, account.realized_pnl || 0, holdings].join("|");
    }

    function capturePaperChanges(data) {
      const brokerConnected = Boolean(data.broker_account?.connected);
      const canonicalPositions = brokerConnected ? brokerPaperPositions(data) : (data.positions || []);
      const canonicalTrades = brokerConnected ? (data.broker_account.trades || []) : (data.trades || []);
      const strategies = new Set();
      const trades = new Set();
      const positions = new Set();
      (data.accounts || []).forEach((account) => {
        const accountPositions = brokerConnected
          ? strategyBrokerPositions(data, account.account_id)
          : (data.positions || []).filter((row) => row.account_id === account.account_id);
        const next = strategyFingerprint(account, accountPositions);
        const previous = previousStrategyFingerprints.get(account.account_id);
        if (previous !== undefined && previous !== next) strategies.add(account.account_id);
        previousStrategyFingerprints.set(account.account_id, next);
      });

      const nextTradeKeys = new Set(canonicalTrades.map(tradeKey));
      if (previousTradeKeys !== null) {
        nextTradeKeys.forEach((key) => {
          if (!previousTradeKeys.has(key)) trades.add(key);
        });
      }
      previousTradeKeys = nextTradeKeys;

      const nextPositionFingerprints = new Map(canonicalPositions.map((row) => [positionKey(row), positionFingerprint(row)]));
      if (previousPositionFingerprints !== null) {
        nextPositionFingerprints.forEach((fingerprint, key) => {
          if (previousPositionFingerprints.get(key) !== fingerprint) positions.add(key);
        });
      }
      previousPositionFingerprints = nextPositionFingerprints;
      paperChanges = {strategies, trades, positions};
    }

    function runtimeBadge(account) {
      const status = account.runtime_status || "stopped";
      const last = account.last_snapshot_at ? new Date(account.last_snapshot_at).toLocaleTimeString() : "응답 없음";
      const label = status === "running" ? "운용중" : status === "delayed" ? "지연" : status === "market_closed" ? "장 대기" : status === "off" ? "OFF" : "정지";
      return `<span class="runtime-badge ${status}" title="마지막 응답 ${last}"><span class="runtime-dot"></span>${label}</span>`;
    }

    function renderStrategyControl(accounts) {
      const control = $("strategyControl");
      const account = accounts.find((row) => row.account_id === selectedPaperAccount);
      if (!account) {
        control.hidden = true;
        return;
      }
      const enabled = account.trading_enabled !== false;
      control.hidden = false;
      $("strategyControlName").textContent = strategyName(account.account_id);
      $("strategyEnabledToggle").checked = enabled;
      $("strategyEnabledToggle").disabled = !hasAction("action.strategy_control");
      $("strategyEnabledLabel").textContent = enabled ? "ON" : "OFF";
      $("strategyControlState").textContent = account.runtime_status === "running" ? "운용중" : account.runtime_status === "delayed" ? "엔진 정상 · 응답 지연" : account.runtime_status === "market_closed" ? "엔진 정상 · 장 시간 대기" : account.runtime_status === "off" ? "사용자 정지" : "응답 정지";
      $("strategyControlState").className = account.runtime_status === "running" ? "ok" : account.runtime_status === "delayed" ? "warn" : account.runtime_status === "market_closed" ? "muted" : "danger-text";
    }

    function renderStrategyTabs(data) {
      const accounts = data.accounts || [];
      const totalStart = Number(data.account?.starting_cash || 0);
      const totalTradingPnl = Number(data.account?.realized_pnl || 0) + (data.positions || []).reduce((sum, position) => sum + Number(position.position_pnl || 0), 0);
      const internalTotalReturn = totalStart ? (totalTradingPnl / totalStart) * 100 : 0;
      const totalReturn = data.broker_account?.connected && data.broker_account?.return_pct != null
        ? Number(data.broker_account.return_pct)
        : internalTotalReturn;
      const tabs = [
        `<button class="strategy-tab ${selectedPaperAccount ? "" : "active"}" data-paper-account="">전체 (${formatSignedPct(totalReturn)})</button>`,
        ...accounts.map((row) => {
          const positions = data.broker_account?.connected
            ? strategyBrokerPositions(data, row.account_id)
            : paperPositionsState.filter((position) => position.account_id === row.account_id);
          const perf = data.broker_account?.connected
            ? strategyBrokerPerformance(data, row.account_id)
            : accountPerformance(row, positions);
          const changed = paperChanges.strategies.has(row.account_id) ? "change-flash" : "";
          return `<button class="strategy-tab ${selectedPaperAccount === row.account_id ? "active" : ""} ${changed}" data-paper-account="${row.account_id}">${strategyName(row.account_id)} (${formatSignedPct(perf.returnPct)}) ${runtimeBadge(row)}</button>`;
        })
      ];
      $("strategyTabs").innerHTML = tabs.join("");
      renderStrategyControl(accounts);
      document.querySelectorAll("[data-paper-account]").forEach((button) => {
        button.addEventListener("click", async () => {
          selectedPaperAccount = button.dataset.paperAccount || "";
          selectedReturnSymbol = "";
          returnScrollManualUntil = 0;
          persistUiState();
          renderPaperSummary(data);
          renderStrategyTabs(data);
          await refreshPaperReturns();
        });
        button.addEventListener("mousemove", (event) => showStrategyTooltip(event, button.dataset.paperAccount || ""));
        button.addEventListener("mouseleave", hideQuoteTooltip);
      });
    }

    async function updateStrategyEnabled() {
      const accountId = selectedPaperAccount;
      const toggle = $("strategyEnabledToggle");
      if (!accountId) return;
      const enabled = toggle.checked;
      toggle.disabled = true;
      $("strategyEnabledLabel").textContent = enabled ? "ON" : "OFF";
      $("strategyControlState").textContent = "변경 중";
      try {
        await api("/api/paper/strategy-state", {
          method: "POST",
          body: JSON.stringify({account_id: accountId, enabled})
        });
        await refreshPaper();
      } catch (err) {
        toggle.checked = !enabled;
        $("strategyEnabledLabel").textContent = !enabled ? "ON" : "OFF";
        $("strategyControlState").textContent = err.error || "변경 실패";
        toggle.disabled = !hasAction("action.strategy_control");
      }
    }

    function showStrategyTooltip(event, accountId) {
      const tooltip = $("quoteTooltip");
      if (!tooltip) return;
      const detail = strategyDetails(accountId);
      const account = accountId ? paperAccountsState.find((row) => row.account_id === accountId) : null;
      const positions = latestPaperState?.broker_account?.connected
        ? (accountId ? strategyBrokerPositions(latestPaperState, accountId) : brokerPaperPositions(latestPaperState))
        : (accountId ? paperPositionsState.filter((position) => position.account_id === accountId) : paperPositionsState);
      const perf = account
        ? (latestPaperState?.broker_account?.connected
          ? strategyBrokerPerformance(latestPaperState, accountId)
          : accountPerformance(account, positions))
        : null;
      const lines = [
        `<strong>${detail.title}</strong>`,
        ...detail.lines.map((line) => `<span>${line}</span>`)
      ];
      if (perf) {
        const cls = perf.totalPnl >= 0 ? "ok" : "danger-text";
        lines.push(`<span>현재 성과 <b class="${cls}">${formatSignedPct(perf.returnPct)}</b> · <b class="${cls}">${formatSignedMoney(perf.totalPnl)}</b></span>`);
      }
      if (positions.length) {
        lines.push(`<span>보유종목 <b>${positions.map(paperSymbolText).join(", ")}</b></span>`);
      }
      tooltip.innerHTML = lines.join("");
      tooltip.style.display = "block";
      const margin = 14;
      const width = tooltip.offsetWidth || 300;
      const height = tooltip.offsetHeight || 180;
      let left = event.clientX + margin;
      let top = event.clientY + margin;
      if (left + width + margin > window.innerWidth) left = event.clientX - width - margin;
      if (top + height + margin > window.innerHeight) top = event.clientY - height - margin;
      tooltip.style.left = `${Math.max(margin, left)}px`;
      tooltip.style.top = `${Math.max(margin, top)}px`;
    }

    function renderPaperSummary(data) {
      const brokerConnected = Boolean(data.broker_account?.connected);
      const positions = brokerConnected
        ? (selectedPaperAccount ? strategyBrokerPositions(data, selectedPaperAccount) : brokerPaperPositions(data))
        : filteredPaperPositions();
      const valuationPositions = positions;
      const trades = data.trade_source === "paper_ledger"
        ? filteredPaperTrades(data.trades)
        : brokerConnected
          ? (selectedPaperAccount ? strategyBrokerTrades(data, selectedPaperAccount) : (data.broker_account.trades || []))
          : filteredPaperTrades(data.trades);
      let summary;
      if (selectedPaperAccount) {
        const account = (data.accounts || []).find((row) => row.account_id === selectedPaperAccount) || {};
        summary = brokerConnected
          ? strategyBrokerPerformance(data, selectedPaperAccount)
          : accountPerformance(account, valuationPositions);
      } else if (data.broker_account?.connected) {
        const broker = data.broker_account;
        const equity = Number(broker.equity || 0);
        const totalPnl = Number(broker.total_pnl ?? broker.unrealized_pnl ?? 0);
        const starting = equity - totalPnl;
        summary = {
          start: starting,
          cash: Number(broker.cash || 0),
          settlementPending: Number(broker.settlement_pending || 0),
          positionValue: Number(broker.position_value || 0),
          equity,
          realized: Number(broker.realized_pnl || 0),
          unrealized: Number(broker.unrealized_pnl || 0),
          totalPnl,
          returnPct: broker.return_pct != null
            ? Number(broker.return_pct)
            : (starting ? (totalPnl / starting) * 100 : 0)
        };
      } else if (data.broker_account) {
        summary = {
          start: NaN,
          cash: NaN,
          settlementPending: NaN,
          positionValue: NaN,
          equity: NaN,
          realized: NaN,
          unrealized: NaN,
          totalPnl: NaN,
          returnPct: NaN
        };
      } else {
        const account = data.account || {};
        const snapshot = data.snapshot || {};
        const starting = Number(account.starting_cash || 0);
        const equity = Number(snapshot.equity ?? account.cash ?? 0);
        const totalPnl = Number(account.realized_pnl || 0) + valuationPositions.reduce((sum, position) => sum + Number(position.position_pnl || 0), 0);
        summary = {
          start: starting,
          cash: Number(account.cash || 0),
          settlementPending: 0,
          positionValue: Number(snapshot.position_value || 0),
          equity,
          realized: Number(account.realized_pnl || 0),
          unrealized: valuationPositions.reduce((sum, position) => sum + Number(position.position_pnl || 0), 0),
          totalPnl,
          returnPct: starting ? (totalPnl / starting) * 100 : 0
        };
      }
      const broker = data.broker_account || {};
      const balanceSource = broker.connected
        ? (selectedPaperAccount ? " · 키움 체결 기준 전략 배분" : " · 키움 통합계좌 잔고")
        : " · 전략별 내부 원장";
      const accountState = !selectedPaperAccount && broker.account_mismatch
        ? `HTS ${broker.expected_account || "-"} / REST ${broker.actual_account || "-"} 계좌 불일치`
        : `${selectedPaperAccount ? strategyName(selectedPaperAccount) : "전체"} · ${valuationPositions.length} open${balanceSource}`;
      $("paperState").textContent = `${data.time} · ${accountState}`;
      $("paperEquity").textContent = formatMoney(summary.equity);
      $("paperCashLabel").textContent = selectedPaperAccount && brokerConnected ? "전략 배분현금" : "주문가능금액";
      $("paperCash").textContent = formatMoney(summary.cash);
      $("paperSettlementPending").textContent = selectedPaperAccount
        ? "-"
        : (Number.isFinite(summary.settlementPending) ? formatMoney(summary.settlementPending) : "-");
      $("paperPositionValue").textContent = formatMoney(summary.positionValue);
      $("paperRealizedPnl").textContent = Number.isFinite(summary.realized)
        ? formatSignedMoney(summary.realized)
        : "-";
      $("paperUnrealizedPnl").textContent = Number.isFinite(summary.unrealized)
        ? formatSignedMoney(summary.unrealized)
        : "-";
      $("paperPnl").textContent = Number.isFinite(summary.totalPnl)
        ? `${summary.totalPnl >= 0 ? "+" : ""}${formatMoney(summary.totalPnl)} (${formatSignedPct(summary.returnPct || 0)})`
        : "-";
      $("paperRealizedPnl").className = Number.isFinite(summary.realized) ? (summary.realized >= 0 ? "ok" : "danger-text") : "";
      $("paperUnrealizedPnl").className = Number.isFinite(summary.unrealized) ? (summary.unrealized >= 0 ? "ok" : "danger-text") : "";
      $("paperPnl").className = Number.isFinite(summary.totalPnl) ? (summary.totalPnl >= 0 ? "ok" : "danger-text") : "";

      $("paperPositions").innerHTML = positions.length ? positions.map((row) => `
          <tr class="${paperChanges.positions.has(positionKey(row)) ? "change-flash" : ""}">
            <td><span class="position-symbol" data-position-account="${row.account_id}" data-position-symbol="${row.symbol}">${symbolLabel(row.symbol, paperSymbolName(row))}</span></td>
            <td>${formatQuantity(row.qty, 2)}</td>
            <td>${formatMarketPrice(row.avg_entry)}</td>
            <td>${formatMoney(Number(row.qty || 0) * Number(row.avg_entry || 0))}</td>
            <td>${formatMarketPrice(row.current_price ?? row.avg_entry)}</td>
            <td class="${Number(row.position_pnl || 0) >= 0 ? "ok" : "danger-text"}">${formatSignedMoney(row.position_pnl || 0)}</td>
            <td class="${Number(row.return_pct || 0) >= 0 ? "ok" : "danger-text"}">${formatSignedPct(row.return_pct || 0)}</td>
            <td>${row.broker_position ? "-" : formatMarketDateTime(row.opened_at, true)}</td>
            <td><button class="close-position" data-action-permission="action.close_position" ${hasAction("action.close_position") ? "" : "disabled"} data-close-account="${row.account_id}" data-close-symbol="${row.symbol}" title="현재가 기준으로 전량 수동청산">수동청산</button></td>
          </tr>
        `).join("") : `<tr><td colspan="9" class="muted">No open position</td></tr>`;
      document.querySelectorAll("[data-close-symbol]").forEach((button) => {
        button.addEventListener("click", () => closePaperPosition(button.dataset.closeAccount, button.dataset.closeSymbol));
      });
      document.querySelectorAll("[data-position-symbol]").forEach((item) => {
        bindPaperSymbolTooltip(
          item,
          (event) => showPositionChartTooltip(event, item.dataset.positionAccount, item.dataset.positionSymbol),
        );
      });
      $("paperTrades").innerHTML = trades.length ? trades.map((row, index) => `
          <tr class="${paperChanges.trades.has(tradeKey(row)) ? "change-flash" : ""}">
            <td>${formatMarketDateTime(row.time, true)}</td>
            <td><span class="${row.side === "BUY" ? "trade-buy" : "trade-sell"}">${row.side}</span></td>
            <td><span class="trade-symbol" data-trade-tooltip-index="${index}">${symbolLabel(row.symbol, paperSymbolName(row))}</span></td>
            <td>${formatQuantity(row.qty)}</td>
            <td>${tradePriceCell(row)}</td>
            <td>${tradePnlCell(row)}</td>
            <td>${escapeHtml(row.reason || "")}</td>
          </tr>
        `).join("") : `<tr><td colspan="7" class="muted">거래 내역 없음</td></tr>`;
      document.querySelectorAll("[data-trade-tooltip-index]").forEach((item) => {
        const trade = trades[Number(item.dataset.tradeTooltipIndex)];
        if (!trade) return;
        bindPaperSymbolTooltip(item, (event) => showTradeChartTooltip(event, trade));
      });
    }

    async function closePaperPosition(accountId, symbol) {
      if (!accountId || !symbol) return;
      const brokerPosition = latestPaperState?.broker_account?.connected
        ? (latestPaperState.broker_account.positions || []).find((row) => row.symbol === symbol)
        : null;
      const localPosition = paperPositionsState.find((row) => row.account_id === accountId && row.symbol === symbol);
      const displayName = symbolDisplayText(symbol, paperSymbolName(brokerPosition || localPosition));
      let targets = [{accountId, symbol}];
      if (accountId === "kiwoom-mock-broker") {
        // The combined broker row can be allocated across several strategy
        // accounts.  Submit one idempotent manual-close intent per owner so
        // the Kiwoom executor can preserve strategy attribution.
        targets = (latestPaperState?.accounts || []).flatMap((account) => {
          const owned = strategyBrokerPositions(latestPaperState, account.account_id)
            .find((row) => row.symbol === symbol && Number(row.qty || 0) > 0);
          return owned ? [{accountId: account.account_id, symbol}] : [];
        });
        if (!targets.length) {
          targets = paperPositionsState
            .filter((row) => row.symbol === symbol && Number(row.qty || 0) > 0)
            .map((row) => ({accountId: row.account_id, symbol}));
        }
      }
      if (!targets.length) {
        show({error: "전략별 보유 원장을 찾을 수 없습니다."}, "수동청산 실패");
        return;
      }
      const targetLabel = targets.length > 1 ? `${displayName} (${targets.length}개 전략)` : `${strategyName(targets[0].accountId)} ${displayName}`;
      if (!window.confirm(`${targetLabel} 포지션을 현재가로 전량 수동청산할까요?`)) return;
      try {
        $("paperState").textContent = `${displayName} closing`;
        const results = [];
        for (const target of targets) {
          results.push(await api("/api/paper/close", {
            method: "POST",
            body: JSON.stringify({account_id: target.accountId, symbol: target.symbol})
          }));
        }
        await refreshPaper();
        const failures = results.filter((result) => ["partially_filled", "rejected", "blocked", "unknown", "cancelled", "expired"].includes(String(result.status || "").toLowerCase()));
        if (failures.length) {
          throw {
            error: failures.map((result) => {
              if (String(result.status || "").toLowerCase() === "partially_filled") {
                return `${result.symbol} 부분체결 ${formatQuantity(result.filled_quantity || 0)}주 · 미체결 없음`;
              }
              return result.error || `${result.symbol} ${result.status}`;
            }).join(" · "),
            targets: results
          };
        }
        const filled = results.every((result) => ["filled", "closed"].includes(String(result.status || "").toLowerCase()));
        show(
          {status: filled ? "filled" : "pending", symbol, targets: results},
          filled ? "수동청산 체결 완료" : "수동청산 처리 중"
        );
      } catch (err) {
        $("paperState").textContent = "수동청산 오류";
        show(err, "수동청산 실패");
      }
    }

    function showPositionChartTooltip(event, accountId, symbol) {
      const tooltip = $("quoteTooltip");
      if (!tooltip) return;
      const source = latestPaperState?.broker_account?.connected
        ? (selectedPaperAccount
          ? strategyBrokerPositions(latestPaperState, selectedPaperAccount)
          : brokerPaperPositions(latestPaperState))
        : paperPositionsState;
      const position = source.find((row) => row.account_id === accountId && row.symbol === symbol)
        || source.find((row) => row.symbol === symbol);
      if (!position) return;
      const key = `${accountId}:${symbol}`;
      activePositionTooltipKey = key;
      const cached = miniChartCache.get(symbol);
      tooltip.classList.add("chart-preview");
      tooltip.innerHTML = positionChartTooltipHtml(position, cached?.points || [], cached ? "" : "차트 불러오는 중");
      tooltip.style.display = "block";
      placeFloatingTooltip(tooltip, event, 360, 230);
      if ((!cached || Date.now() - cached.loadedAt > 30000) && !miniChartLoading.has(position.symbol)) {
        miniChartLoading.add(position.symbol);
        loadMiniChart(position, key).finally(() => miniChartLoading.delete(position.symbol));
      }
    }

    function showTradeChartTooltip(event, trade) {
      const tooltip = $("quoteTooltip");
      if (!tooltip) return;
      const key = `trade:${tradeKey(trade)}`;
      activePositionTooltipKey = key;
      const cached = miniChartCache.get(trade.symbol);
      tooltip.classList.add("chart-preview");
      tooltip.innerHTML = tradeChartTooltipHtml(trade, cached?.points || [], cached ? "" : "차트 불러오는 중");
      tooltip.style.display = "block";
      placeFloatingTooltip(tooltip, event, 360, 230);
      if ((!cached || Date.now() - cached.loadedAt > 30000) && !miniChartLoading.has(trade.symbol)) {
        miniChartLoading.add(trade.symbol);
        loadTradeMiniChart(trade, key).finally(() => miniChartLoading.delete(trade.symbol));
      }
    }

    async function loadTradeMiniChart(trade, key) {
      try {
        const exchange = trade.exchange || (selectedMarket === "KR" ? "KIWOOM" : "NAS");
        const data = await api(`/api/chart?symbol=${encodeURIComponent(trade.symbol)}&exchange=${encodeURIComponent(exchange)}&type=minute&limit=160`);
        miniChartCache.set(trade.symbol, {points: data.points || [], loadedAt: Date.now()});
        if (activePositionTooltipKey === key) {
          const tooltip = $("quoteTooltip");
          if (tooltip) tooltip.innerHTML = tradeChartTooltipHtml(trade, data.points || [], "");
        }
      } catch (_err) {
        if (activePositionTooltipKey === key) {
          const tooltip = $("quoteTooltip");
          if (tooltip) tooltip.innerHTML = tradeChartTooltipHtml(trade, [], "차트 조회 실패");
        }
      }
    }

    function tradeChartTooltipHtml(trade, points, message) {
      const name = paperSymbolName(trade);
      const tick = latestRealtimeTicks.find((row) => row.symbol === trade.symbol) || {};
      const exchange = tick.exchange || trade.exchange || (selectedMarket === "KR" ? "KIWOOM" : "NAS");
      const session = tick.session || "-";
      const updated = tick.time ? formatMarketDateTime(tick.time, true) : "-";
      const side = String(trade.side || "").toUpperCase();
      const price = Number(trade.price || 0);
      const entry = trade.entry_price === null || trade.entry_price === undefined ? null : Number(trade.entry_price);
      const pnl = trade.realized_pnl === null || trade.realized_pnl === undefined ? null : Number(trade.realized_pnl);
      const pnlClass = Number(pnl || 0) >= 0 ? "ok" : "danger-text";
      return [
        `<strong>${escapeHtml(trade.symbol)}${name ? ` · ${escapeHtml(name)}` : ""}</strong>`,
        `<span>거래소 <b>${escapeHtml(exchange)}</b> · 세션 <b>${escapeHtml(session)}</b> · 업데이트 <b>${updated}</b></span>`,
        `<span>체결 <b>${side === "SELL" ? "매도" : "매수"}</b> · 수량 <b>${formatQuantity(trade.qty, 2)}</b> · ${formatMarketDateTime(trade.time, true)}</span>`,
        `<span>체결가 <b>${formatMarketPrice(price)}</b>${entry !== null && Number.isFinite(entry) ? ` · 매수가 <b>${formatMarketPrice(entry)}</b>` : ""}</span>`,
        pnl !== null && Number.isFinite(pnl) ? `<span>실현손익 <b class="${pnlClass}">${formatSignedMoney(pnl)} (${formatSignedPct(trade.return_pct || 0)})</b></span>` : "",
        `<span>전략 <b>${escapeHtml(strategyName(trade.account_id || ""))}</b></span>`,
        trade.reason ? `<span>사유 ${escapeHtml(trade.reason)}</span>` : "",
        message ? `<span>${message}</span>` : miniChartSvg(points, entry)
      ].filter(Boolean).join("");
    }

    async function loadMiniChart(position, key) {
      try {
        const exchange = position.exchange || (selectedMarket === "KR" ? "KIWOOM" : "NAS");
        const data = await api(`/api/chart?symbol=${encodeURIComponent(position.symbol)}&exchange=${encodeURIComponent(exchange)}&type=minute&limit=160`);
        miniChartCache.set(position.symbol, {points: data.points || [], loadedAt: Date.now()});
        if (activePositionTooltipKey === key) {
          const tooltip = $("quoteTooltip");
          if (tooltip) tooltip.innerHTML = positionChartTooltipHtml(position, data.points || [], "");
        }
      } catch (err) {
        if (activePositionTooltipKey === key) {
          const tooltip = $("quoteTooltip");
          if (tooltip) tooltip.innerHTML = positionChartTooltipHtml(position, [], "차트 조회 실패");
        }
      }
    }

    function positionChartTooltipHtml(position, points, message) {
      const name = paperSymbolName(position);
      const tick = latestRealtimeTicks.find((row) => row.symbol === position.symbol) || {};
      const exchange = tick.exchange || position.exchange || (selectedMarket === "KR" ? "KIWOOM" : "NAS");
      const session = tick.session || "-";
      const updated = tick.time ? formatMarketDateTime(tick.time, true) : "-";
      const pnlClass = Number(position.position_pnl || 0) >= 0 ? "ok" : "danger-text";
      const lastPoint = points.filter((point) => Number.isFinite(Number(point.price))).at(-1);
      const lastPrice = Number(lastPoint?.price ?? position.current_price ?? position.avg_entry);
      return [
        selectedMarket === "KR" && name ? `<strong>${escapeHtml(name)}</strong>` : `<strong>${escapeHtml(position.symbol)}${name ? ` · ${escapeHtml(name)}` : ""}</strong>`,
        `<span>거래소 <b>${escapeHtml(exchange)}</b> · 세션 <b>${escapeHtml(session)}</b> · 업데이트 <b>${updated}</b></span>`,
        `<span>전략 <b>${strategyName(position.account_id)}</b> · 수량 <b>${formatQuantity(position.qty, 2)}</b></span>`,
        `<span>평균가 <b>${formatMarketPrice(position.avg_entry)}</b> · 현재가 <b>${formatMarketPrice(lastPrice)}</b></span>`,
        `<span>매수총액 <b>${formatMoney(Number(position.qty || 0) * Number(position.avg_entry || 0))}</b></span>`,
        `<span>손익 <b class="${pnlClass}">${formatSignedMoney(position.position_pnl || 0)} (${formatSignedPct(position.return_pct || 0)})</b></span>`,
        message ? `<span>${message}</span>` : miniChartSvg(points, Number(position.avg_entry)),
        `<div class="mini-chart-meta"><span>${selectedMarket === "KR" ? "진입" : "Opened"} <b>${formatMarketDateTime(position.opened_at, true)}</b></span><span>${selectedMarket === "KR" ? "최고가" : "High"} <b>${formatMarketPrice(position.highest_price)}</b></span></div>`
      ].join("");
    }

    function miniChartSvg(points, entryPrice) {
      const clean = points
        .filter((point) => Number.isFinite(Number(point.price)))
        .slice(-90)
        .map((point) => ({time: point.time, price: Number(point.price)}));
      if (clean.length < 2) {
        return `<svg class="mini-chart" viewBox="0 0 320 116" role="img"><text x="16" y="62" fill="#667085" font-size="12">No chart data</text></svg>`;
      }
      const width = 320;
      const height = 116;
      const pad = {left: 12, right: 12, top: 12, bottom: 18};
      const values = clean.map((point) => point.price);
      if (Number.isFinite(entryPrice)) values.push(entryPrice);
      const min = Math.min(...values);
      const max = Math.max(...values);
      const range = Math.max(max - min, 0.01);
      const xFor = (index) => pad.left + ((width - pad.left - pad.right) * index / Math.max(clean.length - 1, 1));
      const yFor = (price) => pad.top + (height - pad.top - pad.bottom) - ((price - min) / range) * (height - pad.top - pad.bottom);
      const path = clean.map((point, index) => `${index === 0 ? "M" : "L"} ${xFor(index).toFixed(1)} ${yFor(point.price).toFixed(1)}`).join(" ");
      const last = clean[clean.length - 1].price;
      const first = clean[0].price;
      const color = last >= first ? "#0f766e" : "#b42318";
      const entryLine = Number.isFinite(entryPrice)
        ? `<line x1="${pad.left}" y1="${yFor(entryPrice).toFixed(1)}" x2="${width - pad.right}" y2="${yFor(entryPrice).toFixed(1)}" stroke="#1d4ed8" stroke-width="1" stroke-dasharray="4 4"/>`
        : "";
      return `
        <svg class="mini-chart" viewBox="0 0 ${width} ${height}" role="img">
          <line x1="${pad.left}" y1="${pad.top}" x2="${pad.left}" y2="${height - pad.bottom}" stroke="#e4e7ec"/>
          <line x1="${pad.left}" y1="${height - pad.bottom}" x2="${width - pad.right}" y2="${height - pad.bottom}" stroke="#e4e7ec"/>
          ${entryLine}
          <path d="${path}" fill="none" stroke="${color}" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/>
          <circle cx="${xFor(clean.length - 1).toFixed(1)}" cy="${yFor(last).toFixed(1)}" r="3.5" fill="${color}"/>
          <text x="${pad.left}" y="${height - 5}" fill="#667085" font-size="10">${formatAxisTime(clean[0].time, "minute")}</text>
          <text x="${width - pad.right}" y="${height - 5}" fill="#667085" font-size="10" text-anchor="end">${formatAxisTime(clean[clean.length - 1].time, "minute")}</text>
        </svg>
      `;
    }

    async function refreshPaperReturns(loading = true) {
      const requestedMarket = selectedMarket;
      try {
        const symbolParam = selectedReturnSymbol ? `&symbol=${encodeURIComponent(selectedReturnSymbol)}` : "";
        const accountParam = selectedPaperAccount ? `&account_id=${encodeURIComponent(selectedPaperAccount)}` : "";
        const dateParam = paperTradeDate ? `&date=${encodeURIComponent(paperTradeDate)}` : "";
        const data = await api(`/api/paper/returns?limit=10000&interval=${paperReturnMode}&market=${requestedMarket}${dateParam}${symbolParam}${accountParam}`, {loading});
        if (requestedMarket !== selectedMarket) return;
        paperReturnPoints = data.points || [];
        paperReturnSymbols = data.symbols || [];
        if (selectedReturnSymbol && !paperReturnSymbols.some((row) => row.symbol === selectedReturnSymbol)) {
          selectedReturnSymbol = "";
          persistUiState();
          await refreshPaperReturns(loading);
          return;
        }
        renderPaperReturnTabs(data);
        drawPaperReturnChart();
      } catch (err) {
        if (requestedMarket !== selectedMarket) return;
        $("paperReturnState").textContent = "Return chart error";
      }
    }

    function renderPaperReturnTabs(data) {
      const lastTotal = selectedReturnSymbol ? null : (paperReturnPoints[paperReturnPoints.length - 1] || null);
      const totalLabel = lastTotal ? `전체 (${formatSignedPct(lastTotal.return_pct || 0)})` : "전체";
      const sortedSymbols = [...paperReturnSymbols].sort((a, b) => {
        const aReturn = Number(a.return_pct || 0);
        const bReturn = Number(b.return_pct || 0);
        if (bReturn !== aReturn) return bReturn - aReturn;
        return String(a.symbol || "").localeCompare(String(b.symbol || ""));
      });
      const tabs = [
        `<button class="return-tab ${selectedReturnSymbol ? "" : "active"}" data-return-symbol="">${totalLabel}</button>`,
        ...sortedSymbols.map((row) => {
          const symbol = row.symbol;
          const value = Number(row.return_pct || 0);
          const active = selectedReturnSymbol === symbol;
          const negative = value < 0;
          const label = symbolDisplayText(symbol);
          return `<button class="return-tab ${active ? "active" : ""} ${negative ? "negative" : ""}" data-return-symbol="${symbol}">${label} (${formatSignedPct(value)})</button>`;
        })
      ];
      $("paperReturnTabs").innerHTML = tabs.join("");
      document.querySelectorAll("[data-return-symbol]").forEach((button) => {
        button.addEventListener("click", async () => {
          selectedReturnSymbol = button.dataset.returnSymbol || "";
          returnScrollManualUntil = 0;
          persistUiState();
          await refreshPaperReturns();
        });
        if (button.dataset.returnSymbol) {
          button.addEventListener("mousemove", (event) => showReturnSymbolTooltip(event, button.dataset.returnSymbol));
          button.addEventListener("mouseleave", hideQuoteTooltip);
        }
      });
    }

    function showReturnSymbolTooltip(event, symbol) {
      const tooltip = $("quoteTooltip");
      if (!tooltip) return;
      const summary = paperReturnSymbols.find((row) => row.symbol === symbol) || {};
      const target = targetItems().find((row) => row.symbol === symbol) || {};
      const tick = latestRealtimeTicks.find((row) => row.symbol === symbol) || {};
      const position = latestPaperState?.broker_account?.connected
        ? (selectedPaperAccount
          ? strategyBrokerPositions(latestPaperState, selectedPaperAccount).find((row) => row.symbol === symbol)
          : brokerPaperPositions(latestPaperState).find((row) => row.symbol === symbol))
        : paperPositionsState.find((row) => row.symbol === symbol && (!selectedPaperAccount || row.account_id === selectedPaperAccount));
      const name = target.name || tick.name || position?.name || "";
      const price = Number(tick.price ?? summary.current_price);
      const pnl = Number(summary.pnl || position?.position_pnl || 0);
      const returnPct = Number(summary.return_pct || position?.return_pct || 0);
      const pnlClass = pnl >= 0 ? "ok" : "danger-text";
      const lines = [
        selectedMarket === "KR" && name ? `<strong>${name}</strong>` : `<strong>${symbol}${name ? ` · ${name}` : ""}</strong>`,
        `<span>수익률 <b class="${returnPct >= 0 ? "ok" : "danger-text"}">${formatSignedPct(returnPct)}</b></span>`,
        `<span>손익 <b class="${pnlClass}">${formatSignedMoney(pnl)}</b></span>`,
        `<span>현재가 <b>${Number.isFinite(price) ? formatMoney(price) : "-"}</b></span>`,
        `<span>상태 <b>${summary.open || position ? "보유중" : "청산"}</b>${selectedPaperAccount ? ` · <b>${strategyName(selectedPaperAccount)}</b>` : ""}</span>`
      ];
      if (position) {
        lines.push(`<span>수량 <b>${formatQuantity(position.qty, 2)}</b> · 평균 <b>${formatMarketPrice(position.avg_entry)}</b></span>`);
        lines.push(`<span>매수총액 <b>${formatMoney(Number(position.qty || 0) * Number(position.avg_entry || 0))}</b></span>`);
      }
      if (summary.last_trade_time) {
        lines.push(`<span>최근 거래 <b>${new Date(summary.last_trade_time).toLocaleString()}</b></span>`);
      }
      tooltip.innerHTML = lines.join("");
      tooltip.style.display = "block";
      const margin = 14;
      const width = tooltip.offsetWidth || 260;
      const height = tooltip.offsetHeight || 150;
      let left = event.clientX + margin;
      let top = event.clientY + margin;
      if (left + width + margin > window.innerWidth) left = event.clientX - width - margin;
      if (top + height + margin > window.innerHeight) top = event.clientY - height - margin;
      tooltip.style.left = `${Math.max(margin, left)}px`;
      tooltip.style.top = `${Math.max(margin, top)}px`;
    }

    function drawPaperReturnChart() {
      const canvas = $("paperReturnChart");
      if (!canvas) return;
      const ctx = canvas.getContext("2d");
      const points = paperReturnPoints.filter((point) => Number.isFinite(Number(point.return_pct)));
      const scroll = $("paperReturnScroll");
      if (scroll) {
        const targetWidth = Math.max(scroll.clientWidth, Math.min(6000, 120 + points.length * 7));
        canvas.style.width = `${targetWidth}px`;
      }
      const dpr = window.devicePixelRatio || 1;
      const rect = canvas.getBoundingClientRect();
      canvas.width = Math.max(1, Math.floor(rect.width * dpr));
      canvas.height = Math.max(1, Math.floor(rect.height * dpr));
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

      const width = rect.width;
      const height = rect.height;
      const pad = {left: 48, right: 14, top: 18, bottom: 28};
      ctx.clearRect(0, 0, width, height);
      ctx.strokeStyle = "#d7dde5";
      ctx.lineWidth = 1;
      ctx.beginPath();
      for (let i = 0; i < 4; i += 1) {
        const y = pad.top + ((height - pad.top - pad.bottom) * i / 3);
        ctx.moveTo(pad.left, y);
        ctx.lineTo(width - pad.right, y);
      }
      ctx.stroke();

      if (!points.length) {
        $("paperReturnState").textContent = "No return data";
        ctx.fillStyle = "#667085";
        ctx.font = "13px system-ui";
        ctx.fillText("No P/L history yet.", pad.left, height / 2);
        return;
      }

      const values = points.map((point) => Number(point.return_pct));
      const rawMin = Math.min(...values, 0);
      const rawMax = Math.max(...values, 0);
      const range = Math.max(rawMax - rawMin, 0.05);
      const min = rawMin - range * 0.08;
      const max = rawMax + range * 0.08;
      const plotW = width - pad.left - pad.right;
      const plotH = height - pad.top - pad.bottom;
      const xFor = (index) => pad.left + (points.length === 1 ? plotW : plotW * index / (points.length - 1));
      const yFor = (value) => pad.top + plotH - ((value - min) / Math.max(max - min, 0.01)) * plotH;

      const zeroY = yFor(0);
      if (zeroY >= pad.top && zeroY <= height - pad.bottom) {
        ctx.strokeStyle = "rgba(102, 112, 133, 0.55)";
        ctx.setLineDash([5, 5]);
        ctx.beginPath();
        ctx.moveTo(pad.left, zeroY);
        ctx.lineTo(width - pad.right, zeroY);
        ctx.stroke();
        ctx.setLineDash([]);
      }

      const last = points[points.length - 1];
      const lastReturn = Number(last.return_pct);
      const positive = lastReturn >= 0;
      const stroke = positive ? "#0f766e" : "#b42318";
      const gradient = ctx.createLinearGradient(0, pad.top, 0, height - pad.bottom);
      gradient.addColorStop(0, positive ? "rgba(15, 118, 110, 0.24)" : "rgba(180, 35, 24, 0.22)");
      gradient.addColorStop(1, "rgba(255, 255, 255, 0.02)");
      ctx.beginPath();
      points.forEach((point, index) => {
        const x = xFor(index);
        const y = yFor(Number(point.return_pct));
        if (index === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      });
      ctx.lineTo(xFor(points.length - 1), height - pad.bottom);
      ctx.lineTo(xFor(0), height - pad.bottom);
      ctx.closePath();
      ctx.fillStyle = gradient;
      ctx.fill();

      ctx.beginPath();
      points.forEach((point, index) => {
        const x = xFor(index);
        const y = yFor(Number(point.return_pct));
        if (index === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      });
      ctx.strokeStyle = stroke;
      ctx.lineWidth = 2;
      ctx.stroke();

      ctx.fillStyle = stroke;
      ctx.beginPath();
      ctx.arc(xFor(points.length - 1), yFor(lastReturn), 4, 0, Math.PI * 2);
      ctx.fill();

      ctx.fillStyle = "#667085";
      ctx.font = "12px system-ui";
      ctx.fillText(`${max.toFixed(2)}%`, 8, pad.top + 4);
      ctx.fillText(`${min.toFixed(2)}%`, 8, height - pad.bottom);
      drawTimeAxis(ctx, points, xFor, height - 8, false, paperReturnMode === "day" ? "day" : "minute");
      const label = selectedReturnSymbol || "전체";
      const valueLabel = selectedReturnSymbol ? `${formatSignedMoney(last.pnl || 0)}` : `${formatMoney(last.equity)}`;
      $("paperReturnState").textContent = `${label} · ${lastReturn >= 0 ? "+" : ""}${lastReturn.toFixed(2)}% · ${valueLabel}`;
      $("paperReturnState").className = positive ? "ok" : "danger-text";
      followLatestScroll(scroll, returnScrollManualUntil);
    }

    async function boot() {
      initializeTradeDateDefaults();
      setAuthMode("login");
      if ("scrollRestoration" in history) history.scrollRestoration = "manual";
      applySavedControlState();
      await refreshAuth();
      if (!authState.authenticated) {
        drawChart();
        drawPaperReturnChart();
        return;
      }
      if (!marketMatchesSymbol(selectedSymbol, selectedMarket)) {
        const fallback = (selectedMarket === "KR" ? KR_TARGETS : TARGETS)[0];
        selectedSymbol = fallback.symbol;
        selectedExchange = fallback.exchange;
      }
      setActiveSymbol(selectedSymbol, selectedExchange);
      await refreshPortal();
      await refreshSystemStatus();
      if (systemStatusTimer) clearInterval(systemStatusTimer);
      systemStatusTimer = setInterval(() => refreshSystemStatus({loading: false}), 10000);
      if (activeMainTab === "account") await refreshAccountInfo();
      if (activeMainTab === "kis" && hasPage("page.kis_domestic")) await refreshKisDomestic();
      if (activeMainTab === "kis-us" && hasPage("page.kis_overseas")) await refreshKisOverseas();
      if (activeMainTab === "live-us" && hasPage("page.live_us")) await refreshLiveUs(true);
      if (activeMainTab === "live-kr" && hasPage("page.live_kr")) await refreshLiveKr(true);
      syncLiveUsPolling();
      syncLiveKrPolling();
      if (authState.user?.has_accounts) await startWatch();
      drawChart();
      drawPaperReturnChart();
      if (!authState.user?.has_accounts) restoreUiScrolls();
    }

    $("authForm").addEventListener("submit", submitAuth);
    $("authMode").addEventListener("click", () => setAuthMode(authMode === "login" ? "signup" : "login"));
    $("logoutButton").addEventListener("click", logout);
    $("accountInfoRefresh").addEventListener("click", refreshAccountInfo);
    $("accountPasswordForm").addEventListener("submit", changeAccountPassword);
    document.querySelectorAll("[data-main-tab]").forEach((button) => {
      button.addEventListener("click", () => switchMainTab(button.dataset.mainTab || "portal"));
    });
    window.addEventListener("popstate", () => {
      const market = window.location.pathname === "/trade/kr" ? "KR" : window.location.pathname === "/trade/us" ? "US" : "";
      if (market) switchMainTab(market === "KR" ? "trading-kr" : "trading-us");
      else if (isTradingTab()) {
        activeMainTab = "portal";
        persistUiState();
        applyPermissions();
      }
    });
    document.querySelectorAll("[data-market]").forEach((button) => {
      button.addEventListener("click", () => setMarket(button.dataset.market || "US"));
    });
    $("watchStart").addEventListener("click", startWatch);
    $("watchStop").addEventListener("click", stopWatch);
    $("kisRefreshAll").addEventListener("click", refreshKisDomestic);
    $("kisLoadQuote").addEventListener("click", loadKisQuote);
    $("kisLoadChart").addEventListener("click", loadKisChart);
    $("kisLoadBalance").addEventListener("click", loadKisBalance);
    $("kisLoadBuyable").addEventListener("click", loadKisBuyable);
    $("kisSubmitOrder").addEventListener("click", submitKisOrder);
    $("kisSubmitCancel").addEventListener("click", submitKisCancel);
    $("kisLoadExecutions").addEventListener("click", loadKisExecutions);
    $("kisLoadLedger").addEventListener("click", () => loadKisLedger(true));
    $("kisLoadStrategyLedger").addEventListener("click", () => loadKisStrategyLedger("KR", true));
    $("kisReconcile").addEventListener("click", () => reconcileKisExecutions("KR"));
    $("kisAdjustFees").addEventListener("click", () => adjustKisFees("KR"));
    $("kisUsRefresh").addEventListener("click", refreshKisOverseas);
    $("liveUsRefresh").addEventListener("click", () => refreshLiveUs(true));
    $("liveKrRefresh").addEventListener("click", () => refreshLiveKr(true));
    $("kisUsLoadQuote").addEventListener("click", loadKisUsQuote);
    $("kisUsLoadChart").addEventListener("click", loadKisUsChart);
    $("kisUsLoadBalance").addEventListener("click", loadKisUsBalance);
    $("kisUsLoadBuyable").addEventListener("click", loadKisUsBuyable);
    $("kisUsSubmitOrder").addEventListener("click", submitKisUsOrder);
    $("kisUsSubmitCancel").addEventListener("click", submitKisUsCancel);
    $("kisUsLoadExecutions").addEventListener("click", loadKisUsExecutions);
    $("kisUsLoadStrategyLedger").addEventListener("click", () => loadKisStrategyLedger("US", true));
    $("kisUsReconcile").addEventListener("click", () => reconcileKisExecutions("US"));
    $("kisUsAdjustFees").addEventListener("click", () => adjustKisFees("US"));
    $("strategyEnabledToggle").addEventListener("change", updateStrategyEnabled);
    document.querySelectorAll("[data-chart-mode]").forEach((button) => {
      button.addEventListener("click", () => setChartMode(button.dataset.chartMode));
    });
    document.querySelectorAll("[data-return-mode]").forEach((button) => {
      button.addEventListener("click", async () => {
        paperReturnMode = button.dataset.returnMode || "minute";
        returnScrollManualUntil = 0;
        persistUiState();
        document.querySelectorAll("[data-return-mode]").forEach((item) => {
          item.classList.toggle("active", item.dataset.returnMode === paperReturnMode);
        });
        await refreshPaperReturns();
      });
    });
    $("priceChart").addEventListener("mousemove", updateChartTooltip);
    $("priceChart").addEventListener("mouseleave", hideChartTooltip);
    $("priceChartScroll").addEventListener("scroll", () => { markManualChartScroll("price"); schedulePersistUiState(); }, {passive: true});
    $("paperReturnScroll").addEventListener("scroll", () => { markManualChartScroll("return"); schedulePersistUiState(); }, {passive: true});
    $("paperTradesScroll").addEventListener("scroll", schedulePersistUiState, {passive: true});
    window.addEventListener("scroll", schedulePersistUiState, {passive: true});
    window.addEventListener("pagehide", persistUiState);
    window.addEventListener("resize", () => {
      drawChart();
      drawPaperReturnChart();
    });
    boot().catch((err) => {
      $("authState").textContent = err.error || "Boot error";
      applyPermissions();
    });
