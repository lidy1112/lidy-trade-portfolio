(() => {
  const won = (value) => `${Number(value || 0).toLocaleString("ko-KR", {maximumFractionDigits: 0})}원`;
  const price = (value) => `${Number(value || 0).toLocaleString("ko-KR", {minimumFractionDigits: 0, maximumFractionDigits: 8})}원`;
  const quantity = (value) => Number(value || 0).toLocaleString("ko-KR", {maximumFractionDigits: 10});

  async function refreshHoldings() {
    const body = document.getElementById("holdings");
    if (!body) return;
    try {
      const response = await fetch("/api/status", {cache: "no-store"});
      const data = await response.json();
      if (!response.ok) throw new Error(data.error || "계좌 조회 실패");
      const holdings = [...(data.holdings || [])].filter((row) => Number(row.value || 0) >= 5000).sort((a, b) => b.value - a.value);
      body.innerHTML = holdings.length ? holdings.map((row) => {
        const pnl = row.value - row.quantity * row.avg_buy_price;
        const tone = pnl > 0 ? "positive" : pnl < 0 ? "negative" : "";
        return `<tr><td><b>KRW-${row.currency}</b></td><td>${quantity(row.quantity)}</td><td>${price(row.avg_buy_price)}</td><td>${price(row.price)}</td><td><b>${won(row.value)}</b></td><td class="${tone}">${won(pnl)}</td></tr>`;
      }).join("") : '<tr><td colspan="6">보유 중인 코인이 없습니다.</td></tr>';
    } catch (error) {
      body.innerHTML = `<tr><td colspan="6">${error.message}</td></tr>`;
    }
  }

  refreshHoldings();
  setInterval(refreshHoldings, 5000);
})();
