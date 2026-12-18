(() => {
  const canvas = document.getElementById("chart");
  if (!canvas) return;
  let rows = [];
  let hoverIndex = null;

  const money = (value) => `${Number(value).toLocaleString("ko-KR", {maximumFractionDigits: 0})}원`;
  const timeLabel = (value) => {
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? "시작" : date.toLocaleTimeString("ko-KR", {hour: "2-digit", minute: "2-digit"});
  };

  function render() {
    if (!rows.length || canvas.hidden || !canvas.clientWidth) return;
    const dpr = window.devicePixelRatio || 1;
    const width = canvas.clientWidth;
    const height = canvas.clientHeight;
    canvas.width = width * dpr;
    canvas.height = height * dpr;
    const ctx = canvas.getContext("2d");
    ctx.scale(dpr, dpr);
    ctx.clearRect(0, 0, width, height);

    const left = 12, right = 72, top = 12, bottom = 28;
    const chartWidth = Math.max(1, width - left - right);
    const chartHeight = Math.max(1, height - top - bottom);
    const values = rows.map((row) => Number(row.close));
    const low = Math.min(...values), high = Math.max(...values);
    const range = high - low || Math.max(high * 0.001, 1);
    const xAt = (index) => left + index / Math.max(rows.length - 1, 1) * chartWidth;
    const yAt = (value) => top + (high - value) / range * chartHeight;

    ctx.font = "11px ui-sans-serif, system-ui";
    ctx.lineWidth = 1;
    for (let i = 0; i <= 3; i++) {
      const y = top + chartHeight * i / 3;
      const value = high - range * i / 3;
      ctx.strokeStyle = "#e4e7ec";
      ctx.beginPath(); ctx.moveTo(left, y); ctx.lineTo(width - right, y); ctx.stroke();
      ctx.fillStyle = "#667085"; ctx.textAlign = "left"; ctx.fillText(money(value), width - right + 7, y + 4);
    }

    const tickCount = Math.min(5, rows.length);
    for (let i = 0; i < tickCount; i++) {
      const index = Math.round(i * (rows.length - 1) / Math.max(tickCount - 1, 1));
      ctx.fillStyle = "#667085"; ctx.textAlign = i === 0 ? "left" : i === tickCount - 1 ? "right" : "center";
      ctx.fillText(timeLabel(rows[index].time), xAt(index), height - 7);
    }

    const rising = values.at(-1) >= values[0];
    ctx.strokeStyle = rising ? "#b42318" : "#1d4ed8"; ctx.lineWidth = 2;
    ctx.beginPath(); values.forEach((value, index) => index ? ctx.lineTo(xAt(index), yAt(value)) : ctx.moveTo(xAt(index), yAt(value))); ctx.stroke();

    if (hoverIndex === null || !rows[hoverIndex]) return;
    const row = rows[hoverIndex], x = xAt(hoverIndex), y = yAt(Number(row.close));
    const previous = hoverIndex ? Number(rows[hoverIndex - 1].close) : Number(row.close);
    const change = Number(row.close) - previous;
    ctx.strokeStyle = "#98a2b3"; ctx.lineWidth = 1; ctx.setLineDash([4, 4]);
    ctx.beginPath(); ctx.moveTo(x, top); ctx.lineTo(x, top + chartHeight); ctx.stroke(); ctx.setLineDash([]);
    ctx.fillStyle = "#fff"; ctx.strokeStyle = rising ? "#b42318" : "#1d4ed8"; ctx.lineWidth = 2;
    ctx.beginPath(); ctx.arc(x, y, 4, 0, Math.PI * 2); ctx.fill(); ctx.stroke();

    const lines = [timeLabel(row.time), `총자산  ${money(row.close)}`, `직전 대비  ${change >= 0 ? "+" : ""}${money(change)}`];
    const boxWidth = 178, boxHeight = 66;
    const boxX = Math.min(width - boxWidth - 6, Math.max(6, x + 12));
    const boxY = Math.min(height - boxHeight - 6, Math.max(6, y - boxHeight - 10));
    ctx.fillStyle = "rgba(24,32,42,.94)"; ctx.beginPath(); ctx.roundRect(boxX, boxY, boxWidth, boxHeight, 6); ctx.fill();
    ctx.fillStyle = "#fff"; ctx.textAlign = "left"; lines.forEach((line, index) => ctx.fillText(line, boxX + 10, boxY + 17 + index * 18));
  }

  async function load() {
    try {
      const response = await fetch("/api/status", {cache: "no-store"});
      const data = await response.json();
      if (response.ok) { rows = data.candles || []; render(); }
    } catch (_) {}
  }

  function setPointer(event) {
    if (!rows.length) return;
    const rect = canvas.getBoundingClientRect();
    const clientX = event.touches?.[0]?.clientX ?? event.clientX;
    const ratio = Math.max(0, Math.min(1, (clientX - rect.left - 12) / Math.max(1, rect.width - 84)));
    hoverIndex = Math.round(ratio * (rows.length - 1)); render();
  }
  canvas.addEventListener("mousemove", setPointer);
  canvas.addEventListener("touchmove", setPointer, {passive: true});
  canvas.addEventListener("mouseleave", () => { hoverIndex = null; render(); });
  window.addEventListener("resize", render);
  load(); setInterval(load, 5000);
})();
