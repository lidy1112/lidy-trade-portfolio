(() => {
  async function refreshEngineStatus() {
    try {
      const response = await fetch("/api/status", {cache: "no-store"});
      const data = await response.json();
      if (!response.ok) return;
      const monitor = document.getElementById("monitor");
      if (!monitor) return;
      const label = monitor.querySelector("span");
      if (data.running) {
        monitor.classList.add("live");
        label.textContent = data.mode === "live" ? "실거래 운용 중" : "가상매매 운용 중";
      } else {
        monitor.classList.remove("live", "error");
        label.textContent = "매매 정지 · 모니터링 중";
      }
    } catch (_) {}
  }
  refreshEngineStatus();
  setInterval(refreshEngineStatus, 10000);
})();
