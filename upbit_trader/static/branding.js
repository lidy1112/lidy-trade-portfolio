(() => {
  async function applyBrand() {
    try {
      const response = await fetch("/api/status", {cache: "no-store"});
      const data = await response.json();
      if (!response.ok) return;
      const exchange = data.exchange === "BITHUMB" ? "Bithumb" : "Upbit";
      const title = `LIDY ${exchange} Scalper`;
      document.title = title;
      const heading = document.getElementById("siteTitle");
      if (heading) heading.textContent = `${exchange} Scalper`;
    } catch (_) {}
  }
  applyBrand();
  setInterval(applyBrand, 30000);
})();
