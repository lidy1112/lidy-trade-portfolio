(() => {
  const buttons = [...document.querySelectorAll("[data-tab]")];
  const views = [...document.querySelectorAll("[data-view]")];

  function selectTab(name) {
    if (!buttons.some((button) => button.dataset.tab === name)) name = "trading";
    buttons.forEach((button) => {
      const selected = button.dataset.tab === name;
      button.classList.toggle("active", selected);
      button.setAttribute("aria-selected", String(selected));
    });
    views.forEach((view) => { view.hidden = view.dataset.view !== name; });
    sessionStorage.setItem("crypto-scalper-tab", name);
    if (name === "trading") window.dispatchEvent(new Event("resize"));
  }

  buttons.forEach((button) => button.addEventListener("click", () => selectTab(button.dataset.tab)));
  selectTab(sessionStorage.getItem("crypto-scalper-tab") || "trading");
})();
