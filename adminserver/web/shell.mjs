export const by = (id) => document.getElementById(id);
export const number = (n, digits = 0) => Number.isFinite(n)
  ? n.toLocaleString("en-US", { maximumFractionDigits: digits }) : "—";
export const ratio = (n, d) => d > 0 && Number.isFinite(n) ? number(n / d * 100, 1) + "%" : "—";
export const clock = (v) => new Date(v).toLocaleTimeString("en-GB");
export function size(n) {
  if (!Number.isFinite(n)) return "—";
  const units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"];
  let i = 0;
  while (n >= 1024 && i < units.length - 1) { n /= 1024; i++; }
  return number(n, 2) + " " + units[i];
}
export function make(tag, text, cls) {
  const el = document.createElement(tag);
  if (text != null) el.textContent = text;
  if (cls) el.className = cls;
  return el;
}
export function link(text, href, cls) {
  const a = make("a", text, cls);
  a.href = href;
  return a;
}
export function table(columns, data) {
  const node = make("table");
  const head = node.createTHead().insertRow();
  for (const label of columns) head.append(make("th", label));
  const body = node.createTBody();
  for (const values of data) {
    const row = body.insertRow();
    for (const value of values) row.insertCell().append(value ?? "—");
  }
  return node;
}
export function showSummary(view) {
  const { catalog, counts, roles, live } = view;
  const leases = (s) => (live ? number(s.live) : "—") + " / " + number(s.registered);
  const fields = [
    ["Cluster", catalog.cluster || "—", "/"],
    ["Nodes", number(counts.nodes), "/?page=topology"],
    ["CS leases", leases(roles.cs), "/?page=topology&view=disks"],
    ["Physical *", ratio(roles.cs.used_bytes, roles.cs.usable_bytes), "/?page=metrics&board=disks"],
    ["MS", leases(roles.ms), "/?page=ms"], ["Coordinator", leases(roles.coordinator), "/?page=coordinator"],
    [live ? "Directory" : "Saved", catalog.cluster ? clock(catalog.at) : "—", "/"],
  ];
  by("summary").replaceChildren(...fields.map(([title, value, href]) => {
    const a = link(title + " ", href);
    a.append(make("strong", value));
    return a;
  }));
}
export function shell(page, onTheme = () => {}) {
  const active = document.querySelector('nav [data-page="' + page + '"]');
  active?.setAttribute("aria-current", "page");
  const setTheme = (theme) => {
    document.documentElement.dataset.theme = theme;
    for (const b of by("theme").children) b.setAttribute("aria-pressed", b.dataset.theme === theme);
  };
  let initial = "dark";
  try { if (localStorage.getItem("kytestore.theme") === "light") initial = "light"; } catch {}
  setTheme(initial);
  const choose = (value) => {
    setTheme(value);
    try { localStorage.setItem("kytestore.theme", value); } catch {}
    onTheme();
  };
  for (const b of by("theme").children) b.onclick = () => choose(b.dataset.theme);
  by("switch-theme").onclick = () => choose(document.documentElement.dataset.theme === "dark" ? "light" : "dark");
  const tick = () => { by("clock").textContent = clock(Date.now()); };
  tick();
  setInterval(tick, 1000);
  document.addEventListener("keydown", (event) => {
    if (event.defaultPrevented || event.isComposing || event.repeat || event.ctrlKey || event.altKey || event.metaKey ||
        event.target.matches("input, select, textarea, [contenteditable]")) return;
    if (event.key.toLowerCase() === "t") by("switch-theme").click();
    if (event.key.toLowerCase() === "r") by("refresh").click();
  });
}
