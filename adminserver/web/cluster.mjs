import { by, clock, link, make, number, ratio, size, table } from "./shell.mjs";

export function cluster(view) {
  const { live, roles, counts, performance } = view;
  const cs = roles.cs, measured = cs.sampled > 0;
  const amount = (value) => live ? number(value) : "—";
  const diskFilter = (state) => "/?page=topology&view=disks&state=" + state;
  const physical = ratio(cs.used_bytes, cs.usable_bytes);
  const facts = [
    ["Used / usable *", measured ? size(cs.used_bytes) + " / " + size(cs.usable_bytes) : "—"],
    ["Physical use *", physical],
    ["Free *", measured ? size(cs.usable_bytes - cs.used_bytes) : "—"],
    ["Capacity samples / live", live ? number(cs.sampled) + " / " + number(cs.live) : "—"],
    ["Placement paused", link(amount(cs.paused), diskFilter("paused"))],
    ["Offline policy", link(number(cs.offline), diskFilter("offline"))],
  ];
  by("capacity").replaceChildren(...facts.map(([label, value], i) => {
    const box = make("div"), strong = make("strong");
    strong.append(value);
    if (i === 1 && measured) {
      const meter = make("meter");
      meter.value = cs.used_bytes / cs.usable_bytes;
      meter.setAttribute("aria-label", "Measured disk utilization");
      strong.append(meter);
    }
    box.append(make("small", label), strong);
    return box;
  }));
  by("affected").textContent = amount(counts.affected_nodes) + " nodes →";
  by("affected").href = "/?page=topology&state=issues";
  const alerts = [
    ["Lease expired", cs.expired, "expired", "Confirmed by Coordinator"],
    ["Lease unconfirmed", cs.pending, "pending", "Awaiting Coordinator refresh"],
    ["Capacity missing", cs.live - cs.sampled, "missing", "Live CS only"],
    ["Not serving or unknown", cs.live - cs.serving, "unavailable", "Live CS only"],
  ];
  by("alerts").replaceChildren(table(["Observation", "Disks", "Scope"],
    alerts.map(([title, count, state, note]) => [
      link(title, diskFilter(state), count ? (state === "expired" ? "bad" : "warn") : ""), amount(count), note,
    ])));
  by("roles").replaceChildren(table(["Role", "Registered", "Live lease", "Serving", "Unknown"],
    ["cs", "ms", "coordinator"].map((role) => {
      const s = roles[role];
      const page = role === "cs" ? "topology&view=disks" : role;
      return [link(role === "coordinator" ? "Coordinator" : role.toUpperCase(), "/?page=" + page), number(s.registered), amount(s.live), amount(s.serving), amount(s.unknown)];
    })));

  by("trends").hidden = !view.monitoring;
  by("prom-time").textContent = performance ? "Prometheus " + clock(performance.at) : "";
  by("scrapes").textContent = performance ? "Scraped " + number(performance.scrapes.up) + " / " +
    number(performance.scrapes.advertised) + " advertised" : "";
  if (!performance || !performance.scrapes.advertised) {
    const text = !view.monitoring ? "Monitoring is disabled. Live inventory and process diagnostics remain available." :
      view.performance_unavailable ? "Prometheus query failed. Retrying every 15 seconds." :
      performance ? "No CS scrape targets in the latest Prometheus sample." : "Waiting for a current Prometheus sample.";
    by("performance").replaceChildren(make("p", text, "muted"));
    return;
  }
  by("performance").replaceChildren(table(["Operation", "Throughput", "Completed / s", "Error rate", "P99 latency"],
    ["read", "append"].map((op) => {
      const { bytes, completed, failed, p99 } = performance.operations[op];
      return [op === "read" ? "Read" : "Append", bytes == null ? "—" : size(bytes) + "/s",
        number(completed, 2), completed > 0 && failed != null ? number(failed / completed * 100, 3) + "%" : "—",
        completed > 0 && p99 != null ? number(p99 * 1000, 3) + " ms" : "—"];
    })));
}
