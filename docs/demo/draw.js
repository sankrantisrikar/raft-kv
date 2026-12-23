"use strict";
// Drawing only. Every function takes a timeline and a moment and changes nothing else.

const LANE = 34, TOP = 26, GUTTER = 62;

const escapeText = (s) => String(s).replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);
const termColor = (term) => `var(--t${(term - 1) % 6})`;

// frameAt returns what a node looked like at a moment, or null before its first frame.
function frameAt(line, node, time) {
  let found = null;
  for (const f of line.frames) {
    if (f.t > time) break;
    if (f.node === node) found = f;
  }
  return found;
}

// segments joins frames that differ only in their log into one band.
function segments(line, node) {
  const all = [];
  for (const f of line.frames) {
    if (f.node !== node) continue;
    const last = all[all.length - 1];
    if (last && last.up === f.up && last.role === f.role && last.term === f.term) continue;
    if (last) last.to = f.t;
    all.push({ from: f.t, to: line.end, up: f.up, role: f.role, term: f.term });
  }
  return all;
}

// describeSplit names the groups of nodes, or the single links if groups say too little.
function describeSplit(split, nodes) {
  const cut = new Set(split.blocked.map(([a, b]) => `${a}>${b}`));
  const groups = [];
  for (let n = 1; n <= nodes; n++) {
    const home = groups.find((g) => g.every((m) => !cut.has(`${n}>${m}`) && !cut.has(`${m}>${n}`)));
    if (home) home.push(n); else groups.push([n]);
  }
  const whole = split.blocked.length === groups.flatMap((g, i) =>
    groups.flatMap((h, j) => (i === j ? [] : g.flatMap((a) => h.map((b) => [a, b]))))).length;
  if (whole && groups.length > 1) return `split: ${groups.map((g) => g.join(" ")).join(" | ")}`;
  return `cut: ${split.blocked.map(([a, b]) => `${a}→${b}`).join(", ")}`;
}

// drawTimeline draws everything that does not depend on the moment.
function drawTimeline(svg, line, view) {
  const width = svg.clientWidth || 800;
  const height = TOP + LANE * line.nodes + 20;
  const x = (t) => GUTTER + ((t - view.from) / (view.to - view.from)) * (width - GUTTER - 8);
  const y = (node) => TOP + LANE * (node - 0.5);
  const inView = (from, to) => to >= view.from && from <= view.to;
  const clip = (t) => Math.min(Math.max(t, view.from), view.to);
  let s = "";

  for (const p of line.splits) {
    if (!inView(p.from, p.to)) continue;
    const a = x(clip(p.from)), b = x(clip(p.to));
    s += `<rect class="split" x="${a}" y="${TOP - 4}" width="${Math.max(1, b - a)}" height="${LANE * line.nodes + 8}"/>`;
    s += `<path class="split-edge" d="M${a} ${TOP - 4}v${LANE * line.nodes + 8}M${b} ${TOP - 4}v${LANE * line.nodes + 8}"/>`;
    if (b - a > 60) s += `<text class="split-text" x="${a + 4}" y="${TOP - 10}">${describeSplit(p, line.nodes)}</text>`;
  }
  for (const m of line.messages) {
    if (m.kind === "heartbeat" || m.kind.endsWith("Reply") || !m.arrived || !inView(m.sent, m.arrived)) continue;
    s += `<line class="message" x1="${x(m.sent)}" y1="${y(m.from)}" x2="${x(m.arrived)}" y2="${y(m.to)}"/>`;
  }
  for (let node = 1; node <= line.nodes; node++) {
    s += `<text x="0" y="${y(node) + 4}">Node ${node}</text>`;
    for (const g of segments(line, node)) {
      if (!inView(g.from, g.to)) continue;
      const a = x(clip(g.from)), w = Math.max(1, x(clip(g.to)) - a);
      if (!g.up) {
        s += `<line class="down" x1="${a}" y1="${y(node)}" x2="${a + w}" y2="${y(node)}"/>`;
        continue;
      }
      const h = { leader: 22, candidate: 12, follower: 5 }[g.role];
      const color = g.term ? termColor(g.term) : "var(--soft)";
      const fill = g.role === "candidate" ? "url(#hatch)" : color;
      s += `<rect x="${a}" y="${y(node) - h / 2}" width="${w}" height="${h}" rx="2" style="fill:${fill};color:${color}"/>`;
      if (g.role === "leader" && w > 22) {
        s += `<text class="band-text" x="${a + 6}" y="${y(node) + 4}">${w > 60 ? "term " : ""}${g.term}</text>`;
      }
    }
  }
  const step = [100, 200, 500, 1000, 2000, 5000, 10000, 30000, 60000].find((v) => x(view.from + v) - x(view.from) > 70) || 60000;
  for (let t = Math.ceil(view.from / step) * step; t <= view.to; t += step) {
    if (x(t) > width - 40) break;
    s += `<text class="soft" x="${x(t)}" y="${height - 2}">${t / 1000} s</text>`;
  }
  svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
  svg.style.height = `${height}px`;
  svg.innerHTML = `<defs><pattern id="hatch" width="6" height="6" patternUnits="userSpaceOnUse"><rect width="3" height="6" fill="var(--ink)"/></pattern></defs>${s}<g id="now"></g>`;
  return { x, y, width };
}

// drawNow draws the cursor and the messages that are on their way around this moment.
function drawNow(svg, line, scale, view, time) {
  const reach = (view.to - view.from) / 80;
  let s = "";
  for (const m of line.messages) {
    if (m.sent > time + reach) break;
    if ((m.arrived || m.sent) < time - reach || m.sent < view.from) continue;
    if (m.arrived) {
      s += `<line class="near" x1="${scale.x(m.sent)}" y1="${scale.y(m.from)}" x2="${scale.x(m.arrived)}" y2="${scale.y(m.to)}"/>`;
    } else {
      s += `<text class="lost" text-anchor="middle" x="${scale.x(m.sent)}" y="${(scale.y(m.from) + scale.y(m.to)) / 2 + 5}">×</text>`;
    }
  }
  const x = scale.x(time);
  s += `<path class="cursor" d="M${x} ${TOP - 8}v${LANE * line.nodes + 14}"/>`;
  svg.querySelector("#now").innerHTML = s;
}

const readable = (text) => text
  .replace(/^put (\S+) (.*)$/, "$1 = $2")
  .replace(/^append (\S+) (.*)$/, "$1 += $2");

// drawLogs shows as many of the newest entries as fit, so the page never scrolls sideways.
function drawLogs(table, note, line, time) {
  const frames = [];
  let first = Infinity, last = 0;
  for (let node = 1; node <= line.nodes; node++) {
    // A node that is down still has its log on disk. Show what it held before.
    let f = frameAt(line, node, time), log = null;
    if (f && !f.up) {
      const before = line.frames.filter((o) => o.node === node && o.up && o.t <= time).pop();
      log = before && before.log;
    }
    log = log || (f && f.log) || [];
    frames.push({ f, log });
    if (log.length) { first = Math.min(first, log[0].index); last = Math.max(last, log[log.length - 1].index); }
  }
  const small = table.parentElement.clientWidth < 520;
  const columns = Math.max(3, Math.floor((table.parentElement.clientWidth - (small ? 110 : 170)) / 82));
  const from = Math.max(1, last - columns + 1, Number.isFinite(first) ? first : 1);
  note.textContent = from > 1 ? `Showing entries from ${from} on. Older ones do not fit here.` : "Every column is one place in the log.";

  let head = "<tr><th scope='col'>Node</th>";
  for (let c = 0; c < columns; c++) head += `<th scope="col">${from + c}</th>`;
  let body = "";
  frames.forEach(({ f, log }, i) => {
    const down = f && !f.up;
    const state = !f ? "not started" : down ? "down, log on disk" : `${f.role}, term ${f.term || 0}`;
    body += `<tr class="${down ? "is-down" : ""}"><th scope="row">Node ${i + 1}<span>${state}</span></th>`;
    for (let c = 0; c < columns; c++) {
      const e = log.find((o) => o.index === from + c);
      if (!e) { body += "<td class='none'></td>"; continue; }
      const committed = !down && e.index <= f.commit;
      body += `<td class="entry ${committed ? "committed" : ""}" style="--term:${termColor(e.term)}" title="${committed ? "committed" : down ? "on disk" : "not committed"}"><b>${committed ? "✓ " : ""}term ${e.term}</b>${escapeText(readable(e.text))}</td>`;
    }
    body += "</tr>";
  });
  table.innerHTML = `<thead>${head}</tr></thead><tbody>${body}</tbody>`;
}

function drawEvents(list, line, time) {
  const past = line.events.filter((e) => e.t <= time).slice(-7).reverse();
  const words = (e) => {
    const split = e.kind === "split" && line.splits.find((p) => p.from === e.t);
    return split ? `Network ${describeSplit(split, line.nodes)}` : e.text;
  };
  list.innerHTML = past.length
    ? past.map((e) => `<li class="${e.kind}"><time>${Math.round(e.t)} ms</time><span>${escapeText(words(e))}</span></li>`).join("")
    : "<li><time>0 ms</time><span>Nothing yet. Press Play or move the slider.</span></li>";
}
