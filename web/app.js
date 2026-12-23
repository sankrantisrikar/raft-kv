"use strict";

const $ = (id) => document.getElementById(id);
const REPLAY = document.querySelector('meta[name="mode"]').content === "replay";
const STILL = matchMedia("(prefers-reduced-motion: reduce)").matches;
const CHAPTER_SECONDS = 5;
const LIVE_WINDOW = 15000; // Milliseconds of the real cluster to show at once.

const state = {
  runs: {},          // The story, a random seed or the real cluster.
  shown: "story",
  time: 0,
  view: { from: 0, to: 1 },
  scale: null,
  playing: null,     // { until, speed, last }
  step: 0,
  killed: false,     // Whether step 7 has done its work.
  polling: null,
  facts: null,
};
const line = () => state.runs[state.shown];

async function getJSON(path, options) {
  let answer;
  try {
    answer = await fetch(path, options);
  } catch {
    throw new Error("The demo program does not answer. Start it again with: make demo");
  }
  const body = await answer.json().catch(() => ({}));
  if (!answer.ok) throw new Error(body.error || `${path} could not be read (error ${answer.status})`);
  return body;
}

function showError(error) {
  $("error").hidden = !error;
  $("error").textContent = error ? error.message : "";
}

// ---- The main view ----

function show(name, time) {
  state.shown = name;
  const run = line();
  const real = run.source === "cluster";
  const from = real ? Math.max(run.from || 0, run.end - LIVE_WINDOW) : 0;
  state.view = { from, to: Math.max(run.end, from + (real && !REPLAY ? 5000 : 1)) };
  $("tab-simulation").setAttribute("aria-pressed", String(!real));
  $("tab-cluster").setAttribute("aria-pressed", String(real));
  $("seed-form").hidden = real;
  $("cluster-buttons").hidden = !real;
  document.querySelectorAll(".only-sim").forEach((e) => { e.hidden = real; });
  $("source").textContent = real
    ? `${REPLAY ? "Recorded from" : "Live from"} three separate processes on one machine, talking over TCP and syncing to disk. The page asks each node 20 times a second, so shorter changes are not visible.`
    : `${name === "story" ? "A simulation with planned faults" : "A simulation with random faults"}, seed ${run.seed}. The network, disk and clock are simulated. The consensus code is the real one. Heartbeats show only near the cursor.`;
  $("time").min = Math.floor(state.view.from);
  $("time").max = Math.ceil(state.view.to);
  state.scale = drawTimeline($("timeline"), run, state.view);
  seek(time);
}

function seek(time) {
  state.time = Math.min(Math.max(time, state.view.from), state.view.to);
  $("time").value = Math.round(state.time);
  $("clock").textContent = `${Math.round(state.time)} ms`;
  drawNow($("timeline"), line(), state.scale, state.view, state.time);
  drawLogs($("logs"), $("log-note"), line(), state.time);
  drawEvents($("events"), line(), state.time);
}

function play(until, seconds) {
  if (STILL) { seek(until); return; }
  state.playing = { until, speed: (until - state.time) / seconds, last: null };
  $("play").textContent = "Pause";
  requestAnimationFrame(advance);
}

function pause() {
  state.playing = null;
  $("play").textContent = "Play";
}

function advance(now) {
  const p = state.playing;
  if (!p) return;
  if (p.last !== null) seek(Math.min(p.until, state.time + (p.speed * (now - p.last)) / 1000));
  p.last = now;
  if (state.time >= p.until) pause(); else requestAnimationFrame(advance);
}

// ---- The real cluster ----

async function refreshCluster() {
  const old = state.runs.cluster;
  state.runs.cluster = await getJSON("cluster.json");
  if (old && old.from) state.runs.cluster.from = old.from;
}

// watchCluster follows the live cluster until another run is shown.
async function watchCluster() {
  clearTimeout(state.polling);
  try {
    await refreshCluster();
    if (state.shown === "cluster") {
      show("cluster", state.runs.cluster.end);
      state.polling = setTimeout(watchCluster, 200);
    }
  } catch (error) { showError(error); }
}

async function showCluster() {
  pause();
  showError(null);
  if (!state.runs.cluster) await refreshCluster();
  if (REPLAY) { show("cluster", state.runs.cluster.end); return; }
  state.shown = "cluster";
  await watchCluster();
}

async function act(name) {
  const buttons = [...document.querySelectorAll("[data-action]"), $("next")];
  buttons.forEach((b) => { b.disabled = true; });
  showError(null);
  try {
    await getJSON(`api/${name}`, { method: "POST" });
    return true;
  } catch (error) {
    showError(error);
    return false;
  } finally {
    buttons.forEach((b) => { b.disabled = false; });
  }
}

// ---- The guided demo ----

function steps() {
  const chapters = state.runs.story.chapters.map((c) => ({
    title: c.title, text: c.text, button: "Next",
    enter() { show("story", c.from); play(c.to, CHAPTER_SECONDS); },
  }));
  return [...chapters, {
    title: "The same code on real processes",
    text: REPLAY
      ? "This part was recorded from three processes on one machine. A client writes a value, the leader is killed with SIGKILL, the client writes again, and the node restarts."
      : "Three processes run on your machine now. The button writes a value, kills the leader with SIGKILL, writes again and restarts the node.",
    button: REPLAY ? "Play the recording" : "Kill the leader",
    async enter() {
      state.killed = false;
      await showCluster();
      if (REPLAY) seek(state.view.from);
    },
    async work() {
      if (REPLAY) play(state.view.to, 8);
      else {
        $("step-text").textContent = "Working: write, kill, write again, restart. Watch the lanes.";
        if (!await act("failover")) return;
        $("step-text").textContent = "Done. The second write waited until a new leader was elected. The list shows how long. The restarted node has the same log again.";
      }
      state.killed = true;
      $("next").textContent = "Next";
    },
  }, {
    title: "How do we know it is right?",
    text: state.facts.summary,
    button: "Start again",
    enter() { show("story", line() === state.runs.story ? state.time : state.runs.story.end); },
  }];
}

async function goTo(step) {
  const all = steps();
  const s = all[step];
  state.step = step;
  pause();
  showError(null);
  $("step-count").textContent = `Step ${step + 1} of ${all.length}`;
  $("step-title").textContent = s.title;
  $("step-text").textContent = s.text;
  $("next").textContent = s.button;
  $("back").disabled = step === 0;
  document.querySelector("main").classList.toggle("results-first", step === all.length - 1);
  try { await s.enter(); } catch (error) { showError(error); }
}

async function next() {
  const all = steps();
  const s = all[state.step];
  if (s.work && !state.killed) { await s.work(); return; }
  await goTo((state.step + 1) % all.length);
}

// ---- Results ----

const count = (n) => n.toLocaleString("en-US");
const median = (values) => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)];

async function loadFacts() {
  const [sim, mutation, bench] = await Promise.all(
    ["sim", "mutation", "bench"].map((name) => getJSON(`results/${name}.json`)));
  const caught = mutation.mutants.filter((m) => m.caught_by_simulator).length;
  const failures = bench.failover_ms;
  const facts = [
    [count(sim.runs), `simulated runs, ${sim.failures.length === 0 ? "no" : sim.failures.length} broken rules`],
    [count(sim.total.crashes), `simulated crashes, ${count(sim.total.crashes_mid_io)} of them during a disk write or a send`],
    [`${caught} of ${mutation.mutants.length}`, "deliberate bugs found by the simulator. The unchanged code passed the same check first"],
    [`${Math.round(median(failures))} ms`, `median time to a new confirmed write after the leader is killed (real processes, ${failures.length} kills, ${Math.round(Math.min(...failures))} to ${Math.round(Math.max(...failures))} ms)`],
  ];
  $("facts").innerHTML = facts.map(([n, text]) => `<div><dt>${escapeText(n)}</dt><dd>${escapeText(text)}</dd></div>`).join("");
  $("mutants").innerHTML = "<thead><tr><th>Bug</th><th class='file'>File</th><th>Broken rule</th><th>First seed</th></tr></thead><tbody>"
    + mutation.mutants.map((m) => `<tr><td>${escapeText(m.name)}</td><td class="file">${escapeText(m.file)}</td><td>${m.caught_by_simulator ? escapeText(m.rule) : "not found by the simulator"}</td><td>${m.seed || "none"}</td></tr>`).join("") + "</tbody>";
  return {
    summary: `The simulator ran ${count(sim.runs)} different seeds with crashes, splits, lost and repeated messages. It checked Raft's rules after every step and the clients' answers at the end. Then ${mutation.mutants.length} bugs were put in on purpose, and it found ${caught}. The numbers are below.`,
  };
}

// ---- Start ----

function connectControls() {
  $("next").addEventListener("click", next);
  $("back").addEventListener("click", () => goTo(state.step - 1));
  $("time").addEventListener("input", () => { pause(); clearTimeout(state.polling); seek(Number($("time").value)); });
  $("play").addEventListener("click", () => {
    if (state.playing) { pause(); return; }
    clearTimeout(state.polling);
    if (state.time >= state.view.to - 1) seek(state.view.from);
    const length = state.view.to - state.view.from;
    play(state.view.to, Math.max(1, (20 * (state.view.to - state.time)) / length));
  });
  $("tab-simulation").addEventListener("click", () => { pause(); show("story", 0); });
  $("tab-cluster").addEventListener("click", () => showCluster().catch(showError));
  document.querySelectorAll("[data-action]").forEach((b) => b.addEventListener("click", async () => {
    await act(b.dataset.action);
    await showCluster().catch(showError);
  }));
  $("seed-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    pause();
    showError(null);
    try {
      state.runs.random = await getJSON(`api/sim?seed=${encodeURIComponent($("seed").value)}`);
      show("random", 0);
      play(state.view.to, 20);
    } catch (error) { showError(error); }
  });
  let width = innerWidth;
  addEventListener("resize", () => {
    if (innerWidth === width || !line()) return;
    width = innerWidth;
    show(state.shown, state.time);
  });
}

async function start() {
  if (REPLAY) {
    const info = await getJSON("recording.json");
    $("replay-notice").hidden = false;
    $("replay-notice").textContent = `Recorded on ${info.date.slice(0, 10)} at commit ${info.commit}. Nothing is running behind this page.`;
    document.querySelectorAll("[data-action], #seed-form input, #seed-form button").forEach((e) => {
      e.disabled = true;
      e.title = "Works only when the project runs on your machine";
    });
  }
  [state.runs.story, state.facts] = await Promise.all([getJSON("story.json"), loadFacts()]);
  connectControls();
  $("next").disabled = false;
  await goTo(0);
  document.body.dataset.ready = "yes"; // Tests wait for this before they click.
}

start().catch((error) => {
  $("step-count").textContent = "Not loaded";
  $("step-title").textContent = "The page could not load its data";
  showError(error);
});
