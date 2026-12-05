// Scroll-driven chapters for the landing page.
//
// Each `.scene` pins its `.stage` while the page scrolls through `--travel`
// pixels, and maps that distance to 0..1 progress. A scene stays in normal
// flow when its stage does not fit the viewport or the visitor prefers
// reduced motion. The IEx walkthrough then follows the reading position, and
// the subscription demo shows manual controls.
//
// When the IEx transcript is taller than its window, the page scroll slides
// the text inside the window, so the shell never needs its own scrollbar.

const root = document.documentElement;
const header = document.querySelector(".site-header");
const motion = matchMedia("(prefers-reduced-motion: no-preference)");
const wide = matchMedia("(min-width: 48rem)");

const clamp01 = (value) => Math.max(0, Math.min(1, value));

let headerHeight = 0;
let frame = null;

function sceneStart(scene) {
  return window.scrollY + scene.el.getBoundingClientRect().top - headerHeight;
}

function sceneProgress(scene) {
  return clamp01((headerHeight - scene.el.getBoundingClientRect().top) / scene.travel);
}

function scrollToProgress(scene, progress, smooth = false) {
  window.scrollTo({
    top: Math.ceil(sceneStart(scene) + clamp01(progress) * scene.travel),
    behavior: smooth && motion.matches ? "smooth" : "instant",
  });
}

function stageFits(scene) {
  const stage = scene.el.querySelector(".stage");
  const inner = stage.querySelector(".stage-inner");
  const style = getComputedStyle(stage);
  const room = stage.clientHeight - parseFloat(style.paddingTop) - parseFloat(style.paddingBottom);
  return inner.offsetHeight <= room + 1;
}

/* ---------- IEx walkthrough ---------- */

const demoEl = document.querySelector("#demo");
const terminal = demoEl.querySelector(".terminal");
const terminalBody = terminal.querySelector(".terminal-body");
const code = terminal.querySelector(".code");
const steps = [...demoEl.querySelectorAll(".step")];
const flow = demoEl.querySelector(".flow");
const flowNodes = Object.fromEntries([...flow.querySelectorAll(".flow-node")].map((node) => [node.dataset.node, node]));
const flowMessage = flow.querySelector(".flow-message");
const flowCaption = flow.querySelector(".flow-caption");
// Share of the pinned scroll distance given to each step. Publishing gets more
// room so the message visibly travels across the diagram.
const stepWeights = [1, 1, 1, 1, 1.8, 1.2];
const weightTotal = stepWeights.reduce((sum, weight) => sum + weight, 0);
const SEND = 4;
let demoState = "";
let codeShiftMax = 0;
let stepOffsets = [];

function measureCode() {
  const style = getComputedStyle(terminalBody);
  const padding = parseFloat(style.paddingTop) + parseFloat(style.paddingBottom);
  codeShiftMax = Math.max(0, code.offsetHeight + padding - terminalBody.clientHeight);
  terminal.classList.toggle("is-clipped", demo.travel > 0 && codeShiftMax > 1);
  stepOffsets = steps.map((step) => [step.offsetTop - steps[0].offsetTop, step.offsetHeight]);
}

// Keep the current line near the middle of the shell window.
function scrollCode(index, fraction) {
  if (!codeShiftMax) return code.style.removeProperty("--code-shift");
  const [top, height] = stepOffsets[index];
  const target = top + fraction * height - terminalBody.clientHeight * 0.4;
  code.style.setProperty("--code-shift", `${Math.round(Math.max(0, Math.min(codeShiftMax, target)))}px`);
}

// The message pauses briefly at the topic between the producer and consumer.
function messagePosition(fraction) {
  if (fraction < 0.42) return (fraction / 0.42) * 0.5;
  if (fraction < 0.58) return 0.5;
  return 0.5 + ((fraction - 0.58) / 0.42) * 0.5;
}

function renderDemo(index, fraction) {
  const at = index < SEND ? 0 : index > SEND ? 1 : messagePosition(fraction);
  const key = `${index}:${at.toFixed(3)}`;
  if (key === demoState) return;
  demoState = key;

  for (const [i, step] of steps.entries()) {
    step.classList.toggle("is-done", i < index);
    step.classList.toggle("is-current", i === index);
  }
  flow.dataset.step = index;
  // The topic is up once the client connects; the consumer subscribes before
  // the producer starts.
  flowNodes.topic.classList.add("is-on");
  flowNodes.consumer.classList.toggle("is-on", index >= 2);
  flowNodes.producer.classList.toggle("is-on", index >= 3);
  flowMessage.style.setProperty("--at", at);
  flowCaption.textContent = steps[index].dataset.caption;
}

function pinnedDemo(progress) {
  let position = progress * weightTotal;
  for (const [index, weight] of stepWeights.entries()) {
    if (position < weight || index === stepWeights.length - 1) {
      const fraction = clamp01(position / weight);
      scrollCode(index, fraction);
      return renderDemo(index, fraction);
    }
    position -= weight;
  }
}

// Unpinned, the step under a reading line near the middle of the viewport is
// current. Publishing spans the send call and its output.
function flowingDemo() {
  const line = window.innerHeight * 0.62;
  const sendTop = steps[SEND].getBoundingClientRect().top;
  const outputBottom = steps[SEND + 1].getBoundingClientRect().bottom;

  if (line >= sendTop) {
    const fraction = clamp01((line - sendTop) / (outputBottom - sendTop));
    return fraction < 1 ? renderDemo(SEND, fraction) : renderDemo(SEND + 1, 1);
  }
  for (let index = SEND - 1; index > 0; index--) {
    if (line >= steps[index].getBoundingClientRect().top) return renderDemo(index, 1);
  }
  renderDemo(0, 1);
}

const demo = {
  el: demoEl,
  travel: 0,
  measure: () => Math.round(Math.max(1000, window.innerHeight * 1.5)),
  // Pin only when the shell window can still show a useful number of lines.
  fits: () => terminalBody.clientHeight >= 150,
  update(progress) {
    if (!motion.matches) return;
    progress === null ? flowingDemo() : pinnedDemo(progress);
  },
};

/* ---------- Features ---------- */

const featuresEl = document.querySelector("#features");
const featureWindow = featuresEl.querySelector(".feature-window");
const featureTrack = featuresEl.querySelector(".feature-track");
const featureProgress = featuresEl.querySelector(".feature-progress");
let featureOverflow = 0;

const features = {
  el: featuresEl,
  travel: 0,
  measure() {
    const horizontal = wide.matches;
    featuresEl.dataset.axis = horizontal ? "x" : "y";
    featureOverflow = horizontal
      ? featureTrack.offsetWidth - featureWindow.clientWidth
      : featureTrack.offsetHeight - featureWindow.clientHeight;
    if (featureOverflow <= 48) return 0;
    return Math.round(Math.max(480, featureOverflow * (horizontal ? 1.3 : 1.1)));
  },
  // On narrow screens, show about three cards at a time.
  fits: () => wide.matches || featureWindow.clientHeight >= 260,
  update(progress) {
    const shift = progress === null ? 0 : progress * featureOverflow;
    featureTrack.style.setProperty("--shift", `${shift}px`);
    featureProgress.style.setProperty("--progress", progress ?? 0);
  },
};

// Keep keyboard focus visible: scroll the page to the position where the
// focused card is on screen.
featureTrack.addEventListener("focusin", (event) => {
  if (!features.travel) return;
  const card = event.target.closest(".feature");
  const horizontal = featuresEl.dataset.axis === "x";
  const style = getComputedStyle(featureTrack);
  const gutter = parseFloat(horizontal ? style.paddingLeft : style.paddingTop);
  // The transformed track is the cards' offset parent.
  const start = horizontal ? card.offsetLeft : card.offsetTop;
  const size = horizontal ? card.offsetWidth : card.offsetHeight;
  const room = horizontal ? featureWindow.clientWidth : featureWindow.clientHeight;
  const shift = featureOverflow * sceneProgress(features);
  const visible = start - shift >= 0 && start + size - shift <= room;
  if (!visible) scrollToProgress(features, (start - gutter) / featureOverflow);
});

/* ---------- Subscription types ---------- */

const subsEl = document.querySelector("#subscriptions");
const tabs = [...subsEl.querySelectorAll(".sub-tabs button")];
const description = subsEl.querySelector(".sub-description");
const board = subsEl.querySelector(".board");
const [queue, laneA, laneB] = board.querySelectorAll(".tokens");
const consumerLanes = [...board.querySelectorAll(".lane-consumer")];
const pills = [...board.querySelectorAll(".pill")];
const tokens = [...queue.children];
const deliverButton = subsEl.querySelector("#deliver-next");
const resetButton = subsEl.querySelector("#reset-routing");
const announcement = subsEl.querySelector("#routing-announcement");
const [forkStem, forkA, forkB] = board.querySelectorAll(".fork path");
const OFFLINE = new Set(["Rejected", "Disconnected"]);
let forkTimer = null;

// Briefly light the branch a message travels along.
function flashFork(branches) {
  if (!branches.length || !motion.matches) return;
  clearTimeout(forkTimer);
  for (const path of [forkStem, forkA, forkB]) path.classList.toggle("is-hot", path === forkStem || branches.includes(path));
  forkTimer = setTimeout(() => {
    for (const path of [forkStem, forkA, forkB]) path.classList.remove("is-hot");
  }, 420);
}

const MODES = {
  exclusive: {
    description: "Only one consumer can attach. A second one is rejected.",
    states: ["Connected", "Rejected"],
    toB: () => false,
  },
  shared: {
    description: "Messages are spread across consumers, in no particular order.",
    states: ["Connected", "Connected"],
    toB: (token, index) => index % 2 === 1,
  },
  key_shared: {
    description: "Each key sticks to one consumer, so order holds per key.",
    states: ["Connected", "Connected"],
    toB: (token) => token.dataset.key === "blue",
  },
  failover: {
    description: "One consumer is active. The standby takes over when it drops.",
    states: ["Active", "Standby"],
    toB: (token, index) => index >= 3,
  },
};
// Failover has one extra event: consumer A disconnects after message 3.
const FAILOVER_AT = 3;

let mode = null;
let step = -1;

const lastStep = () => tokens.length + (mode === "failover" ? 1 : 0);

function setLaneState(index, state) {
  pills[index].textContent = state;
  pills[index].dataset.state = state;
  consumerLanes[index].dataset.state = state;
  [forkA, forkB][index].classList.toggle("is-off", OFFLINE.has(state));
}

// Move tokens with a FLIP animation so each message glides to its lane.
function renderRouting(next, animate) {
  if (next === step) return;
  step = next;
  const failedOver = mode === "failover" && step > FAILOVER_AT;
  const delivered = step - (failedOver ? 1 : 0);
  const before = animate && motion.matches ? new Map(tokens.map((token) => [token, token.getBoundingClientRect()])) : null;
  const reached = new Set();

  for (const [index, token] of tokens.entries()) {
    const lane = index >= delivered ? queue : MODES[mode].toB(token, index) ? laneB : laneA;
    if (token.parentElement === lane) continue;
    const after = [...lane.children].find((other) => tokens.indexOf(other) > index);
    lane.insertBefore(token, after ?? null);
    if (lane === laneA) reached.add(forkA);
    if (lane === laneB) reached.add(forkB);
  }

  const [stateA, stateB] = failedOver ? ["Disconnected", "Active"] : MODES[mode].states;
  setLaneState(0, stateA);
  setLaneState(1, stateB);

  deliverButton.textContent = mode === "failover" && step === FAILOVER_AT ? "Disconnect A" : "Deliver next";
  deliverButton.setAttribute("aria-disabled", step >= lastStep());

  if (!before) return;
  flashFork([...reached]);
  for (const token of tokens) {
    const from = before.get(token);
    const to = token.getBoundingClientRect();
    const dx = from.left - to.left;
    const dy = from.top - to.top;
    if (Math.abs(dx) < 1 && Math.abs(dy) < 1) continue;
    token.animate(
      [{ transform: `translate(${dx}px, ${dy}px)` }, { transform: "none" }],
      { duration: 420, easing: "cubic-bezier(0.2, 0.7, 0.2, 1)" },
    );
  }
}

function selectMode(next) {
  if (next === mode) return;
  const switching = mode !== null;
  mode = next;
  for (const tab of tabs) tab.setAttribute("aria-pressed", tab.dataset.mode === mode);
  description.textContent = MODES[mode].description;
  step = -1;
  renderRouting(0, false);

  if (switching && motion.matches) {
    const fade = [{ opacity: 0.35 }, { opacity: 1 }];
    description.animate(fade, { duration: 280, easing: "ease-out" });
    board.animate(fade, { duration: 280, easing: "ease-out" });
  }
}

const subscriptions = {
  el: subsEl,
  travel: 0,
  measure: () => Math.round(tabs.length * Math.max(420, window.innerHeight * 0.6)),
  update(progress) {
    if (progress === null) return;
    const position = progress * tabs.length;
    const index = Math.min(Math.floor(position), tabs.length - 1);
    const fraction = position - index;
    selectMode(tabs[index].dataset.mode);
    tabs[index].style.setProperty("--progress", fraction);

    // Hold the empty board briefly, deliver, then hold the result.
    const local = clamp01((fraction - 0.06) / 0.8);
    renderRouting(Math.min(lastStep(), Math.floor(local * (lastStep() + 1))), true);
  },
};

for (const [index, tab] of tabs.entries()) {
  tab.addEventListener("click", () => {
    if (subscriptions.travel) {
      scrollToProgress(subscriptions, (index + 0.02) / tabs.length, true);
    } else {
      selectMode(tab.dataset.mode);
      announcement.textContent = `${tab.textContent}. ${description.textContent}`;
    }
  });
}

deliverButton.addEventListener("click", () => {
  if (step >= lastStep()) return;
  renderRouting(step + 1, true);
  const failedOver = mode === "failover" && step === FAILOVER_AT + 1;
  const delivered = tokens[step - (mode === "failover" && step > FAILOVER_AT ? 2 : 1)];
  announcement.textContent = failedOver
    ? "Consumer A disconnected. Consumer B takes over."
    : `Message ${delivered.querySelector("b").textContent} to Consumer ${delivered.parentElement === laneB ? "B" : "A"}.`;
});

resetButton.addEventListener("click", () => {
  renderRouting(0, true);
  announcement.textContent = "Board reset.";
});

selectMode("exclusive");

/* ---------- Install line ---------- */

for (const button of document.querySelectorAll(".copy-button")) {
  const source = document.getElementById(button.dataset.copy);
  const status = document.querySelector("#copy-status");
  let timer = null;
  if (!navigator.clipboard) continue;
  button.hidden = false;
  button.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(source.textContent.trim());
    } catch {
      return;
    }
    button.classList.add("is-copied");
    status.textContent = "Copied to clipboard.";
    clearTimeout(timer);
    timer = setTimeout(() => {
      button.classList.remove("is-copied");
      status.textContent = "";
    }, 1600);
  });
}

/* ---------- Layout and scrolling ---------- */

const scenes = [demo, features, subscriptions];

function update() {
  frame = null;
  for (const scene of scenes) scene.update(scene.travel ? sceneProgress(scene) : null);
}

function schedule() {
  frame ??= requestAnimationFrame(update);
}

function layout() {
  // Measuring briefly collapses the chapters, and the browser would clamp the
  // scroll position to the shorter page.
  const scrollTop = window.scrollY;
  headerHeight = getComputedStyle(header).position === "sticky" ? header.offsetHeight : 0;
  root.style.setProperty("--header-h", `${headerHeight}px`);
  root.classList.add("is-jumping");

  for (const scene of scenes) {
    scene.el.style.removeProperty("--travel");
    scene.el.classList.toggle("is-pinned", motion.matches);
    let travel = motion.matches ? scene.measure() : 0;
    if (travel > 0 && !(stageFits(scene) && (scene.fits?.() ?? true))) travel = 0;
    scene.travel = travel;
    scene.el.classList.toggle("is-pinned", travel > 0);
    scene.el.style.setProperty("--travel", `${travel}px`);
  }

  demoEl.classList.toggle("is-live", motion.matches);
  demoState = "";
  measureCode();
  if (window.scrollY !== scrollTop) window.scrollTo({ top: scrollTop, behavior: "instant" });
  root.classList.remove("is-jumping");
  update();
}

// Mobile browsers resize the viewport as their toolbars slide in and out.
// Only rebuild the layout when the size changes meaningfully.
let lastSize = [window.innerWidth, window.innerHeight];
function onResize() {
  const [width, height] = lastSize;
  if (window.innerWidth === width && Math.abs(window.innerHeight - height) < 120) return schedule();
  lastSize = [window.innerWidth, window.innerHeight];
  layout();
}

window.addEventListener("scroll", schedule, { passive: true });
window.addEventListener("resize", onResize);
motion.addEventListener("change", layout);
wide.addEventListener("change", layout);
new ResizeObserver(() => layout()).observe(header);

// Restore the scroll position on reload and back/forward ourselves: the
// browser would restore it before the pinned chapters reach their full height.
const navigation = performance.getEntriesByType("navigation")[0]?.type;
const savedScroll = Number(sessionStorage.getItem("scrollY")) || 0;
history.scrollRestoration = "manual";
window.addEventListener("pagehide", () => sessionStorage.setItem("scrollY", String(Math.round(window.scrollY))));

function restoreScroll() {
  if (!savedScroll || location.hash || !["reload", "back_forward"].includes(navigation)) return;
  window.scrollTo({ top: savedScroll, behavior: "instant" });
}

layout();
if (document.fonts) {
  document.fonts.ready.then(() => {
    layout();
    restoreScroll();
  });
} else {
  restoreScroll();
}
