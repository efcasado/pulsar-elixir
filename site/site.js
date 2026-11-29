const root = document.documentElement;
const header = document.querySelector(".site-header");
const footer = document.querySelector(".site-footer");
const main = document.querySelector("main");
const sections = [...main.querySelectorAll(":scope > section")];
const scrollHint = document.querySelector(".message-scroll-hint");
const messageFigure = document.querySelector(".message-figure");
const messagePath = document.querySelector(".message-path");
const scrollMotion = window.matchMedia("(prefers-reduced-motion: no-preference)");
let pageFrame = null;
let topInset = 0;
let bottomInset = 0;

function unitProgress(value) {
  return Math.max(0, Math.min(1, value));
}

function updatePageMotion() {
  pageFrame = null;
  if (!scrollMotion.matches) return;

  const top = topInset;
  const bottom = window.innerHeight - bottomInset;
  const height = Math.max(1, bottom - top);
  // Measure the sections, then translate their contents so the motion never changes these bounds.
  const bounds = sections.map(section => section.getBoundingClientRect());
  const figure = messageFigure.getBoundingClientRect();
  const scrollTop = window.scrollY;
  const scrollEnd = root.scrollHeight - window.innerHeight;

  sections.forEach((section, index) => {
    const { top: sectionTop, bottom: sectionBottom, height: sectionHeight } = bounds[index];
    const entering = unitProgress((bottom - sectionTop) / Math.min(sectionHeight, height * 0.6));
    const leaving = 1 - unitProgress((sectionBottom - top) / Math.min(sectionHeight, height * 0.45));
    const offset = (1 - entering) * 28 - leaving * 18;
    section.style.setProperty("--section-offset", `${offset}px`);
  });

  const figureCenter = scrollTop + figure.top + figure.height / 2;
  const mintStart = Math.max(0, figureCenter - bottom + height * 0.12);
  const mintTravel = Math.max(1, Math.min(height * 0.76, scrollEnd - mintStart));
  const progress = unitProgress((scrollTop - mintStart) / mintTravel);
  // The producer and consumer are centered in the first and third columns.
  messagePath.style.setProperty("--message-position", `${(1 + 4 * progress) * 100 / 6}%`);
}

function schedulePageMotion() {
  if (scrollMotion.matches && pageFrame === null) {
    pageFrame = requestAnimationFrame(updatePageMotion);
  }
}

function updatePageInsets() {
  root.classList.toggle("has-tall-bars", header.offsetHeight + footer.offsetHeight > window.innerHeight * 0.3);
  topInset = getComputedStyle(header).position === "sticky" ? header.offsetHeight : 0;
  bottomInset = getComputedStyle(footer).position === "sticky" ? footer.offsetHeight : 0;
  root.style.setProperty("--header-height", `${topInset}px`);
  root.style.setProperty("--footer-height", `${bottomInset}px`);
  schedulePageMotion();
}

const chromeObserver = new ResizeObserver(updatePageInsets);
chromeObserver.observe(header);
chromeObserver.observe(footer);
new ResizeObserver(schedulePageMotion).observe(main);
window.addEventListener("scroll", schedulePageMotion, { passive: true });
window.addEventListener("resize", updatePageInsets);
scrollMotion.addEventListener("change", schedulePageMotion);
messagePath.classList.add("is-scroll-linked");
scrollHint.hidden = false;
updatePageInsets();

const features = document.querySelector("#feature-list");
let featureDrag = null;
let draggedFeatures = false;

function updateFeatureTrack() {
  const scrollable = features.scrollWidth > features.clientWidth;
  features.classList.toggle("is-draggable", scrollable);
  features.tabIndex = scrollable ? 0 : -1;
}

features.addEventListener("pointerdown", (event) => {
  if (!event.isPrimary || event.button !== 0 || featureDrag) return;
  draggedFeatures = false;
  if (event.pointerType !== "mouse" || !features.classList.contains("is-draggable")) return;

  featureDrag = {
    pointerId: event.pointerId,
    startX: event.clientX,
    startOffset: features.scrollLeft,
  };
});

window.addEventListener("pointermove", (event) => {
  if (event.pointerId !== featureDrag?.pointerId) return;
  if (!(event.buttons & 1)) {
    endFeatureDrag(event);
    return;
  }
  const distance = event.clientX - featureDrag.startX;
  if (!draggedFeatures && Math.abs(distance) < 6) return;

  if (!draggedFeatures) {
    features.setPointerCapture(event.pointerId);
    features.classList.add("is-dragging");
    features.focus({ preventScroll: true });
    draggedFeatures = true;
  }
  features.scrollLeft = featureDrag.startOffset - distance;
});

function endFeatureDrag(event) {
  if (event && event.pointerId !== featureDrag?.pointerId) return;
  featureDrag = null;
  features.classList.remove("is-dragging");
}

window.addEventListener("pointerup", endFeatureDrag);
window.addEventListener("pointercancel", endFeatureDrag);
window.addEventListener("blur", () => endFeatureDrag());
features.addEventListener("lostpointercapture", endFeatureDrag);
features.addEventListener("dragstart", (event) => {
  if (featureDrag) event.preventDefault();
});
features.addEventListener("selectstart", (event) => {
  if (featureDrag) event.preventDefault();
});
features.addEventListener("click", (event) => {
  if (!draggedFeatures || event.detail === 0) return;
  // Some browsers still dispatch a click on the original card after a drag.
  event.preventDefault();
  event.stopPropagation();
}, true);
new ResizeObserver(updateFeatureTrack).observe(features);
updateFeatureTrack();

const selector = document.querySelector(".subscription-selector");
const modeButtons = [...selector.querySelectorAll("button")];
const demo = document.querySelector("#subscription-demo");
const description = demo.querySelector(".subscription-description");
const [queue, consumerA, consumerB] = demo.querySelectorAll(".message-list");
const [stateA, stateB] = demo.querySelectorAll(".lane-state");
const messages = [...queue.children];
const deliver = demo.querySelector("#deliver-message");
const disconnect = demo.querySelector("#disconnect-consumer");
const reset = demo.querySelector("#reset-routing");
const [statusMode, status] = demo.querySelector(".routing-status").children;

const states = {
  exclusive: ["Connected", "Rejected"],
  shared: ["Connected", "Connected"],
  key_shared: ["Connected", "Connected"],
  failover: ["Active", "Standby"],
};

let mode = "shared";
let nextMessage = 0;
let disconnected = false;

function resetRouting() {
  nextMessage = 0;
  disconnected = false;
  for (const message of messages) message.classList.remove("is-delivered");
  queue.append(...messages);

  [stateA.textContent, stateB.textContent] = states[mode];
  disconnect.hidden = mode !== "failover";
  disconnect.setAttribute("aria-disabled", "false");
  deliver.setAttribute("aria-disabled", "false");
  statusMode.textContent = "";
  status.textContent = `${messages.length} messages ready to deliver.`;
}

function selectMode(value) {
  mode = value;
  for (const button of modeButtons) {
    button.setAttribute("aria-pressed", button.dataset.mode === mode);
  }
  description.textContent = document.querySelector(`#mode-${mode}`).textContent;
  resetRouting();
  const selected = modeButtons.find(button => button.dataset.mode === mode);
  statusMode.textContent = `${selected.textContent} selected. ${description.textContent} `;
}

function routesToB(message) {
  switch (mode) {
    case "shared": return nextMessage % 2 === 1;
    case "key_shared": return message.dataset.key === "blue";
    case "failover": return disconnected;
    default: return false;
  }
}

deliver.addEventListener("click", () => {
  const message = messages[nextMessage];
  if (!message) return;

  const toB = routesToB(message);
  const recipient = toB ? consumerB : consumerA;
  recipient.append(message);
  message.classList.add("is-delivered");
  nextMessage += 1;

  const remaining = messages.length - nextMessage;
  if (remaining === 0) {
    deliver.setAttribute("aria-disabled", "true");
    disconnect.setAttribute("aria-disabled", "true");
  }
  const summary = remaining === 0 ? "All messages delivered." : `${remaining} remaining.`;
  statusMode.textContent = "";
  status.textContent = `${message.textContent} delivered to Consumer ${toB ? "B" : "A"}. ${summary}`;
});

disconnect.addEventListener("click", () => {
  if (disconnect.getAttribute("aria-disabled") === "true") return;

  disconnected = true;
  stateA.textContent = "Disconnected";
  stateB.textContent = "Active";
  disconnect.setAttribute("aria-disabled", "true");
  statusMode.textContent = "";
  status.textContent = "Consumer A disconnected. Consumer B will receive the remaining messages.";
});

for (const button of modeButtons) {
  button.addEventListener("click", () => {
    if (button.dataset.mode !== mode) selectMode(button.dataset.mode);
  });
}

reset.addEventListener("click", resetRouting);
selectMode(mode);
selector.hidden = false;
demo.hidden = false;
document.querySelector(".subscription-summaries").hidden = true;
