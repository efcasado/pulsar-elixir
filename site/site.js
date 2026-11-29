const features = document.querySelector("#feature-list");
const featureControls = document.querySelector(".feature-controls");
const [previousFeatures, nextFeatures] = featureControls.querySelectorAll("button");
const [firstFeature, secondFeature] = features.children;
let targetOffset = null;

function updateFeatureControls() {
  const end = features.scrollWidth - features.clientWidth;
  const scrollable = end > 1;
  if (!scrollable && featureControls.contains(document.activeElement)) {
    document.querySelector("#features-title").focus({ preventScroll: true });
  }
  featureControls.hidden = !scrollable;

  if (targetOffset !== null && Math.abs(features.scrollLeft - targetOffset) <= 1) {
    targetOffset = null;
  }
  const position = targetOffset ?? features.scrollLeft;
  previousFeatures.setAttribute("aria-disabled", position <= 1);
  nextFeatures.setAttribute("aria-disabled", position >= end - 1);
}

function clearFeatureTarget() {
  targetOffset = null;
  updateFeatureControls();
}

for (const control of [previousFeatures, nextFeatures]) {
  control.addEventListener("click", () => {
    if (control.getAttribute("aria-disabled") === "true") return;

    const cardSpacing = secondFeature.getBoundingClientRect().left - firstFeature.getBoundingClientRect().left;
    const end = features.scrollWidth - features.clientWidth;
    if (cardSpacing <= 0 || end <= 1) return;

    const position = targetOffset ?? features.scrollLeft;
    const card = control === nextFeatures
      ? Math.floor((position + 1) / cardSpacing) + 1
      : Math.ceil((position - 1) / cardSpacing) - 1;
    const nextOffset = card * cardSpacing;
    targetOffset = Math.max(0, Math.min(end, nextOffset));
    features.scrollTo({ left: targetOffset });
    updateFeatureControls();
  });
}

features.addEventListener("scroll", updateFeatureControls, { passive: true });
for (const event of ["pointerdown", "keydown", "focusin", "scrollend"]) {
  features.addEventListener(event, clearFeatureTarget);
}
features.addEventListener("wheel", clearFeatureTarget, { passive: true });
new ResizeObserver(clearFeatureTarget).observe(features);
updateFeatureControls();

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
