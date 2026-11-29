const root = document.documentElement;
const header = document.querySelector(".site-header");
const transcript = document.querySelector("#iex-transcript");
const scrollHint = document.querySelector(".message-scroll-hint");
const messagePath = document.querySelector(".message-path");
const scrollMotion = window.matchMedia("(prefers-reduced-motion: no-preference)");
let pageFrame = null;

function unitProgress(value) {
  return Math.max(0, Math.min(1, value));
}

function updateMessagePosition() {
  const travel = transcript.scrollHeight - transcript.clientHeight;
  const scrollable = travel > 1;
  messagePath.classList.toggle("is-scroll-linked", scrollable);
  scrollHint.hidden = !scrollable;
  if (!scrollable) return;

  const progress = unitProgress(transcript.scrollTop / travel);
  // The producer and consumer are centered in the first and third columns.
  messagePath.style.setProperty("--message-position", `${(1 + 4 * progress) * 100 / 6}%`);
}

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

const featureChapter = document.querySelector("#feature-chapter");
const subscriptionChapter = document.querySelector("#subscription-chapter");
const subscriptionPanel = subscriptionChapter.firstElementChild;
const selector = document.querySelector(".subscription-selector");
const modeButtons = [...selector.querySelectorAll("button")];
const demo = document.querySelector("#subscription-demo");
const description = demo.querySelector(".subscription-description");
const [queue, consumerA, consumerB] = demo.querySelectorAll(".message-list");
const [stateA, stateB] = demo.querySelectorAll(".lane-state");
const messages = [...queue.children];
const deliver = demo.querySelector("#deliver-message");
const reset = demo.querySelector("#reset-routing");
const [statusMode, status] = demo.querySelector(".routing-status").children;
const routingAnnouncement = demo.querySelector("#routing-announcement");

const states = {
  exclusive: ["Connected", "Rejected"],
  shared: ["Connected", "Connected"],
  key_shared: ["Connected", "Connected"],
  failover: ["Active", "Standby"],
};

let mode = "shared";
let step = -1;
let chapterTop = 0;
let chapterRoom = 0;
let featureTravel = 0;
let lastFeatureProgress = null;
let subscriptionRunway = 0;
let subscriptionTravel = 0;
let scene = -1;
let sceneDirection = 1;

function eventCount(type) {
  return messages.length + (type === "failover" ? 1 : 0);
}

function routesToB(type, message, index) {
  switch (type) {
    case "shared": return index % 2 === 1;
    case "key_shared": return message.dataset.key === "blue";
    case "failover": return index >= 3;
    default: return false;
  }
}

function renderRouting(position) {
  if (step === position) return;
  step = position;
  const failedOver = mode === "failover" && step > 3;
  const delivered = step - (failedOver ? 1 : 0);

  for (const [index, message] of messages.entries()) {
    const lane = index >= delivered ? queue : routesToB(mode, message, index) ? consumerB : consumerA;
    if (message.parentElement === lane) continue;

    const after = [...lane.children].find(child => messages.indexOf(child) > index);
    lane.insertBefore(message, after ?? null);
    message.classList.toggle("is-delivered", lane !== queue);
  }

  [stateA.textContent, stateB.textContent] = failedOver ? ["Disconnected", "Active"] : states[mode];
  deliver.textContent = mode === "failover" && step === 3 ? "Fail over" : "Deliver next";
  deliver.setAttribute("aria-disabled", step >= eventCount(mode));
  statusMode.textContent = "";

  const remaining = messages.length - delivered;
  if (mode === "failover" && step === 4) {
    status.textContent = "A disconnected. B takes over.";
  } else if (delivered === 0) {
    status.textContent = `${remaining} messages ready to deliver.`;
  } else {
    const message = messages[delivered - 1];
    const consumer = message.parentElement === consumerB ? "B" : "A";
    const summary = remaining ? `${remaining} remaining.` : "All delivered.";
    status.textContent = `${message.textContent} to Consumer ${consumer}. ${summary}`;
  }
}

function selectMode(button) {
  mode = button.dataset.mode;
  for (const option of modeButtons) option.setAttribute("aria-pressed", option === button);
  description.textContent = document.querySelector(`#mode-${mode}`).textContent;
  step = -1;
  renderRouting(0);
  statusMode.textContent = `${button.textContent} selected. ${description.textContent} `;
}

function chapterStart(chapter) {
  return window.scrollY + chapter.getBoundingClientRect().top - chapterTop;
}

function chapterProgress(chapter, travel) {
  return unitProgress((window.scrollY - chapterStart(chapter)) / travel);
}

function jumpToSubscription(fraction) {
  const offset = subscriptionTravel * unitProgress(fraction / modeButtons.length);
  window.scrollTo({ top: Math.ceil(chapterStart(subscriptionChapter) + offset), behavior: "instant" });
  scheduleDeck();
}

function playSubscriptions(progress) {
  const position = progress * modeButtons.length;
  const index = Math.min(Math.floor(position), modeButtons.length - 1);
  const button = modeButtons[index];

  if (scene !== index) {
    // Enter each type with an empty board even when arriving from the following type.
    sceneDirection = scene >= 0 && index < scene ? -1 : 1;
    scene = index;
    selectMode(button);
  }

  // Reversing direction within a type rewinds from the side where it was entered.
  const fraction = position - index;
  const localProgress = sceneDirection === 1 ? fraction : 1 - fraction;
  const last = eventCount(button.dataset.mode);
  renderRouting(Math.min(last, Math.floor(localProgress * (last + 1))));
}

function updateDeck() {
  pageFrame = null;
  updateMessagePosition();

  if (featureTravel) {
    const progress = chapterProgress(featureChapter, featureTravel);
    const focus = document.activeElement;
    const hasKeyboardFocus = features.contains(focus) && focus.matches(":focus-visible");
    if (progress !== lastFeatureProgress && !featureDrag && !hasKeyboardFocus) {
      features.scrollLeft = progress * (features.scrollWidth - features.clientWidth);
    }
    lastFeatureProgress = progress;
  }

  if (subscriptionTravel) {
    if (subscriptionChapter.getBoundingClientRect().top >= window.innerHeight) {
      scene = -1;
      return;
    }
    playSubscriptions(chapterProgress(subscriptionChapter, subscriptionTravel));
  }
}

function scheduleDeck() {
  if (pageFrame === null) pageFrame = requestAnimationFrame(updateDeck);
}

function setChapterTravel(chapter, travel) {
  chapter.style.setProperty("--scroll-travel", `${travel}px`);
  chapter.classList.toggle("is-scroll-driven", travel > 0);
  if (travel > 0 && chapter.firstElementChild.offsetHeight > chapterRoom) {
    chapter.classList.remove("is-scroll-driven");
    return 0;
  }
  return travel;
}

function updateSubscriptionBounds() {
  if (!subscriptionChapter.classList.contains("is-scroll-driven")) return;

  const endOfPage = root.scrollHeight - window.innerHeight;
  const availableTravel = endOfPage - chapterStart(subscriptionChapter);
  subscriptionTravel = Math.min(subscriptionRunway, Math.max(0, availableTravel));
  if (subscriptionPanel.offsetHeight > chapterRoom || subscriptionTravel < modeButtons.length * 64) {
    subscriptionTravel = 0;
    subscriptionChapter.classList.remove("is-scroll-driven");
    status.parentElement.setAttribute("aria-live", "polite");
    scene = -1;
  }
  scheduleDeck();
}

function updateDeckLayout() {
  const headerHeight = getComputedStyle(header).position === "sticky" ? header.offsetHeight : 0;
  root.style.setProperty("--header-height", `${headerHeight}px`);
  chapterTop = headerHeight + 12;
  root.style.setProperty("--chapter-top", `${chapterTop}px`);
  chapterRoom = window.innerHeight - chapterTop - 12;
  const overflow = features.scrollWidth - features.clientWidth;
  const featureDistance = scrollMotion.matches && overflow > 1 ? Math.max(520, Math.min(1200, overflow * 0.48)) : 0;
  const sceneDistance = Math.max(560, Math.min(880, window.innerHeight * 0.95));
  const subscriptionDistance = scrollMotion.matches ? modeButtons.length * sceneDistance : 0;

  featureTravel = setChapterTravel(featureChapter, featureDistance);
  lastFeatureProgress = null;
  subscriptionRunway = setChapterTravel(subscriptionChapter, subscriptionDistance);
  subscriptionTravel = subscriptionRunway;
  updateSubscriptionBounds();
  status.parentElement.setAttribute("aria-live", subscriptionTravel ? "off" : "polite");
  if (!subscriptionTravel) scene = -1;
  scheduleDeck();
}

for (const [index, button] of modeButtons.entries()) {
  button.addEventListener("click", () => {
    selectMode(button);
    if (!subscriptionTravel) return;

    scene = index;
    sceneDirection = 1;
    jumpToSubscription(index);
    routingAnnouncement.textContent = `${button.textContent} selected. ${description.textContent}`;
  });
}

deliver.addEventListener("click", () => {
  const last = eventCount(mode);
  if (step >= last) return;

  renderRouting(step + 1);
  if (!subscriptionTravel || scene < 0) return;

  const fraction = (step + 0.1) / (last + 1);
  jumpToSubscription(scene + (sceneDirection === 1 ? fraction : 1 - fraction));
  routingAnnouncement.textContent = status.textContent;
});
reset.addEventListener("click", () => renderRouting(0));
selectMode(modeButtons.find(button => button.dataset.mode === mode));
selector.hidden = false;
demo.hidden = false;
document.querySelector(".subscription-summaries").hidden = true;

const layoutObserver = new ResizeObserver(updateDeckLayout);
layoutObserver.observe(header);
new ResizeObserver(updateSubscriptionBounds).observe(subscriptionPanel);
transcript.addEventListener("scroll", scheduleDeck, { passive: true });
window.addEventListener("scroll", scheduleDeck, { passive: true });
window.addEventListener("resize", updateDeckLayout);
scrollMotion.addEventListener("change", updateDeckLayout);
updateDeckLayout();
