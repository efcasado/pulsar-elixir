const demo = document.querySelector(".demo");
const scrollArea = demo.querySelector(".demo-scroll");
const panel = demo.querySelector(".demo-panel");
const scrollback = demo.querySelector("#iex-transcript");
const steps = [...scrollback.querySelectorAll(".terminal-step")];
const result = scrollback.querySelector(".terminal-result");
const control = demo.querySelector(".terminal-control");
const hint = demo.querySelector(".scroll-hint");
const messagePath = demo.querySelector(".message-path");
const reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)");

let scrollEnabled = false;
let showingTranscript = false;
let stickyTop = 0;
let pendingFrame = null;
let visibleSteps = steps.length;

function reveal(count, received) {
  if (visibleSteps === count && result.hidden === !received) return false;

  steps.forEach((step, index) => {
    step.hidden = index >= count;
  });
  result.hidden = !received;
  visibleSteps = count;
  return true;
}

function updateProgress() {
  pendingFrame = null;
  if (!scrollEnabled || showingTranscript) return;

  const bounds = scrollArea.getBoundingClientRect();
  const travel = bounds.height - panel.getBoundingClientRect().height;
  const progress = Math.max(0, Math.min(1, (stickyTop - bounds.top) / travel));
  const timeline = progress * steps.length;
  const count = Math.min(Math.floor(timeline) + 1, steps.length);

  if (reveal(count, progress === 1)) {
    scrollback.scrollTop = scrollback.scrollHeight;
  }

  const delivery = timeline - (steps.length - 1);
  const sending = delivery >= 0 && delivery < 1;
  messagePath.classList.toggle("is-sending", sending);
  if (sending) {
    // The producer and consumer are centered in the first and third columns.
    const position = (1 + 4 * delivery) * 100 / 6;
    messagePath.style.setProperty("--packet-position", position + "%");
  }
}

function scheduleProgress() {
  if (scrollEnabled && !showingTranscript && pendingFrame === null) {
    pendingFrame = requestAnimationFrame(updateProgress);
  }
}

function updateTranscriptMode() {
  const followsScroll = scrollEnabled && !showingTranscript;
  demo.classList.toggle("is-transcript-open", !followsScroll);
  scrollback.tabIndex = followsScroll ? -1 : 0;

  if (followsScroll) {
    // Recheck the visible tail even when closing the transcript at the final step.
    scrollback.scrollTop = scrollback.scrollHeight;
    scheduleProgress();
  } else {
    reveal(steps.length, true);
    messagePath.classList.remove("is-sending");
  }
}

function updateLayout() {
  const allowsScroll = !reducedMotion.matches;
  demo.classList.toggle("is-scroll-driven", allowsScroll);
  hint.hidden = !allowsScroll;
  control.hidden = !allowsScroll;

  stickyTop = allowsScroll ? Number.parseFloat(getComputedStyle(panel).top) : 0;
  // A pinned diagram must fit inside the viewport.
  scrollEnabled = allowsScroll && panel.offsetHeight + stickyTop * 2 <= window.innerHeight;
  demo.classList.toggle("is-scroll-driven", scrollEnabled);
  hint.hidden = !scrollEnabled;
  control.hidden = !scrollEnabled;
  updateTranscriptMode();
}

control.addEventListener("click", () => {
  showingTranscript = !showingTranscript;
  control.textContent = showingTranscript ? "Follow scroll" : "Show full transcript";
  updateTranscriptMode();
  if (showingTranscript) scrollback.scrollTop = 0;
});

window.addEventListener("scroll", scheduleProgress, { passive: true });
window.addEventListener("resize", updateLayout);
reducedMotion.addEventListener("change", updateLayout);
updateLayout();
