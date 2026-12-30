/* Copy buttons */

const copyStatus = document.querySelector("#copy-status");

for (const button of document.querySelectorAll("[data-copy]")) {
  // The clipboard is only available on https and localhost.
  button.hidden = !navigator.clipboard;
  button.addEventListener("click", async () => {
    const code = document.getElementById(button.dataset.copy);
    try {
      await navigator.clipboard.writeText(code.textContent);
    } catch {
      getSelection().selectAllChildren(code);
      copyStatus.textContent = "Could not copy. The code is selected instead.";
      return;
    }
    button.classList.add("is-copied");
    copyStatus.textContent = "Copied";
    setTimeout(() => {
      button.classList.remove("is-copied");
      copyStatus.textContent = "";
    }, 1600);
  });
}

/* Motion: each drawing plays once, and stays finished. */

const animations = (section) =>
  [...section.querySelectorAll(".drawing")].flatMap((drawing) => drawing.getAnimations({ subtree: true }));

function play(section) {
  section.classList.add("is-running");
  return Promise.allSettled(animations(section).map(({ finished }) => finished));
}

if (matchMedia("(prefers-reduced-motion: no-preference)").matches) {
  document.documentElement.classList.add("has-motion");
  const stream = document.querySelector(".stream");
  new IntersectionObserver(([{ isIntersecting }]) => isIntersecting && play(stream), { threshold: 0.5 }).observe(stream);

  for (const button of document.querySelectorAll(".replay")) {
    button.addEventListener("click", () => {
      for (const animation of animations(button.closest(".feature, .stream"))) {
        animation.currentTime = 0;
        animation.play();
      }
    });
  }
}

/* The current features are the ones that cross a line just above the middle of the screen: one, or a pair on desktops.
   Of a pair, the current one is the one that was asked for, or else the first. */

const features = [...document.querySelectorAll(".feature")];
const lists = [...document.querySelectorAll(".pill-items ul")];
const groups = [...document.querySelectorAll(".pill-groups a")];
const links = [...document.querySelectorAll(".pill-items a")];
let waiting;

function mark(all, isCurrent) {
  for (const link of all) {
    if (isCurrent(link)) link.setAttribute("aria-current", "true");
    else link.removeAttribute("aria-current");
  }
}

function focus(row) {
  const open = links.find(({ hash }) => hash === `#${row[0].id}`).closest("ul");
  for (const list of lists) list.classList.toggle("is-open", list === open);
  const current = row.find(({ id }) => location.hash === `#${id}`) ?? row[0];
  mark(links, ({ hash }) => hash === `#${current.id}`);
  for (const link of links) link.classList.toggle("is-beside", row.some(({ id }) => id !== current.id && link.hash === `#${id}`));
  mark(groups, (group) => group === groups[lists.indexOf(open)]);

  // Wait for the scroll to settle, so that a jump does not play every feature on its way.
  clearTimeout(waiting);
  waiting = setTimeout(async () => {
    const visible = (feature) => feature.getBoundingClientRect().bottom > 0;
    features.slice(0, features.indexOf(row[0])).filter(visible).forEach(play);
    for (const feature of row) await play(feature);
  }, 150);
}

const onLine = new Set();
const refocus = () => onLine.size && focus(features.filter((feature) => onLine.has(feature)));
addEventListener("hashchange", refocus);
const line = new IntersectionObserver(
  (entries) => {
    for (const { target, isIntersecting } of entries) {
      if (isIntersecting) onLine.add(target);
      else onLine.delete(target);
    }
    refocus();
  },
  // Browsers ignore the margin of an implicit root in a frame from another origin.
  { root: document, rootMargin: "-45% 0px -55% 0px" },
);
for (const feature of features) line.observe(feature);
