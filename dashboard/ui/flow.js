// The architecture as a live diagram: boxes = components, moving dots = posts (more posts per second -> more dots).
// Click a box -> Python shows what it does and why (setStateValue "node").
const NS = "http://www.w3.org/2000/svg"
const ICON = {   // 24 x 24 line icons
  phone: "M8 3h8a1 1 0 0 1 1 1v16a1 1 0 0 1-1 1H8a1 1 0 0 1-1-1V4a1 1 0 0 1 1-1zM11 18h2",
  kafka: "M9 12a3 3 0 1 0-6 0a3 3 0 1 0 6 0M20 5a2.5 2.5 0 1 0-5 0a2.5 2.5 0 1 0 5 0M20 19a2.5 2.5 0 1 0-5 0a2.5 2.5 0 1 0 5 0M8.500 10.500l6.800-4.300M8.500 13.500l6.800 4.300",
  spark: "M13 2L5 14h6l-1 8 9-13h-6z",
  db: "M4 6c0-4 16-4 16 0s-16 4-16 0M4 6v12c0 4 16 4 16 0V6M4 12c0 4 16 4 16 0",
  screen: "M3 4h18v12H3zM9 20h6M12 16v4M7 12l3-3 2 2 4-4",
  book: "M5 4h11a3 3 0 0 1 3 3v13H8a3 3 0 0 1-3-3zM9 9h6M9 13h6",
  brain: "M4 19L10 5M4 19h16M7 17c3 0 4-9 12-10",
  bell: "M6 17V11a6 6 0 0 1 12 0v6l1.500 2h-15zM10.500 21h3",
}
const BOX = {   // id: [x, y, width, height, kind, icon, name, second line]
  archive: [200, 20, 200, 66, "", "book", "Fact-check archive", "6,222 checked claims"],
  train:   [440, 20, 240, 66, "ml", "brain", "Model training", "offline, once: 9,414 tweets"],
  posts:   [20, 190, 150, 120, "", "phone", "Posts", "replayed tweets"],
  kposts:  [210, 190, 150, 120, "kafka", "kafka", "Kafka: posts", "key = author_id"],
  q1:      [410, 140, 560, 220, "spark", "spark", "Spark Q1: decide", "every 2 seconds"],
  matched: [610, 430, 160, 110, "kafka", "kafka", "Kafka: matched", "key = claim_id"],
  q2:      [370, 430, 200, 110, "spark", "spark", "Spark Q2: count", "10-min windows"],
  alerts:  [180, 430, 150, 110, "", "bell", "Alerts", "Kafka + MongoDB"],
  mongo:   [1020, 190, 150, 120, "mongo", "db", "MongoDB", "every decision"],
  dash:    [1020, 430, 150, 110, "", "screen", "Dashboard", "reads MongoDB"],
}
const STEP = {  // the steps inside Q1
  clean:  [430, 245, 120, "Clean Arabic", "normalize"],
  bloom:  [564, 245, 120, "Repost?", "Bloom filter"],
  lsh:    [698, 245, 120, "Known rumor?", "MinHash LSH"],
  model:  [832, 245, 120, "Looks like one?", "ML model"],
}
const EDGE = [  // [path, which rate drives the dots, dashed]
  ["M170 250 H210", "rate"], ["M360 250 H410", "rate"], ["M970 250 H1020", "rate"],
  ["M758 360 V395 H690 V430", "known"], ["M610 485 H570", "known"], ["M370 485 H330", "alerts"],
  ["M1095 310 V430", "screen"], ["M470 540 V575 H1000 V290 H1020", "known"],
  ["M300 86 V112 H758 V245", "", true], ["M680 53 H892 V245", "", true],
]

function el(name, attrs, parent, text) {
  const e = document.createElementNS(NS, name)
  for (const k in attrs) e.setAttribute(k, attrs[k])
  if (text !== undefined) e.textContent = text
  parent.appendChild(e)
  return e
}

function clickable(g, id, pick) {
  g.dataset.node = id
  g.setAttribute("tabindex", 0); g.setAttribute("role", "button")
  g.addEventListener("click", (e) => { e.stopPropagation(); pick(id) })
  g.addEventListener("keydown", (e) => { if (e.key === "Enter") { e.stopPropagation(); pick(id) } })
}

function build(svg, pick) {
  const defs = el("defs", {}, svg)
  const m = el("marker", { id: "arrow", viewBox: "0 0 8 8", refX: 7, refY: 4, markerWidth: 7, markerHeight: 7, orient: "auto" }, defs)
  el("path", { d: "M0 0 L8 4 L0 8 z", fill: "#8796a3" }, m)
  EDGE.forEach(([d, , dash], i) => el("path", { d, id: "e" + i, class: "edge" + (dash ? " dash" : ""), "marker-end": "url(#arrow)" }, svg))
  el("g", { id: "dots" }, svg)
  for (const id in BOX) {
    const [x, y, w, h, kind, icon, name, sub] = BOX[id]
    const g = el("g", { class: "node " + kind, transform: `translate(${x} ${y})` }, svg)
    clickable(g, id, pick)
    el("rect", { class: "box", width: w, height: h, rx: 4 }, g)
    el("path", { class: "icon", d: ICON[icon], transform: "translate(10 10)" }, g)
    el("text", { class: "name", x: 40, y: 27 }, g, name)
    el("text", { class: "sub", x: h < 80 ? 40 : 12, y: h < 80 ? 48 : 54 }, g, sub)
    if (h >= 80) el("text", { class: "num", x: 12, y: id === "q1" ? h - 18 : 84, id: "n-" + id }, g)
    if (id === "kposts" || id === "matched")                      // the partitions, drawn as bars
      for (let p = 0; p < (id === "kposts" ? 6 : 3); p++) el("rect", { class: "part", x: 12 + p * 14, y: h - 18, width: 10, height: 7 }, g)
  }
  for (const id in STEP) {
    const [x, y, w, name, sub] = STEP[id]
    const g = el("g", { class: "node step" + (id === "model" ? " ml" : ""), transform: `translate(${x} ${y})` }, svg)
    clickable(g, id, pick)
    el("rect", { class: "box", width: w, height: 60, rx: 4 }, g)
    el("text", { class: "sub", x: w / 2, y: 25, "text-anchor": "middle", style: "font-weight:600;fill:#17212b" }, g, name)
    el("text", { class: "sub", x: w / 2, y: 45, "text-anchor": "middle" }, g, sub)
    if (id !== "model") el("path", { class: "edge", d: `M${x + w} ${y + 30} h14`, "marker-end": "url(#arrow)" }, svg)
  }
  el("text", { class: "edgeText", x: 768, y: 400 }, svg, "only posts that repeat a known rumor")
  el("text", { class: "edgeText", x: 600, y: 568 }, svg, "accounts per claim and window")
}

// dots per edge: none if nothing flows, more when the rate grows (log scale: 10/s -> 2, 100/s -> 4, 1000/s -> 6)
function dots(svg, rates) {
  const layer = svg.querySelector("#dots")
  EDGE.forEach(([d, what], i) => {
    if (!what) return
    const r = rates[what] || 0
    const n = r <= 0 ? 0 : Math.max(1, Math.round(2 * Math.log10(r + 1)))
    const old = layer.querySelectorAll(`[data-e="${i}"]`)
    if (old.length === n) return                                  // unchanged: leave the animation running
    old.forEach((o) => o.remove())
    const length = svg.querySelector("#e" + i).getTotalLength(), seconds = Math.max(0.8, length / 110)
    for (let k = 0; k < n; k++) {
      const c = el("circle", { r: 4, fill: what === "rate" || what === "screen" ? "#1d5fa8" : "#c5281c", "data-e": i }, layer)
      el("animateMotion", { path: d, dur: seconds + "s", begin: -(seconds * k) / n + "s", repeatCount: "indefinite" }, c)
    }
  })
}

export default function (component) {
  const { data, parentElement, setStateValue } = component
  const svg = parentElement.querySelector("svg")
  if (!svg.childElementCount) build(svg, (id) => setStateValue("node", id))
  for (const id in data.numbers) {
    const t = svg.querySelector("#n-" + id)
    if (t) t.textContent = data.numbers[id]
  }
  svg.querySelectorAll("[data-node]").forEach((g) => g.classList.toggle("on", g.dataset.node === data.node))
  if (!matchMedia("(prefers-reduced-motion: reduce)").matches) dots(svg, data.rates)
}
