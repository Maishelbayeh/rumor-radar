// Radar of spreading claims. Distance from the centre = how close the claim is to the alert threshold:
// on the outer ring 0 accounts, on the red circle exactly the threshold, inside it an alert. Direction only separates
// the blips (it comes from the claim id, so a claim keeps its place). The number is the rank in the list beside it.
const C = 320, R = 290, LIMIT = 110
const NS = "http://www.w3.org/2000/svg"

function el(name, attrs, parent) {
  const e = document.createElementNS(NS, name)
  for (const k in attrs) e.setAttribute(k, attrs[k])
  if (parent) parent.appendChild(e)
  return e
}

// claim id -> an angle that never changes
function angleOf(id) {
  let h = 2166136261
  for (const ch of id) h = Math.imul(h ^ ch.charCodeAt(0), 16777619)
  return ((h >>> 0) % 3600) / 10
}

function radiusOf(accounts, limit) {
  const x = accounts / limit
  return x < 1 ? R - (R - LIMIT) * x : Math.max(24, LIMIT / Math.sqrt(x))
}

// push blips apart until every two neighbours with a similar radius are at least 46 units from each other
function spread(blips) {
  const s = [...blips].sort((a, b) => a.id < b.id ? -1 : 1)
  for (let round = 0; round < 80; round++)
    for (let i = 0; i < s.length; i++)
      for (let j = i + 1; j < s.length; j++) {
        const a = s[i], b = s[j]
        if (Math.abs(a.r - b.r) > 46) continue
        const need = Math.min(60, (46 / Math.max(24, Math.min(a.r, b.r))) * 57.3)      // degrees on the smaller circle
        const d = ((b.angle - a.angle + 540) % 360) - 180                                // signed difference
        if (Math.abs(d) >= need) continue
        const push = (need - Math.abs(d)) / 2, side = d < 0 ? -1 : 1
        a.angle = (a.angle - side * push + 360) % 360; b.angle = (b.angle + side * push + 360) % 360
      }
}

function build(svg) {
  el("circle", { cx: C, cy: C, r: R, class: "disc" }, svg)
  el("circle", { cx: C, cy: C, r: LIMIT, class: "zone" }, svg)
  for (const x of [0, 0.5]) el("circle", { cx: C, cy: C, r: radiusOf(x, 1), class: "ring" }, svg)
  // the sweep: a wedge made of thin slices that fade out
  const g = el("g", { class: "sweep" }, svg)
  for (let i = 0; i < 40; i++) {
    const a = (-i * Math.PI) / 180, b = (-(i + 1.2) * Math.PI) / 180
    el("path", { d: `M${C} ${C} L${C + R * Math.cos(a)} ${C + R * Math.sin(a)} A${R} ${R} 0 0 0 ${C + R * Math.cos(b)} ${C + R * Math.sin(b)} Z`,
                 fill: "#16324f", "fill-opacity": 0.16 * (1 - i / 40) }, g)
  }
  el("circle", { cx: C, cy: C, r: LIMIT, class: "limit" }, svg)
  el("text", { x: C, y: C - LIMIT - 8, "text-anchor": "middle", class: "axis hot", id: "limitLabel" }, svg)
  el("text", { x: C, y: C - (R + LIMIT) / 2 - 6, "text-anchor": "middle", class: "axis", id: "halfLabel" }, svg)
  el("text", { x: C, y: 22, "text-anchor": "middle", class: "axis" }, svg).textContent = "0 accounts"
  el("g", { id: "blips" }, svg)
  el("text", { x: C, y: C + 170, class: "empty", id: "empty" }, svg)
}

export default function (component) {
  const { data, parentElement, setTriggerValue } = component
  const svg = parentElement.querySelector("svg"), tip = parentElement.querySelector(".tip")
  if (!svg.childElementCount) build(svg)
  const limit = data.limit
  svg.querySelector("#limitLabel").textContent = `alert: ${limit} accounts`
  svg.querySelector("#halfLabel").textContent = `${Math.round(limit / 2)}`
  svg.querySelector("#empty").textContent = data.claims.length ? "" : "No debunked rumor in the last 10 minutes"

  const blips = data.claims.map((c, i) => ({ ...c, rank: i + 1, angle: angleOf(c.id), r: radiusOf(c.accounts, limit) }))
  spread(blips)
  const layer = svg.querySelector("#blips"), seen = new Set()
  for (const b of blips) {
    seen.add(b.id)
    const hot = b.accounts >= limit
    const x = C + b.r * Math.cos((b.angle * Math.PI) / 180), y = C + b.r * Math.sin((b.angle * Math.PI) / 180)
    let g = layer.querySelector(`[data-id="${b.id}"]`)
    if (!g) {
      g = el("g", { class: "blip", "data-id": b.id, tabindex: 0, role: "button" }, layer)
      el("circle", { class: "pulse", r: 14 }, g)
      el("circle", { class: "dot" }, g)
      el("text", {}, g)
    }
    g.style.transform = `translate(${x}px, ${y}px)`                 // CSS transition: the blip glides to its new place
    g.setAttribute("aria-label", `${b.id}, ${b.accounts} accounts`)
    g.querySelector(".pulse").style.display = hot ? "" : "none"
    const dot = g.querySelector(".dot")
    dot.setAttribute("r", Math.min(26, 12 + Math.sqrt(b.posts) * 0.6))
    dot.setAttribute("fill", hot ? "#c5281c" : "#3c5a78")
    g.querySelector("text").textContent = b.rank
    const show = () => {
      tip.textContent = ""
      const head = document.createElement("b"), body = document.createElement("div")
      head.textContent = `${b.accounts} accounts, ${b.posts} posts`
      body.dir = "rtl"; body.textContent = b.text
      tip.append(head, body)
      const k = svg.clientWidth / 640
      tip.style.display = "block"
      tip.style.left = Math.max(0, Math.min(svg.clientWidth - 300, x * k - 150)) + "px"
      tip.style.top = (y * k + 30) + "px"
    }
    g.onmouseenter = show; g.onfocus = show
    g.onmouseleave = g.onblur = () => { tip.style.display = "none" }
    g.onclick = () => setTriggerValue("picked", b.id)
    g.onkeydown = (e) => { if (e.key === "Enter") setTriggerValue("picked", b.id) }
  }
  for (const g of [...layer.children]) if (!seen.has(g.dataset.id)) g.remove()
}
