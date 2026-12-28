// Run in each page by monitoring_layout.py: the layout faults of the page as it is now.
() => {
  const out = [];
  const add = (kind, e, by) =>
    out.push([
      kind,
      typeof e.className === "string" && e.className ? e.className : e.tagName,
      (e.textContent || "").trim().replace(/\s+/g, " ").slice(0, 44),
      by,
    ]);
  const box = (e) => e.getBoundingClientRect();
  const style = getComputedStyle;
  const shown = (e) => {
    const r = box(e);
    return (
      r.width > 0 &&
      r.height > 0 &&
      style(e).visibility !== "hidden" &&
      e.checkVisibility()
    );
  };
  // The nearest part that stays in place while the page scrolls: it may cover other text.
  const pinned = (e) => {
    for (let p = e; p && p !== document.body; p = p.parentElement)
      if (/sticky|fixed/.test(style(p).position)) return p;
    return null;
  };
  const width = document.documentElement.clientWidth;
  const over = document.documentElement.scrollWidth - width;
  if (over > 1) add("page-wider-than-window", document.body, over);

  // A table that has to be scrolled sideways on a computer.
  if (width >= 1024)
    for (const e of document.querySelectorAll(".app-shell *")) {
      if (e.closest("pre, textarea") || !/auto|scroll/.test(style(e).overflowX))
        continue;
      const more = e.scrollWidth - e.clientWidth;
      if (shown(e) && more > 1) add("wider-than-its-box", e, more);
    }

  const texts = [];
  for (const e of document.querySelectorAll("body *")) {
    if (!shown(e) || e.closest(".visually-hidden")) continue;
    const s = style(e);
    const drawing = e.closest("svg");
    if (!drawing && +s.columnCount > 1)
      add("text-flow-columns", e, s.columnCount);
    const words = [...e.childNodes].filter(
      (n) => n.nodeType === 3 && n.textContent.trim(),
    );
    if (!words.length) continue;
    const wide = e.scrollWidth - e.clientWidth;
    if (!drawing && s.display !== "inline" && wide > 1) {
      if (s.overflowX === "visible") add("spills", e, wide);
      else if (s.overflowX === "hidden" && s.textOverflow !== "ellipsis")
        add("cut-without-dots", e, wide);
      else if (s.overflowX === "hidden" && !e.closest("[title]"))
        add("cut-without-title", e, wide);
    }
    const high = e.scrollHeight - e.clientHeight;
    if (!drawing && s.overflowY === "hidden" && high > 3)
      add("cut-below", e, high);
    if (parseFloat(s.fontSize) < 11) add("type-under-11px", e, s.fontSize);
    const range = document.createRange();
    for (const n of words) {
      range.selectNodeContents(n);
      for (const r of range.getClientRects())
        if (r.width > 1) texts.push([e, r]);
    }
  }

  // Two texts in the same place, both really painted there.
  for (let i = 0; i < texts.length; i++) {
    const [a, p] = texts[i];
    for (let j = i + 1; j < texts.length && j < i + 400; j++) {
      const [b, q] = texts[j];
      if (a === b || a.contains(b) || b.contains(a) || pinned(a) !== pinned(b))
        continue;
      const left = Math.max(p.left, q.left);
      const top = Math.max(p.top, q.top);
      const x = Math.min(p.right, q.right) - left;
      const y = Math.min(p.bottom, q.bottom) - top;
      if (x <= 2 || y <= 4) continue;
      const at = [left + x / 2, top + y / 2];
      if (at[1] < 0 || at[1] > innerHeight || at[0] > width) continue;
      const hit = document.elementsFromPoint(...at);
      if (!hit.includes(a) || !hit.includes(b)) continue;
      const first = hit.find(
        (h) =>
          h === a || h === b || style(h).backgroundColor !== "rgba(0, 0, 0, 0)",
      );
      if (first === a || first === b)
        add("texts-overlap", a, (b.textContent || "").trim().slice(0, 30));
    }
  }

  // A heading in one column and its content in another, or a hole between them.
  for (const h of document.querySelectorAll("h2, h3, h4")) {
    const next = h.nextElementSibling;
    if (!shown(h) || !next || !shown(next)) continue;
    const a = box(h);
    const b = box(next);
    if (b.top < a.top - 2 || b.top > a.bottom + 40)
      add("heading-away-from-content", h, Math.round(b.top - a.bottom));
  }

  // Three examples of each fault are enough.
  const seen = {};
  return out.filter(([kind, name]) => {
    const key = kind + name;
    seen[key] = (seen[key] || 0) + 1;
    return seen[key] <= 3;
  });
};
