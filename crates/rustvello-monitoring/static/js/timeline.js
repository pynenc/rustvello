// The timeline page: the points and lines of the runs, the run that is open below,
// tips, dragging to zoom, the open waiting rows.
// The page works without it; every bar is a link.
(function (global) {
  "use strict";

  var OPEN_KEY = "rustvello.timeline.waiting";
  // Less than this is a click with an unsteady hand.
  var DRAG_PX = 4;
  var LINES_KEY = "rustvello.timeline.lines";
  // With more runs the lines of all of them hide the bars: only the run that is
  // pointed at or open has lines then.
  var MAX_LINES = 150;
  var DOT = 3.2;
  // How far from a point the mouse may be.
  var NEAR_PX = 6;
  // The drawing is a little wider than the track, for the points at its ends.
  var EDGE = 5;

  function start() {
    var box = document.getElementById("timeline-container");
    if (!box) return;
    var axis = box.querySelector(".axis .p");
    var from = Date.parse(box.dataset.timelineStart);
    var to = Date.parse(box.dataset.timelineEnd);

    // --- Places and times ---------------------------------------------------

    function share(clientX) {
      var rect = axis.getBoundingClientRect();
      if (!rect.width) return 0;
      return Math.min(1, Math.max(0, (clientX - rect.left) / rect.width));
    }
    function timeAt(part) {
      return from + part * (to - from);
    }
    // As the date fields write it: milliseconds, UTC, no zone.
    function written(ms) {
      return new Date(ms).toISOString().slice(0, 23);
    }
    function clock(ms) {
      return new Date(ms).toISOString().slice(11, 23) + " UTC";
    }

    var over = document.createElement("div");
    over.className = "over";
    box.appendChild(over);
    function area(className) {
      var node = document.createElement("i");
      node.className = className;
      node.hidden = true;
      over.appendChild(node);
      return node;
    }
    function put(node, left, right) {
      node.style.left = left * 100 + "%";
      node.style.width = (right - left) * 100 + "%";
      node.hidden = false;
    }

    // --- Tip ----------------------------------------------------------------

    var tip = document.createElement("div");
    tip.className = "tl-tip";
    tip.hidden = true;
    document.body.appendChild(tip);
    var pointed = null;

    function placeTip(x, y) {
      var left = Math.min(x + 12, global.innerWidth - tip.offsetWidth - 8);
      var top = y + 16;
      if (top + tip.offsetHeight > global.innerHeight - 8)
        top = y - tip.offsetHeight - 10;
      tip.style.left = Math.max(8, left) + "px";
      tip.style.top = Math.max(8, top) + "px";
    }
    function hideTip() {
      tip.hidden = true;
      pointAt(null);
    }
    // The browser shows a title late and only once; the same words go in the tip.
    function wordsOf(node) {
      if (node.title) {
        node.dataset.tip = node.title;
        if (node.matches("a")) node.setAttribute("aria-label", node.title);
        node.removeAttribute("title");
      }
      return node.dataset.tip || "";
    }
    function showTip(node, x, y, withTime) {
      var words = wordsOf(node);
      if (withTime) words += "\n" + clock(timeAt(share(x)));
      if (tip.textContent !== words) tip.textContent = words;
      tip.hidden = false;
      placeTip(x, y);
    }
    function barsOf(id) {
      return box.querySelectorAll(
        '.bar[data-invocation-id="' + CSS.escape(id) + '"]',
      );
    }
    // Every stretch of one run is marked together, on all workers, with its lines.
    function pointAt(id) {
      id = id || null;
      if (pointed === id) return;
      box.querySelectorAll(".bar.same").forEach(function (bar) {
        bar.classList.remove("same");
      });
      pointed = id;
      if (id)
        barsOf(id).forEach(function (bar) {
          bar.classList.add("same");
        });
      drawChosen();
      markTree(id);
    }
    function markRun(node) {
      pointAt(node.dataset.invocationId);
    }

    // --- Points and lines ---------------------------------------------------

    var data = { statuses: [], tasks: [], runs: [], links: [] };
    try {
      data = JSON.parse(document.getElementById("timeline-paths").textContent);
    } catch (_) {
      // Without them the bars still say what ran where.
    }
    var numberOf = new Map();
    var children = new Map();
    data.runs.forEach(function (run, index) {
      numberOf.set(run.id, index);
      if (run.parent === undefined) return;
      if (!children.has(run.parent)) children.set(run.parent, []);
      children.get(run.parent).push(index);
    });
    var linksOf = new Map();
    data.links.forEach(function (link) {
      [link.from.run, link.to.run].forEach(function (run) {
        if (run === undefined) return;
        if (!linksOf.has(run)) linksOf.set(run, new Set());
        linksOf.get(run).add(link);
      });
    });

    var SVG = "http://www.w3.org/2000/svg";
    var drawing = document.createElementNS(SVG, "svg");
    drawing.setAttribute("class", "ways");
    drawing.setAttribute("aria-hidden", "true");
    var everyone = document.createElementNS(SVG, "g");
    everyone.setAttribute("class", "everyone");
    var chosenOnes = document.createElementNS(SVG, "g");
    drawing.append(everyone, chosenOnes);
    box.appendChild(drawing);

    var height = {};
    var width = 0;
    // The drawn points by place, to find the one under the mouse.
    var drawn = new Map();
    var lines = document.getElementById("timeline-lines");

    function measure() {
      var top = box.getBoundingClientRect().top + box.clientTop;
      height = {};
      box.querySelectorAll("[data-row]").forEach(function (row) {
        var rect = row.getBoundingClientRect();
        if (rect.height)
          height[row.dataset.row] = rect.top - top + rect.height / 2;
      });
      width = axis.getBoundingClientRect().width;
    }
    function across(ms) {
      return EDGE + ((ms - from) / (to - from)) * width;
    }
    function inside(ms) {
      return ms >= from && ms <= to;
    }
    function circle(x, y, r) {
      return (
        "M" +
        (x - r).toFixed(1) +
        " " +
        y.toFixed(1) +
        "a" +
        [r, r, 0, 1, 0, 2 * r, 0].join(" ") +
        "a" +
        [r, r, 0, 1, 0, -2 * r, 0].join(" ")
      );
    }
    function line(rowA, msA, rowB, msB) {
      var a = height[rowA];
      var b = height[rowB];
      if (a === undefined || b === undefined) return "";
      if ((msA < from && msB < from) || (msA > to && msB > to)) return "";
      return (
        "M" +
        across(msA).toFixed(1) +
        " " +
        a.toFixed(1) +
        "L" +
        across(msB).toFixed(1) +
        " " +
        b.toFixed(1)
      );
    }
    // A drawing with one path for each class: thousands of points stay fast.
    function layers() {
      var paths = new Map();
      return {
        add: function (className, part) {
          if (part) paths.set(className, (paths.get(className) || "") + part);
        },
        into: function (group) {
          group.replaceChildren();
          // Lines first, so that the points lie on them.
          Array.from(paths.keys())
            .sort(function (a, b) {
              return (
                (b.startsWith("way") ? 1 : 0) - (a.startsWith("way") ? 1 : 0)
              );
            })
            .forEach(function (className) {
              var path = document.createElementNS(SVG, "path");
              path.setAttribute("class", className);
              path.setAttribute("d", paths.get(className));
              group.appendChild(path);
            });
        },
      };
    }
    function addWay(into, run, className, sameRow) {
      for (var at = 1; at < run.points.length; at++) {
        var a = run.points[at - 1];
        var b = run.points[at];
        // On its own bar a line would only cross out the name.
        var onBar = data.statuses[a[2]][1] === "s-run";
        if (a[0] !== b[0] || (sameRow && !onBar))
          into.add(className, line(a[0], a[1], b[0], b[1]));
      }
    }
    function addLink(into, link, more) {
      into.add(
        "way w-" + (link.kind === "trigger" ? "trigger" : "event") + more,
        line(link.from.row, link.from.at, link.to.row, link.to.at),
      );
    }
    function drawEveryone() {
      var into = layers();
      drawn = new Map();
      if (lines.checked && data.runs.length <= MAX_LINES) {
        data.runs.forEach(function (run) {
          addWay(into, run, "way", false);
        });
        data.links.forEach(function (link) {
          addLink(into, link, "");
        });
      }
      data.runs.forEach(function (run, number) {
        run.points.forEach(function (point) {
          var y = height[point[0]];
          if (y === undefined || !inside(point[1])) return;
          var x = across(point[1]);
          // One point where many would lie on each other: the last one, but a
          // failure is never hidden.
          var place = point[0] + ":" + Math.round(x / 3);
          var before = drawn.get(place);
          var kind = data.statuses[point[2]][1];
          if (before && before.kind === "s-fail") return;
          drawn.set(place, {
            x: x,
            y: y,
            row: point[0],
            run: number,
            point: point,
            kind: kind,
          });
        });
      });
      drawn.forEach(function (dot) {
        into.add("dot " + dot.kind, circle(dot.x, dot.y, DOT));
      });
      into.into(everyone);
    }
    function drawChosen() {
      var into = layers();
      var ids = [pointed, openId()].filter(function (id, at, all) {
        return id && all.indexOf(id) === at && numberOf.has(id);
      });
      ids.forEach(function (id) {
        var number = numberOf.get(id);
        var run = data.runs[number];
        // Its children start on its bar: the first step of each.
        (children.get(number) || []).slice(0, 200).forEach(function (child) {
          var points = data.runs[child].points;
          addWay(into, { points: points.slice(0, 3) }, "way child", false);
        });
        (linksOf.get(number) || []).forEach(function (link) {
          addLink(into, link, " strong");
        });
        addWay(into, run, "way strong", true);
        run.points.forEach(function (point) {
          var y = height[point[0]];
          if (y === undefined || !inside(point[1])) return;
          into.add(
            "dot strong " + data.statuses[point[2]][1],
            circle(across(point[1]), y, DOT + 1),
          );
        });
      });
      drawing.classList.toggle("quiet", ids.length > 0);
      into.into(chosenOnes);
    }
    function draw() {
      measure();
      drawEveryone();
      drawChosen();
    }
    function dotAt(clientX, clientY) {
      var rect = drawing.getBoundingClientRect();
      var x = clientX - rect.left;
      var y = clientY - rect.top;
      var row = Object.keys(height).find(function (key) {
        return Math.abs(height[key] - y) <= NEAR_PX;
      });
      if (row === undefined) return null;
      var best = null;
      var middle = Math.round(x / 3);
      for (var step = -3; step <= 3; step++) {
        var dot = drawn.get(row + ":" + (middle + step));
        if (!dot) continue;
        var far = Math.abs(dot.x - x);
        if (far <= NEAR_PX && (!best || far < Math.abs(best.x - x))) best = dot;
      }
      return best;
    }
    function dotWords(dot) {
      var run = data.runs[dot.run];
      return (
        data.tasks[run.task] +
        "\n" +
        data.statuses[dot.point[2]][0] +
        " at " +
        clock(dot.point[1]) +
        "\nrun " +
        run.id
      );
    }

    try {
      lines.checked = global.sessionStorage.getItem(LINES_KEY) !== "0";
    } catch (_) {
      // No storage: the lines are on every time.
    }
    lines.addEventListener("change", function () {
      try {
        global.sessionStorage.setItem(LINES_KEY, lines.checked ? "1" : "0");
      } catch (_) {
        // The choice holds for this page only.
      }
      drawEveryone();
    });
    if (data.runs.length > MAX_LINES)
      lines.closest("label").title =
        "With more than " +
        MAX_LINES +
        " runs, only the run that you point at or open has lines";
    // The rows move when the waiting lines open and when the window changes.
    if (global.ResizeObserver) new ResizeObserver(draw).observe(box);
    if (document.fonts && document.fonts.ready) document.fonts.ready.then(draw);

    // --- The open run, below the rows ---------------------------------------

    var panel = document.getElementById("run-panel");
    var asked = 0;

    function here() {
      return new URL(global.location.href);
    }
    function openId() {
      return here().searchParams.get("open");
    }
    function markOpen(id) {
      box.querySelectorAll(".bar.sel").forEach(function (bar) {
        bar.classList.remove("sel");
      });
      if (id)
        barsOf(id).forEach(function (bar) {
          bar.classList.add("sel");
        });
      drawChosen();
    }
    function say(id, words) {
      var text = document.createElement("p");
      text.className = "rl-none q";
      text.textContent = words + " ";
      var link = document.createElement("a");
      link.href = "/invocations/" + encodeURIComponent(id);
      link.textContent = "Open full page";
      link.dataset.full = "";
      text.appendChild(link);
      panel.replaceChildren(text);
    }
    async function read(address, missingIsFine) {
      var response = await fetch(address);
      if (!response.ok && !(missingIsFine && response.status === 404))
        throw new Error("status " + response.status);
      return response.text();
    }
    // The bar of the open run stays in sight, above the panel.
    function reveal(id) {
      var bar = barsOf(id)[0];
      if (!bar) return;
      var rect = bar.getBoundingClientRect();
      var limit = panel.getBoundingClientRect().top - 24;
      if (rect.bottom > limit) global.scrollBy({ top: rect.bottom - limit });
      else if (rect.top < 0) global.scrollBy({ top: rect.top - 40 });
    }
    async function show(id) {
      var number = ++asked;
      markOpen(id);
      if (panel.hidden) {
        say(id, "Reading the run.");
        panel.hidden = false;
      }
      panel.setAttribute("aria-busy", "true");
      var base = "/invocations/" + encodeURIComponent(id);
      try {
        var html = await read(base + "/panel", true);
        if (number !== asked) return;
        var body = document.createElement("div");
        body.className = "tl-run";
        body.innerHTML = html;
        panel.replaceChildren(body);
        panel.scrollTop = 0;
        body
          .querySelectorAll('.rl-actions a[href^="/invocations/timeline"]')
          .forEach(function (link) {
            link.textContent = "Zoom to this run";
          });
        if (body.querySelector(".rl-family")) showTree(base, number);
      } catch (error) {
        if (number !== asked) return;
        say(id, "The monitor did not answer.");
      }
      panel.removeAttribute("aria-busy");
      reveal(id);
    }
    // The whole family as a drawing; pointing at a run marks it in the rows too.
    async function showTree(base, number) {
      try {
        var svg = await read(base + "/family-tree", false);
        if (number !== asked || !svg.includes("ft-node")) return;
        var part = document.createElement("div");
        part.className = "tl-tree";
        part.innerHTML = "<h3>Family tree</h3><div></div>";
        part.lastChild.innerHTML = svg;
        panel.appendChild(part);
      } catch (_) {
        // The list of parent and children is there.
      }
    }
    function treeNode(event) {
      return event.target.closest && event.target.closest(".tl-tree .ft-node");
    }
    function markTree(id) {
      if (!panel) return;
      var group = panel.querySelector("#ft-group");
      if (!group) return;
      var found = false;
      group.querySelectorAll(".ft-node").forEach(function (node) {
        var same = Boolean(id) && node.dataset.invId === id;
        found = found || same;
        node.classList.toggle("ft-related", same);
      });
      group.querySelectorAll(".ft-edge").forEach(function (edge) {
        edge.classList.toggle(
          "ft-related",
          Boolean(id) &&
            (edge.dataset.parentId === id || edge.dataset.childId === id),
        );
      });
      group.classList.toggle("ft-hover", found);
    }
    function open(id) {
      var url = here();
      var before = url.searchParams.get("open");
      if (before === id) return;
      url.searchParams.set("open", id);
      // One step back closes the panel, however many runs were looked at.
      if (before) global.history.replaceState(null, "", url);
      else global.history.pushState(null, "", url);
      show(id);
    }
    function hide() {
      asked += 1;
      panel.hidden = true;
      panel.removeAttribute("aria-busy");
      panel.replaceChildren();
      markOpen(null);
    }
    function close() {
      var url = here();
      url.searchParams.delete("open");
      global.history.replaceState(null, "", url);
      hide();
    }
    function plain(event) {
      return (
        event.button === 0 &&
        !event.metaKey &&
        !event.ctrlKey &&
        !event.shiftKey &&
        !event.altKey
      );
    }
    box.addEventListener("click", function (event) {
      if (event.defaultPrevented || !plain(event)) return;
      var dot =
        event.target.closest(".p") && dotAt(event.clientX, event.clientY);
      var link = event.target.closest("a,button");
      var id = null;
      if (link) id = link.dataset.invocationId;
      else if (dot) id = data.runs[dot.run].id;
      if (!id) return;
      event.preventDefault();
      open(id);
    });
    panel.addEventListener("click", function (event) {
      if (!plain(event)) return;
      if (event.target.closest("[data-close]")) {
        event.preventDefault();
        close();
        return;
      }
      var node = treeNode(event);
      var link = event.target.closest(".rl-family a");
      var id = node
        ? node.dataset.invId
        : link &&
          decodeURIComponent(new URL(link.href).pathname.split("/").pop());
      if (!id) return;
      event.preventDefault();
      open(id);
    });
    panel.addEventListener("mouseover", function (event) {
      var node = treeNode(event);
      pointAt(node && node.dataset.invId);
    });
    panel.addEventListener("mouseleave", function () {
      pointAt(null);
    });
    global.addEventListener("popstate", function () {
      var id = openId();
      if (id) show(id);
      else hide();
    });
    // The open run goes along to another range, zoom or filter of this page.
    document.addEventListener(
      "click",
      function (event) {
        var link = event.target.closest && event.target.closest("a[href]");
        if (!link) return;
        var url = new URL(link.href);
        var id = openId();
        if (
          !id ||
          url.origin !== global.location.origin ||
          url.pathname !== global.location.pathname ||
          url.searchParams.has("selected")
        )
          return;
        url.searchParams.set("open", id);
        link.href = url.pathname + url.search;
      },
      true,
    );
    document.addEventListener("submit", function (event) {
      var id = openId();
      if (!id || !event.target.closest(".tlp")) return;
      var field = document.createElement("input");
      field.type = "hidden";
      field.name = "open";
      field.value = id;
      event.target.appendChild(field);
    });

    // --- Dragging over the axis or an empty place zooms in ------------------

    var drag = null;
    var chosen = area("drag");
    var skipClick = false;

    function stopDrag() {
      drag = null;
      chosen.hidden = true;
      box.classList.remove("dragging");
    }
    box.addEventListener("pointerdown", function (event) {
      skipClick = false;
      // A finger scrolls the page; it has the zoom buttons.
      if (event.button !== 0 || event.pointerType === "touch") return;
      if (!event.target.closest(".p") || event.target.closest("a,button"))
        return;
      if (dotAt(event.clientX, event.clientY)) return;
      drag = {
        x: event.clientX,
        share: share(event.clientX),
        id: event.pointerId,
        moved: false,
      };
    });
    box.addEventListener("pointermove", function (event) {
      if (drag) {
        if (!drag.moved && Math.abs(event.clientX - drag.x) < DRAG_PX) return;
        if (!drag.moved) {
          drag.moved = true;
          box.setPointerCapture(drag.id);
          box.classList.add("dragging");
          hideTip();
        }
        var here = share(event.clientX);
        var left = Math.min(here, drag.share);
        var right = Math.max(here, drag.share);
        put(chosen, left, right);
        tip.textContent = clock(timeAt(left)) + " to " + clock(timeAt(right));
        tip.hidden = false;
        placeTip(event.clientX, event.clientY);
        return;
      }
      if (event.pointerType === "touch") return;
      var node = event.target.closest("[title],[data-tip]");
      var track = event.target.closest(".p");
      // On a bar the bar speaks; elsewhere the point under the mouse does.
      var dot =
        track &&
        !event.target.closest("a,button") &&
        dotAt(event.clientX, event.clientY);
      box.classList.toggle("on-dot", Boolean(dot));
      if (dot) {
        pointAt(data.runs[dot.run].id);
        tip.textContent = dotWords(dot);
        tip.hidden = false;
        placeTip(event.clientX, event.clientY);
        return;
      }
      if (!node || !box.contains(node) || !node.closest(".p")) {
        hideTip();
        return;
      }
      markRun(node);
      showTip(
        node,
        event.clientX,
        event.clientY,
        Boolean(event.target.closest(".strip,.axis")),
      );
    });
    box.addEventListener("pointerup", function (event) {
      if (!drag) return;
      var moved = drag.moved;
      var left = timeAt(Math.min(share(event.clientX), drag.share));
      var right = timeAt(Math.max(share(event.clientX), drag.share));
      stopDrag();
      if (!moved) return;
      // The click that follows would open the waiting rows.
      skipClick = true;
      hideTip();
      if (right - left < 5) right = left + 5;
      global.location.href =
        global.RustvelloMonitoringLinks.timelineFromCurrent({
          time_range: "custom",
          start_date: written(left),
          end_date: written(right),
        });
    });
    box.addEventListener("pointercancel", stopDrag);
    box.addEventListener(
      "click",
      function (event) {
        if (!skipClick) return;
        skipClick = false;
        event.preventDefault();
        event.stopPropagation();
      },
      true,
    );
    box.addEventListener("pointerleave", function () {
      if (!drag) hideTip();
    });
    global.addEventListener("scroll", hideTip, { passive: true });

    box.addEventListener("focusin", function (event) {
      var node = event.target.closest(".p a");
      if (!node || !node.matches(":focus-visible")) return;
      var rect = node.getBoundingClientRect();
      markRun(node);
      showTip(node, rect.left, rect.bottom - 10, false);
    });
    box.addEventListener("focusout", hideTip);

    // --- Escape: first the drag, then the open run, then the selected one -----

    function clearSelection() {
      var url = new URL(global.location.href);
      if (!url.searchParams.has("selected")) return;
      if (box.querySelector(".chosen")) {
        // The range was fitted to this run; keep what is on the screen.
        url.searchParams.set("time_range", "custom");
        url.searchParams.set("start_date", written(from));
        url.searchParams.set("end_date", written(to));
      }
      url.searchParams.delete("selected");
      global.history.replaceState(null, "", url.pathname + url.search);
      box.querySelectorAll(".bar.par").forEach(function (bar) {
        bar.classList.remove("par");
      });
      box.querySelectorAll(".chosen").forEach(function (row) {
        row.remove();
      });
      markOpen(null);
      document.querySelectorAll(".tlp .words a").forEach(function (word) {
        // Only the word of the selection leads to a page without it.
        if (!new URL(word.href).searchParams.has("selected")) word.remove();
      });
      document
        .querySelectorAll('.tlp a[href*="selected="]')
        .forEach(function (link) {
          var target = new URL(link.href);
          target.searchParams.delete("selected");
          link.href = target.pathname + target.search;
        });
      document
        .querySelectorAll('.tlp input[name="selected"]')
        .forEach(function (input) {
          input.remove();
        });
    }
    document.addEventListener(
      "keydown",
      function (event) {
        // An open menu takes the key first (monitoring.js).
        if (event.key !== "Escape" || document.querySelector(".mn[open]"))
          return;
        if (drag) {
          stopDrag();
          hideTip();
          skipClick = true;
          return;
        }
        hideTip();
        if (openId()) close();
        else clearSelection();
      },
      true,
    );

    // --- The waiting rows stay as they were left ----------------------------

    var waiting = document.getElementById("timeline-waiting");
    if (waiting) {
      try {
        waiting.open = global.sessionStorage.getItem(OPEN_KEY) === "1";
        waiting.addEventListener("toggle", function () {
          global.sessionStorage.setItem(OPEN_KEY, waiting.open ? "1" : "0");
        });
      } catch (_) {
        // No storage: they open folded every time.
      }
    }

    // --- The histogram below shows its bucket on the rows above -------------

    var cursor = area("cursor");
    global.rustvelloSetTimeCursor = function (first, last, visible) {
      var left = Date.parse(first);
      var right = Date.parse(last);
      if (!visible || isNaN(left) || isNaN(right) || to <= from) {
        cursor.hidden = true;
        return;
      }
      var part = function (at) {
        return Math.min(1, Math.max(0, (at - from) / (to - from)));
      };
      put(cursor, part(left), part(right));
    };

    // --- The first drawing, and the run that the address names --------------

    draw();
    var first = openId() || here().searchParams.get("selected");
    if (first) {
      var address = here();
      address.searchParams.set("open", first);
      global.history.replaceState(null, "", address);
      show(first);
    }
  }

  if (document.readyState === "loading")
    document.addEventListener("DOMContentLoaded", start);
  else start();
})(window);
