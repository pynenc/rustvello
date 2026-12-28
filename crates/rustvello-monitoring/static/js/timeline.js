// The timeline page: tips, dragging to zoom, the marked run, the open waiting rows.
// The page works without it; every bar is a link.
(function (global) {
  "use strict";

  var OPEN_KEY = "rustvello.timeline.waiting";
  // Less than this is a click with an unsteady hand.
  var DRAG_PX = 4;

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
    var marked = [];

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
      marked.forEach(function (bar) {
        bar.classList.remove("same");
      });
      marked = [];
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
    // Every stretch of one run is marked together, on all workers.
    function markRun(node) {
      var id = node.dataset.invocationId;
      if (marked.length && marked[0].dataset.invocationId === id) return;
      marked.forEach(function (bar) {
        bar.classList.remove("same");
      });
      marked = id
        ? Array.from(
            box.querySelectorAll(
              '.bar[data-invocation-id="' + CSS.escape(id) + '"]',
            ),
          )
        : [];
      if (marked.length < 2) marked = [];
      marked.forEach(function (bar) {
        bar.classList.add("same");
      });
    }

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

    // --- Escape: first the drag, then the tip, then the selected run ---------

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
      box.querySelectorAll(".bar.sel,.bar.par").forEach(function (bar) {
        bar.classList.remove("sel", "par");
      });
      box.querySelectorAll(".chosen").forEach(function (row) {
        row.remove();
      });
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
        } else if (!tip.hidden) hideTip();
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
      var inside = function (at) {
        return Math.min(1, Math.max(0, (at - from) / (to - from)));
      };
      put(cursor, inside(left), inside(right));
    };
  }

  if (document.readyState === "loading")
    document.addEventListener("DOMContentLoaded", start);
  else start();
})(window);
