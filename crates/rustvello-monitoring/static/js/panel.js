// The panel with the open run or event: its size, its side and its family tree.
// The page (timeline.js, runs.js) fills it and then tells "rustvello:panel"; this file
// tells "rustvello:layout" when the page beside it gets another width, and
// "rustvello:worker" when a worker of the status history is pointed at.
(function () {
  "use strict";

  var KEPT = "rustvello-panel";
  var MIN_WIDTH = 360;
  var MIN_HEIGHT = 200;
  // Less room than this for both parts: the panel goes to the bottom.
  var SIDE_BY_SIDE = 1000;
  var STEP = 24;
  var phone = window.matchMedia("(max-width: 640px)");

  // --- What the reader chose ---------------------------------------------------

  var chosen = read();

  function read() {
    try {
      var kept = JSON.parse(window.localStorage.getItem(KEPT)) || {};
      return {
        dock: kept.dock === "bottom" ? "bottom" : "right",
        width: Number(kept.width) || null,
        height: Number(kept.height) || null,
      };
    } catch (_) {
      return { dock: "right", width: null, height: null };
    }
  }

  function keep() {
    try {
      window.localStorage.setItem(KEPT, JSON.stringify(chosen));
    } catch (_) {
      // Without storage the choice lasts for this page.
    }
  }

  function tell(name, detail) {
    document.dispatchEvent(new CustomEvent(name, { detail: detail || null }));
  }

  function limit(value, least, most) {
    return Math.max(least, Math.min(value, Math.max(least, most)));
  }

  // Only constant drawings of this file.
  function icon(path) {
    var svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("viewBox", "0 0 16 16");
    svg.setAttribute("aria-hidden", "true");
    var line = document.createElementNS("http://www.w3.org/2000/svg", "path");
    line.setAttribute("d", path);
    svg.appendChild(line);
    return svg;
  }

  function button(words, path, act) {
    var node = document.createElement("button");
    node.type = "button";
    node.className = "bt";
    node.title = words;
    node.setAttribute("aria-label", words);
    node.appendChild(icon(path));
    node.addEventListener("click", act);
    return node;
  }

  // --- Size and side -------------------------------------------------------------

  function setUp(place) {
    var panel = place.querySelector(":scope > .rl-panel");
    var main = place.querySelector(":scope > .wp-main");
    if (!panel || !main) return;

    var handle = document.createElement("div");
    handle.className = "rl-handle";
    handle.tabIndex = 0;
    handle.setAttribute("role", "separator");
    handle.setAttribute("aria-label", "Size of the panel");
    handle.setAttribute("aria-controls", panel.id);
    handle.title = "Drag to change the size, double click for the usual one";
    panel.before(handle);

    function isBottom() {
      return place.classList.contains("split");
    }
    function hasSides() {
      return place.clientWidth >= SIDE_BY_SIDE;
    }
    function most() {
      return isBottom() ? place.clientHeight * 0.75 : place.clientWidth / 2;
    }

    function size() {
      place.style.setProperty("--panel-w", (chosen.width || 440) + "px");
      if (chosen.height)
        place.style.setProperty("--panel-h", chosen.height + "px");
      else place.style.removeProperty("--panel-h");
      if (panel.hidden) return;
      var rect = panel.getBoundingClientRect();
      var bottom = isBottom();
      handle.setAttribute(
        "aria-orientation",
        bottom ? "horizontal" : "vertical",
      );
      handle.setAttribute("aria-valuemin", bottom ? MIN_HEIGHT : MIN_WIDTH);
      handle.setAttribute("aria-valuemax", Math.round(most()));
      handle.setAttribute(
        "aria-valuenow",
        Math.round(bottom ? rect.height : rect.width),
      );
    }

    function resize(value) {
      if (isBottom()) chosen.height = limit(value, MIN_HEIGHT, most());
      else chosen.width = limit(value, MIN_WIDTH, most());
      size();
    }

    // The page keeps its place when its rows begin or end to scroll on their own.
    function arrange() {
      var bottom =
        !panel.hidden &&
        !phone.matches &&
        (chosen.dock === "bottom" || !hasSides());
      var top = place.getBoundingClientRect().top + window.scrollY;
      if (bottom !== isBottom()) {
        if (bottom) {
          var past = Math.max(0, -main.getBoundingClientRect().top);
          place.style.setProperty("--wp-top", Math.round(top) + "px");
          place.classList.add("split");
          main.scrollTop = past;
          window.scrollTo(0, 0);
        } else {
          var scrolled = main.scrollTop;
          place.classList.remove("split");
          if (scrolled) window.scrollTo(0, top + scrolled);
        }
      } else if (bottom) {
        place.style.setProperty("--wp-top", Math.round(top) + "px");
      }
      size();
      dockButton();
    }

    function dockButton() {
      var tools = panel.querySelector("[data-panel-tools]");
      if (!tools) return;
      var bottom = chosen.dock === "bottom";
      var had = tools.contains(document.activeElement);
      tools.replaceChildren();
      // With one possible side there is nothing to choose.
      if (phone.matches || !hasSides()) return;
      var node = button(
        bottom ? "Put the panel at the right" : "Put the panel at the bottom",
        bottom ? "M2 3h12v10H2zM10 3v10" : "M2 3h12v10H2zM2 9h12",
        function () {
          chosen.dock = bottom ? "right" : "bottom";
          keep();
          arrange();
          reveal();
          tell("rustvello:layout");
        },
      );
      tools.appendChild(node);
      if (had) node.focus({ preventScroll: true });
    }

    // The rows scroll on their own above the panel: the open one stays in sight.
    function reveal() {
      var row = isBottom() && main.querySelector(".sel");
      if (!row) return;
      var at = row.getBoundingClientRect();
      var room = main.getBoundingClientRect();
      if (at.top < room.top + 32) main.scrollTop += at.top - room.top - 56;
      else if (at.bottom > room.bottom - 8)
        main.scrollTop += at.bottom - room.bottom + 24;
    }

    handle.addEventListener("pointerdown", function (event) {
      if (event.button !== 0) return;
      event.preventDefault();
      handle.focus({ preventScroll: true });
      handle.setPointerCapture(event.pointerId);
      handle.classList.add("drag");
      document.documentElement.classList.add("resizing");
    });
    handle.addEventListener("pointermove", function (event) {
      if (!handle.hasPointerCapture(event.pointerId)) return;
      var rect = panel.getBoundingClientRect();
      resize(
        isBottom() ? rect.bottom - event.clientY : rect.right - event.clientX,
      );
    });
    handle.addEventListener("lostpointercapture", function () {
      handle.classList.remove("drag");
      document.documentElement.classList.remove("resizing");
      keep();
    });
    handle.addEventListener("dblclick", function () {
      if (isBottom()) chosen.height = null;
      else chosen.width = null;
      keep();
      size();
    });
    handle.addEventListener("keydown", function (event) {
      var rect = panel.getBoundingClientRect();
      var now = isBottom() ? rect.height : rect.width;
      var by = {
        ArrowLeft: STEP,
        ArrowUp: STEP,
        ArrowRight: -STEP,
        ArrowDown: -STEP,
      }[event.key];
      if (event.key === "Home") now = 0;
      else if (event.key === "End") now = most();
      else if (by) now += by;
      else return;
      event.preventDefault();
      event.stopPropagation();
      resize(now);
      keep();
    });

    // A click in the panel can replace the thing that had the focus.
    var inside = false;
    document.addEventListener("focusin", function (event) {
      inside = panel.contains(event.target);
    });
    document.addEventListener("rustvello:panel", function () {
      reveal();
      var lost =
        !document.activeElement || document.activeElement === document.body;
      if (!phone.matches && !(inside && lost)) return;
      if (panel.contains(document.activeElement)) return;
      var goal = panel.querySelector(phone.matches ? ".rl-close" : ".rl-name");
      if (goal) goal.focus({ preventScroll: true });
    });

    new MutationObserver(arrange).observe(panel, {
      attributes: true,
      attributeFilter: ["hidden"],
      childList: true,
    });
    var width = 0;
    new ResizeObserver(function () {
      if (place.clientWidth === width) return;
      width = place.clientWidth;
      arrange();
    }).observe(place);
    var beside = main.clientWidth;
    new ResizeObserver(function () {
      if (main.clientWidth === beside) return;
      beside = main.clientWidth;
      tell("rustvello:layout");
    }).observe(main);
    window.addEventListener("resize", arrange);
    arrange();
  }

  // --- The worker of a line of the status history ---------------------------------

  var worker = null;

  function pointAt(id) {
    if (id === worker) return;
    worker = id;
    tell("rustvello:worker", { id: id });
  }

  function workerOf(event) {
    var node =
      event.target.closest &&
      event.target.closest(".rl-panel [data-worker-id]");
    return node ? node.dataset.workerId : null;
  }

  ["mouseover", "focusin"].forEach(function (name) {
    document.addEventListener(name, function (event) {
      pointAt(workerOf(event));
    });
  });

  // --- The family tree -------------------------------------------------------------

  // By its place: the drawing, how large it is, and which runs were asked to show more.
  var trees = new WeakMap();

  function treeOf(draw) {
    if (!trees.has(draw)) trees.set(draw, { svg: null, scale: 1, more: [] });
    return trees.get(draw);
  }

  var seen = new IntersectionObserver(function (entries) {
    entries.forEach(function (entry) {
      if (!entry.isIntersecting) return;
      seen.unobserve(entry.target);
      load(entry.target);
    });
  });

  async function load(draw) {
    var tree = treeOf(draw);
    var url = draw.dataset.tree;
    if (tree.more.length)
      url += "?expand=" + tree.more.map(encodeURIComponent).join(",");
    draw.setAttribute("aria-busy", "true");
    try {
      var response = await fetch(url);
      if (!response.ok) throw new Error("status " + response.status);
      var svg = await response.text();
      if (!svg.includes("ft-node")) throw new Error("no tree");
      var left = draw.scrollLeft;
      var top = draw.scrollTop;
      var goesOn = tree.svg !== null;
      // The server writes and escapes the drawing.
      draw.innerHTML = svg;
      dressTree(draw, goesOn);
      if (goesOn) draw.scrollTo(left, top);
    } catch (_) {
      if (!draw.querySelector("svg")) {
        var text = document.createElement("p");
        text.className = "rl-none";
        text.textContent = "The tree could not be read. ";
        var again = document.createElement("a");
        again.href = draw.dataset.tree;
        again.textContent = "Open the drawing";
        text.appendChild(again);
        draw.replaceChildren(text);
      }
    }
    draw.removeAttribute("aria-busy");
  }

  function dressTree(draw, keepScale) {
    var tree = treeOf(draw);
    var svg = draw.querySelector("svg");
    if (!svg || tree.svg === svg) return;
    tree.svg = svg;
    draw.tabIndex = 0;
    if (!keepScale) tree.scale = 1;
    zoom(draw, tree.scale);
    if (!keepScale) center(draw);
    var scope = draw.closest("section, details");
    var tools = scope && scope.querySelector("[data-tree-tools]");
    if (!tools || tools.childElementCount) return;
    tools.append(
      button("Smaller", "M3 8h10", function () {
        zoom(draw, tree.scale / 1.25);
      }),
      button("Larger", "M3 8h10M8 3v10", function () {
        zoom(draw, tree.scale * 1.25);
      }),
      button(
        "The whole tree",
        "M2.5 6V2.5H6M10 2.5h3.5V6M13.5 10v3.5H10M6 13.5H2.5V10",
        function () {
          var box = tree.svg.viewBox.baseVal;
          zoom(
            draw,
            Math.min(1, draw.clientWidth / box.width, 420 / box.height),
          );
        },
      ),
    );
  }

  // `x` and `y` are the place in the window that stays where it is.
  function zoom(draw, scale, x, y) {
    var tree = treeOf(draw);
    var rect = draw.getBoundingClientRect();
    var left = (x === undefined ? rect.left + rect.width / 2 : x) - rect.left;
    var top = (y === undefined ? rect.top + rect.height / 2 : y) - rect.top;
    var by = limit(scale, 0.25, 2.5) / tree.scale;
    var toLeft = (draw.scrollLeft + left) * by - left;
    var toTop = (draw.scrollTop + top) * by - top;
    tree.scale *= by;
    var box = tree.svg.viewBox.baseVal;
    tree.svg.setAttribute("width", box.width * tree.scale);
    tree.svg.setAttribute("height", box.height * tree.scale);
    draw.scrollTo(toLeft, toTop);
  }

  function center(draw) {
    var focus = draw.querySelector(".ft-focus");
    if (!focus) return;
    var at = focus.getBoundingClientRect();
    var room = draw.getBoundingClientRect();
    draw.scrollTo(
      draw.scrollLeft + at.left - room.left - (room.width - at.width) / 2,
      draw.scrollTop + at.top - room.top - (room.height - at.height) / 2,
    );
  }

  // Pointing at a run marks its parent and its children.
  function mark(draw, node) {
    var group = draw.querySelector("#ft-group");
    if (!group) return;
    group.classList.toggle("ft-hover", Boolean(node));
    var id = node && node.dataset.invId;
    var related = new Set([id]);
    group.querySelectorAll(".ft-edge").forEach(function (edge) {
      var parent = edge.dataset.parentId;
      var child = edge.dataset.childId;
      var is = Boolean(id) && (parent === id || child === id);
      edge.classList.toggle("ft-related", is);
      if (is) related.add(parent).add(child);
    });
    group.querySelectorAll(".ft-node").forEach(function (item) {
      item.classList.toggle(
        "ft-related",
        Boolean(id) && related.has(item.dataset.invId),
      );
    });
  }

  document.addEventListener("mouseover", function (event) {
    var draw = event.target.closest && event.target.closest("[data-tree]");
    if (draw) mark(draw, event.target.closest(".ft-node"));
  });
  document.addEventListener("mouseout", function (event) {
    var draw = event.target.closest && event.target.closest("[data-tree]");
    if (!draw) return;
    if (!event.relatedTarget || !draw.contains(event.relatedTarget))
      mark(draw, null);
  });

  // Dragging moves the drawing; a finger scrolls it without this.
  var drag = null;
  var dragged = false;
  document.addEventListener("pointerdown", function (event) {
    dragged = false;
    var draw = event.target.closest && event.target.closest("[data-tree]");
    if (!draw || event.pointerType === "touch" || event.button !== 0) return;
    if (!draw.querySelector("svg")) return;
    drag = {
      draw: draw,
      x: event.clientX,
      y: event.clientY,
      left: draw.scrollLeft,
      top: draw.scrollTop,
    };
  });
  document.addEventListener("pointermove", function (event) {
    if (!drag) return;
    var x = event.clientX - drag.x;
    var y = event.clientY - drag.y;
    if (!dragged && Math.abs(x) + Math.abs(y) < 5) return;
    if (!dragged) {
      dragged = true;
      drag.draw.classList.add("drag");
      drag.draw.setPointerCapture(event.pointerId);
    }
    drag.draw.scrollTo(drag.left - x, drag.top - y);
  });
  ["pointerup", "pointercancel"].forEach(function (name) {
    document.addEventListener(name, function () {
      if (drag) drag.draw.classList.remove("drag");
      drag = null;
    });
  });
  document.addEventListener(
    "wheel",
    function (event) {
      if (!event.ctrlKey && !event.metaKey) return;
      var draw = event.target.closest && event.target.closest("[data-tree]");
      if (!draw || !treeOf(draw).svg) return;
      event.preventDefault();
      zoom(
        draw,
        treeOf(draw).scale * Math.exp(-event.deltaY / 300),
        event.clientX,
        event.clientY,
      );
    },
    { passive: false },
  );

  // Before the page sees the click: the end of a drag is none, and "more" loads more.
  document.addEventListener(
    "click",
    function (event) {
      var draw = event.target.closest && event.target.closest("[data-tree]");
      if (!draw) return;
      if (dragged) {
        dragged = false;
        event.preventDefault();
        event.stopPropagation();
        return;
      }
      var more = event.target.closest(".ft-load-more[data-expand-id]");
      if (!more) return;
      event.preventDefault();
      event.stopPropagation();
      treeOf(draw).more.push(more.dataset.expandId);
      load(draw);
    },
    true,
  );
  document.addEventListener("keydown", function (event) {
    if (event.key !== "Enter" && event.key !== " ") return;
    var node =
      event.target.closest && event.target.closest(".ft-node, .ft-load-more");
    if (!node) return;
    event.preventDefault();
    node.dispatchEvent(
      new MouseEvent("click", { bubbles: true, cancelable: true }),
    );
  });
  // On a page that does not open runs in a panel, a run of the tree is a link.
  window.addEventListener("click", function (event) {
    if (event.defaultPrevented) return;
    var node =
      event.target.closest && event.target.closest("[data-tree] .ft-node");
    if (!node || !node.dataset.invId) return;
    var page = "/invocations/" + encodeURIComponent(node.dataset.invId);
    if (event.metaKey || event.ctrlKey) window.open(page);
    else window.location.href = page;
  });

  // --- All of it, for what is in the page now --------------------------------------

  function dressTrees() {
    document.querySelectorAll("[data-tree]").forEach(function (draw) {
      if (draw.querySelector("svg")) dressTree(draw, false);
      else if (draw.dataset.tree) seen.observe(draw);
    });
  }

  function start() {
    document.querySelectorAll("[data-panel-place]").forEach(setUp);
    document.querySelectorAll(".rl-panel").forEach(function (panel) {
      new MutationObserver(dressTrees).observe(panel, { childList: true });
    });
    document.addEventListener("rustvello:panel", dressTrees);
    dressTrees();
  }
  if (document.readyState === "loading")
    document.addEventListener("DOMContentLoaded", start);
  else start();
})();
