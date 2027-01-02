// The timeline page: the points and lines of the runs, names beside short bars, the
// run or event that is open in the panel, tips, zoom, keys, the open waiting rows.
// The page works without it; every bar is a link.
(function (global) {
  "use strict";

  var OPEN_KEY = "rustvello.timeline.waiting";
  var LINES_KEY = "rustvello.timeline.lines";
  var STORE_KEY = "rustvello.timeline.store";
  // The time before zooming, for "Reset".
  var BEFORE_KEY = "rustvello.timeline.before";
  var RANGE_KEYS = ["time_range", "start_date", "end_date"];
  // What can be open in the panel: its name in the address, and its page.
  var THINGS = {
    run: ["open", "/invocations/"],
    event: ["event", "/events/"],
    keeper: ["keeper", "/store/keepers/"],
  };
  // Less than this is a click with an unsteady hand.
  var DRAG_PX = 4;
  // With more runs the lines of all of them hide the bars: only the run that is
  // pointed at or open has lines then.
  var MAX_LINES = 600;
  // Children whose lines are drawn with the open run.
  var MAX_KIN = 200;
  var DOT = 4;
  // How far from a point the mouse may be; on a bar it must be on the point.
  var NEAR_PX = 7;
  var ON_PX = 5;
  // The drawing of the points is a little wider than the track, for its ends.
  var EDGE = 6;
  // Room for the point where a run starts, and between a bar and a name beside it.
  var INDENT = 9;
  var BESIDE = 7;
  // Runs in the list of one place.
  var MAX_PICK = 40;
  var SVG = "http://www.w3.org/2000/svg";

  // Bars whose words are not the name of their status.
  var CHIP_OF = {
    "Failed, retry follows": "Retry",
    "Sleeps or waits, goes on later": "Goes on later",
    "Cut off, its worker died": "Cut off",
    "No sign of life": "Cut off",
  };
  // Many short runs in one bar have the colour of most of them.
  var CHIP_OF_MANY = {
    "b-done": "Success",
    "b-fail": "Failed",
    "b-run": "Running",
    "b-taken": "Pending",
    "b-cut": "Cut off",
    "b-part": "Goes on later",
  };
  var PILL_OF = {
    "b-done": "s-done",
    "b-fail": "s-fail",
    "b-run": "s-run",
    "b-taken": "s-pend",
    "b-cut": "s-cut",
    "b-part": "s-paus",
    "b-wait": "s-wait",
  };

  function element(tag, className, text) {
    var node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
  }
  function stored(key) {
    try {
      return global.sessionStorage.getItem(key);
    } catch (_) {
      return null;
    }
  }
  function store(key, value) {
    try {
      if (value === null) global.sessionStorage.removeItem(key);
      else global.sessionStorage.setItem(key, value);
    } catch (_) {
      // No storage: the choice holds for this page only.
    }
  }
  function shortId(id) {
    return id.length > 9 ? id.slice(0, 4) + "…" + id.slice(-4) : id;
  }
  function took(ms) {
    if (ms < 1) return "<1 ms";
    if (ms < 1000) return Math.round(ms) + " ms";
    if (ms < 60000) return (ms / 1000).toFixed(ms < 10000 ? 2 : 1) + " s";
    if (ms < 5400000) return (ms / 60000).toFixed(1) + " min";
    return (ms / 3600000).toFixed(1) + " h";
  }
  function here() {
    return new URL(global.location.href);
  }

  function start() {
    var box = document.getElementById("timeline-container");
    if (!box) return;
    var axis = box.querySelector(".axis .p");
    var from = Date.parse(box.dataset.timelineStart);
    var to = Date.parse(box.dataset.timelineEnd);
    var panel = document.getElementById("run-panel");
    // Only with a store that keeps a diary.
    var storeRows = document.getElementById("timeline-store");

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
      return new Date(ms).toISOString().slice(11, 23);
    }
    function between(left, right) {
      return (
        clock(left) + " to " + clock(right) + " UTC, " + took(right - left)
      );
    }

    var over = element("div", "over");
    box.appendChild(over);
    function area(className) {
      var node = element("i", className);
      node.hidden = true;
      over.appendChild(node);
      return node;
    }
    function put(node, left, right) {
      node.style.left = left * 100 + "%";
      node.style.width = (right - left) * 100 + "%";
      node.hidden = false;
    }

    // --- The time under the mouse, here and in the chart below ----------------

    var cursor = area("cursor");
    var flag = element("b", "at");
    flag.hidden = true;
    axis.appendChild(flag);

    function cursorAt(ms) {
      if (ms === null || isNaN(ms) || to <= from || ms < from || ms > to) {
        cursor.hidden = true;
        flag.hidden = true;
        return;
      }
      var part = (ms - from) / (to - from);
      put(cursor, part, part);
      flag.textContent = clock(ms);
      flag.hidden = false;
      var x = part * width - flag.offsetWidth / 2;
      flag.style.left =
        Math.max(0, Math.min(width - flag.offsetWidth, x)) + "px";
    }
    var toTell;
    var telling = 0;
    function tellTime(ms) {
      toTell = ms;
      cursorAt(ms);
      if (telling) return;
      telling = global.requestAnimationFrame(function () {
        telling = 0;
        document.dispatchEvent(
          new CustomEvent("rustvello:time", {
            detail: { ms: toTell, source: "timeline" },
          }),
        );
      });
    }
    document.addEventListener("rustvello:time", function (event) {
      var detail = event.detail || {};
      if (detail.source !== "timeline")
        cursorAt(typeof detail.ms === "number" ? detail.ms : null);
    });

    // --- Tip ----------------------------------------------------------------

    var tip = element("div", "tl-tip");
    tip.hidden = true;
    document.body.appendChild(tip);

    function placeAt(node, x, y) {
      var left = Math.min(x + 14, global.innerWidth - node.offsetWidth - 8);
      var top = y + 18;
      if (top + node.offsetHeight > global.innerHeight - 8)
        top = y - node.offsetHeight - 12;
      node.style.left = Math.max(8, left) + "px";
      node.style.top = Math.max(8, top) + "px";
    }
    function pill(word, className) {
      var node = element("span", "pill " + className);
      node.append(element("i"), word);
      return node;
    }
    // { pill: [word, class], title, id, lines, bad, hint }
    function card(what, x, y) {
      tip.replaceChildren();
      var head = element("p", "head");
      if (what.pill) head.appendChild(pill(what.pill[0], what.pill[1]));
      if (what.title) head.appendChild(element("b", "", what.title));
      if (what.id) head.appendChild(element("span", "id", shortId(what.id)));
      if (head.firstChild) tip.appendChild(head);
      (what.lines || []).forEach(function (line, index) {
        if (line) tip.appendChild(element("p", index ? "q" : "", line));
      });
      if (what.bad) tip.appendChild(element("p", "bad", what.bad));
      if (what.hint) tip.appendChild(element("p", "hint", what.hint));
      // A click opened the panel and the rows moved under the pointer: no new tip
      // before the reader looks elsewhere.
      if (Date.now() < quietUntil) return;
      tip.hidden = false;
      placeAt(tip, x, y);
    }
    var quietUntil = 0;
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
      return (node.dataset.tip || "").split("\n");
    }
    function barClass(node) {
      return node.classList[1] || "";
    }
    // The lines of a bar: task; state and how long; from and to; worker; error.
    function cardOfBar(node) {
      var words = wordsOf(node);
      var state = node.dataset.state;
      var lasted = words[1] || "";
      if (lasted.startsWith(state + ", "))
        lasted = lasted.slice(state.length + 2);
      var worker = words.find(function (line, index) {
        return index > 2 && line.startsWith("worker ");
      });
      var rest = words.slice(3).filter(function (line) {
        return line !== worker;
      });
      return {
        pill: [
          state,
          node.classList.contains("again")
            ? "s-retry"
            : PILL_OF[barClass(node)] || "s-off",
        ],
        title: words[0],
        id: node.dataset.invocationId,
        lines: [
          state === "Waiting" ? lasted : (words[2] || "") + ", " + lasted,
          state === "Waiting" ? words[2] : "",
          worker,
        ],
        bad: rest.join(" "),
        hint: "click for details",
      };
    }
    function cardOfOther(node, x) {
      var words = wordsOf(node);
      var last = words[words.length - 1];
      var hint = "";
      if (last === "Click to zoom in") {
        hint = "click to zoom in";
        words.pop();
      } else if (
        node.dataset.invocationId ||
        node.dataset.eventId ||
        node.closest("[data-keeper]")
      ) {
        hint = "click for details";
      }
      var lines = words.slice(1);
      if (node.closest(".strip")) lines = [clock(timeAt(share(x))) + " UTC"];
      return { title: words[0], lines: lines, hint: hint };
    }
    function cardOf(node, x) {
      return node.matches(".bar[data-invocation-id]")
        ? cardOfBar(node)
        : cardOfOther(node, x);
    }

    // --- Runs, events and what joins them ------------------------------------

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
    var linksOfEvent = new Map();
    function join(map, key, link) {
      if (key === undefined) return;
      if (!map.has(key)) map.set(key, new Set());
      map.get(key).add(link);
    }
    data.links.forEach(function (link) {
      join(linksOf, link.from.run, link);
      join(linksOf, link.to.run, link);
      join(linksOfEvent, link.event, link);
    });

    // The bars by row, with what does not change: places in percent, names.
    var rows = [];
    var barsById = new Map();
    box.querySelectorAll(".ln[data-row]").forEach(function (row) {
      var bars = Array.from(row.querySelectorAll(".bar"), function (node) {
        var id = node.dataset.invocationId;
        if (id && !barsById.has(id)) barsById.set(id, []);
        if (id) barsById.get(id).push(node);
        var many = node.classList.contains("many");
        return {
          node: node,
          left: parseFloat(node.style.left) / 100,
          width: parseFloat(node.style.width) / 100,
          name: many
            ? ""
            : (node.dataset.taskKey || "").split("::").pop().split(".").pop(),
          chip: many
            ? CHIP_OF_MANY[barClass(node)]
            : CHIP_OF[node.dataset.state] || node.dataset.state,
          alsoFailed: node.classList.contains("has-fail"),
          away: false,
          beside: null,
          look: "",
        };
      });
      bars.sort(function (a, b) {
        return a.left - b.left;
      });
      var cross = row.querySelector(".cross");
      rows.push({
        key: Number(row.dataset.row),
        node: row,
        bars: bars,
        cross: cross ? parseFloat(cross.style.left) / 100 : null,
      });
    });
    function barsOf(id) {
      return barsById.get(id) || [];
    }

    // --- Names, times and marks that never lie on each other -------------------

    var pen = document.createElement("canvas").getContext("2d");
    var family = global.getComputedStyle(box).fontFamily;
    var widths = new Map();
    function widthOf(text) {
      var known = widths.get(text);
      if (known === undefined) {
        pen.font = "500 11px " + family;
        known = Math.ceil(pen.measureText(text).width) + 1;
        widths.set(text, known);
      }
      return known;
    }

    // A name stands in its bar between two points, else beside the bar, else only in
    // the tip. `dots` are the places of the points of the row, from left to right.
    function placeName(bar, next, dots, first) {
      var left = bar.left * width;
      var right = left + Math.max(2, bar.width * width);
      var need = widthOf(bar.name);
      var at = left + INDENT;
      var index = first;
      while (index < dots.length && dots[index] < right - ON_PX) {
        if (dots[index] - ON_PX - 1 >= at + need) break;
        if (dots[index] > left + ON_PX) at = dots[index] + ON_PX + 2;
        index += 1;
      }
      if (at + need + ON_PX <= right) return ["in", Math.round(at - left)];
      while (index < dots.length && dots[index] <= right + 1) index += 1;
      var limit = Math.min(
        next,
        index < dots.length ? dots[index] - ON_PX : Infinity,
        width,
      );
      if (right + BESIDE + 6 + need <= limit - 2)
        return ["beside", Math.round(right + BESIDE)];
      if (INDENT + need + ON_PX <= right - left) return ["in", INDENT];
      return ["", 0];
    }
    function writeName(bar, place) {
      var look = place[0] + place[1];
      if (look === bar.look) return;
      bar.look = look;
      bar.node.textContent = place[0] === "in" ? bar.name : "";
      bar.node.style.textIndent = place[0] === "in" ? place[1] + "px" : "";
      if (place[0] === "beside") {
        if (!bar.beside) {
          bar.beside = element("span", "nm", bar.name);
          bar.node.after(bar.beside);
        }
        bar.beside.style.left = place[1] + "px";
        bar.beside.hidden = false;
      } else if (bar.beside) {
        bar.beside.hidden = true;
      }
    }
    function writeNames() {
      rows.forEach(function (row) {
        if (!row.bars.length) return;
        var dots = (byRow.get(row.key) || []).map(function (dot) {
          return dot.x;
        });
        var first = 0;
        var shown = row.bars.filter(function (bar) {
          return !bar.away;
        });
        shown.forEach(function (bar, index) {
          if (!bar.name) return;
          var left = bar.left * width;
          while (first < dots.length && dots[first] < left - 1) first += 1;
          var next = shown[index + 1] ? shown[index + 1].left * width : width;
          if (row.cross !== null && row.cross * width > left)
            next = Math.min(next, row.cross * width - 6);
          writeName(bar, placeName(bar, next, dots, first));
        });
        row.bars.forEach(function (bar) {
          if (bar.away && bar.beside) {
            bar.beside.hidden = true;
            bar.look = "";
          }
        });
      });
    }

    var ticks = Array.from(axis.querySelectorAll(".ax"), function (node) {
      return { node: node, left: parseFloat(node.style.left) / 100 };
    });
    function thinTicks() {
      var free = -Infinity;
      ticks.forEach(function (tick) {
        var need = widthOf(tick.node.textContent);
        var left = tick.left * width;
        if (tick.node.classList.contains("last")) left -= need;
        else if (!tick.node.classList.contains("first")) left -= need / 2;
        var fits = left >= free && left >= 0 && left + need <= width + 4;
        tick.node.style.visibility = fits ? "" : "hidden";
        if (fits) free = left + need + 12;
      });
    }

    // The numbers of a strip: its peak first, then from left to right.
    var strips = Array.from(box.querySelectorAll(".p.strip"), function (strip) {
      return Array.from(strip.querySelectorAll(".num"), function (node) {
        var place = /([\d.]+)%/.exec(node.style.left);
        return {
          node: node,
          left: place ? Number(place[1]) / 100 : 0,
          top: node.classList.contains("top"),
        };
      }).sort(function (a, b) {
        return b.top - a.top || a.left - b.left;
      });
    });
    function thinNumbers() {
      strips.forEach(function (numbers) {
        var taken = [];
        numbers.forEach(function (number) {
          var need = widthOf(number.node.textContent) + 9;
          var left = Math.min(number.left * width, width - need);
          number.node.style.left = Math.max(0, left) + "px";
          number.node.hidden = taken.some(function (other) {
            return left < other[1] + 3 && left + need + 3 > other[0];
          });
          if (!number.node.hidden) taken.push([left, left + need]);
        });
      });
    }

    // As `side_by_side` in src/timeline/events.rs, for the real width.
    var markRows = new Map();
    box.querySelectorAll(".ln .ev").forEach(function (node) {
      if (!markRows.has(node.parentNode)) markRows.set(node.parentNode, []);
      markRows.get(node.parentNode).push({
        node: node,
        at: Number(node.dataset.at) / 100,
        long: node.dataset.long,
        short: node.dataset.short,
        left: 0,
      });
    });
    function placeMarks() {
      markRows.forEach(function (marks) {
        var room = function (text) {
          return text ? widthOf(text) + 14 : 8;
        };
        // Too many for the width, as on a phone: coloured signs without words.
        var tiny =
          marks.reduce(function (sum, mark) {
            return sum + room(mark.short);
          }, 0) > width;
        var free = 0;
        marks.forEach(function (mark, index) {
          mark.left = Math.max(mark.at * width, free);
          var next = marks[index + 1] ? marks[index + 1].at * width : width;
          mark.text =
            mark.left + room(mark.long) <= next ? mark.long : mark.short;
          if (tiny) mark.text = "";
          mark.node.classList.toggle("tiny", tiny);
          free = mark.left + room(mark.text);
        });
        var limit = width;
        for (var index = marks.length - 1; index >= 0; index--) {
          var most = limit - room(marks[index].text) + 2;
          if (marks[index].left <= most) break;
          marks[index].left = Math.max(0, most);
          limit = marks[index].left;
        }
        marks.forEach(function (mark) {
          mark.node.style.left = mark.left.toFixed(1) + "px";
          if (mark.node.textContent !== mark.text)
            mark.node.textContent = mark.text;
        });
      });
    }

    // --- Points and lines ---------------------------------------------------

    function drawing(className) {
      var node = document.createElementNS(SVG, "svg");
      node.setAttribute("class", className);
      node.setAttribute("aria-hidden", "true");
      var groups = [0, 1].map(function () {
        return node.appendChild(document.createElementNS(SVG, "g"));
      });
      box.appendChild(node);
      return groups;
    }
    // Of all runs, and over them of the run that is pointed at or open.
    var ways = drawing("ways");
    var points = drawing("dots");

    var height = {};
    var width = 0;
    // The visible points of each row from left to right, to find those under the mouse.
    var byRow = new Map();
    var hiddenStatus = new Set();
    var lines = document.getElementById("timeline-lines");

    function measure() {
      var top = box.getBoundingClientRect().top + box.clientTop;
      height = {};
      rows.forEach(function (row) {
        var rect = row.node.getBoundingClientRect();
        if (rect.height) height[row.key] = rect.top - top + rect.height / 2;
      });
      width = axis.getBoundingClientRect().width;
    }
    function across(ms) {
      return ((ms - from) / (to - from)) * width;
    }
    function inside(ms) {
      return ms >= from && ms <= to;
    }
    function circle(x, y, r) {
      var turn = "a" + r + " " + r + " 0 1 0 ";
      return (
        "M" +
        (x + EDGE - r).toFixed(1) +
        " " +
        y.toFixed(1) +
        turn +
        2 * r +
        " 0" +
        turn +
        -2 * r +
        " 0"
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
          if (!part) return;
          if (!paths.has(className)) paths.set(className, []);
          paths.get(className).push(part);
        },
        into: function (group) {
          group.replaceChildren();
          paths.forEach(function (parts, className) {
            var path = document.createElementNS(SVG, "path");
            path.setAttribute("class", className);
            path.setAttribute("d", parts.join(""));
            group.appendChild(path);
          });
        },
      };
    }
    function addWay(into, run, className, sameRow) {
      for (var at = 1; at < run.points.length; at++) {
        var a = run.points[at - 1];
        var b = run.points[at];
        // While it runs, its bar shows the way.
        var onBar = data.statuses[a[2]][1] === "s-run";
        if (a[0] !== b[0] || (sameRow && !onBar))
          into.add(className, line(a[0], a[1], b[0], b[1]));
      }
    }
    function addLink(into, link, more) {
      into.add(
        (link.kind === "trigger" ? "w-trigger" : "w-event") + more,
        line(link.from.row, link.from.at, link.to.row, link.to.at),
      );
    }
    function drawEveryone() {
      var way = layers();
      if (lines.checked && data.runs.length <= MAX_LINES) {
        data.runs.forEach(function (run) {
          addWay(way, run, "way", false);
        });
        data.links.forEach(function (link) {
          addLink(way, link, "");
        });
      }
      way.into(ways[0]);

      byRow = new Map();
      var drawn = new Map();
      var away = data.statuses.map(function (status) {
        return hiddenStatus.has(status[0]);
      });
      data.runs.forEach(function (run, number) {
        run.points.forEach(function (point) {
          var y = height[point[0]];
          if (y === undefined || away[point[2]] || !inside(point[1])) return;
          var dot = { x: across(point[1]), y: y, run: number, point: point };
          if (!byRow.has(point[0])) byRow.set(point[0], []);
          byRow.get(point[0]).push(dot);
          // One point where many would lie on each other: the last one, but a
          // failure is never hidden.
          var place = point[0] * 100000 + Math.round(dot.x / 3);
          var before = drawn.get(place);
          if (before && data.statuses[before.point[2]][1] === "s-fail") return;
          drawn.set(place, dot);
        });
      });
      byRow.forEach(function (dots) {
        dots.sort(function (a, b) {
          return a.x - b.x;
        });
      });
      var into = layers();
      // Points close to each other are smaller, so that a short bar stays in sight.
      var rows = new Map();
      drawn.forEach(function (dot) {
        if (!rows.has(dot.y)) rows.set(dot.y, []);
        rows.get(dot.y).push(dot);
      });
      rows.forEach(function (dots) {
        dots.sort(function (a, b) {
          return a.x - b.x;
        });
        dots.forEach(function (dot, at) {
          var room = Math.min(
            at ? dot.x - dots[at - 1].x : 99,
            at + 1 < dots.length ? dots[at + 1].x - dot.x : 99,
          );
          var small = room < 2 * DOT + 4;
          into.add(
            data.statuses[dot.point[2]][1] + (small ? " small" : ""),
            circle(dot.x, dot.y, small ? 2.5 : DOT),
          );
        });
      });
      into.into(points[0]);
    }
    function drawChosen() {
      var way = layers();
      var into = layers();
      var now = openThing();
      function strongRun(number) {
        var run = data.runs[number];
        addWay(way, run, "strong", true);
        run.points.forEach(function (point) {
          var y = height[point[0]];
          if (y === undefined || !inside(point[1])) return;
          into.add(
            data.statuses[point[2]][1] + " strong",
            circle(across(point[1]), y, DOT + 1),
          );
        });
      }
      function strongLinks(links) {
        (links || []).forEach(function (link) {
          addLink(way, link, " strong");
        });
      }
      var runs = new Set();
      [pointed && pointed.kind === "run" && pointed.id]
        .concat(now && now.kind === "run" && now.id)
        .forEach(function (id) {
          if (id && numberOf.has(id)) runs.add(numberOf.get(id));
        });
      runs.forEach(function (number) {
        var parent = data.runs[number].parent;
        if (parent !== undefined) addWay(way, data.runs[parent], "kin", true);
        (children.get(number) || [])
          .slice(0, MAX_KIN)
          .forEach(function (child) {
            addWay(way, data.runs[child], "kin", false);
          });
        strongLinks(linksOf.get(number));
        strongRun(number);
      });
      new Set(
        [pointed, now].map(function (thing) {
          return thing && thing.kind === "event" ? thing.id : null;
        }),
      ).forEach(function (id) {
        strongLinks(id && linksOfEvent.get(id));
      });
      way.into(ways[1]);
      into.into(points[1]);
    }
    function draw() {
      measure();
      if (!width) return;
      drawEveryone();
      drawChosen();
      writeNames();
      thinTicks();
      thinNumbers();
      placeMarks();
    }
    var planned = 0;
    function drawSoon() {
      if (planned) return;
      planned = global.requestAnimationFrame(function () {
        planned = 0;
        draw();
      });
    }
    // Every run with a point near this place, the nearest first, each once.
    function dotsAt(clientX, clientY, reach) {
      var rect = axis.getBoundingClientRect();
      var x = clientX - rect.left;
      var y = clientY - box.getBoundingClientRect().top - box.clientTop;
      var row = rows.find(function (row) {
        return Math.abs(height[row.key] - y) <= reach;
      });
      var found = new Map();
      ((row && byRow.get(row.key)) || []).forEach(function (dot) {
        var far = Math.abs(dot.x - x);
        if (far > reach) return;
        var before = found.get(dot.run);
        if (!before || far <= before.far)
          found.set(dot.run, { far: far, dot: dot });
      });
      return Array.from(found.values())
        .sort(function (a, b) {
          return a.far - b.far;
        })
        .map(function (one) {
          return one.dot;
        });
    }
    // What a click at this place is about: a bar or mark, or the runs of its points.
    function aim(event) {
      if (!event.target.closest || !event.target.closest(".p")) return null;
      var link = event.target.closest("a,button");
      if (!link) {
        var free = dotsAt(event.clientX, event.clientY, NEAR_PX);
        return free.length ? { dots: free } : null;
      }
      var id = link.dataset.invocationId;
      if (!id || !link.matches(".bar") || link.offsetWidth < 4 * ON_PX)
        return { node: link };
      var dots = dotsAt(event.clientX, event.clientY, ON_PX);
      var others = dots.some(function (dot) {
        return data.runs[dot.run].id !== id;
      });
      return others ? { dots: dots } : { node: link };
    }

    lines.checked = stored(LINES_KEY) !== "0";
    lines.addEventListener("change", function () {
      store(LINES_KEY, lines.checked ? "1" : "0");
      drawEveryone();
    });
    if (data.runs.length > MAX_LINES)
      lines.closest("label").title =
        "With more than " +
        MAX_LINES +
        " runs, only the run that you point at or open has lines";
    // The rows move when the waiting lines open, when the panel takes room and when
    // the window changes.
    if (global.ResizeObserver) new ResizeObserver(drawSoon).observe(box);
    document.addEventListener("rustvello:layout", drawSoon);
    if (document.fonts && document.fonts.ready)
      document.fonts.ready.then(function () {
        widths.clear();
        drawSoon();
      });

    // --- Statuses that are taken away -----------------------------------------

    document.querySelectorAll(".tl-chip").forEach(function (chip) {
      chip.addEventListener("click", function () {
        var on = chip.getAttribute("aria-pressed") !== "true";
        chip.setAttribute("aria-pressed", String(on));
        if (on) hiddenStatus.delete(chip.dataset.chip);
        else hiddenStatus.add(chip.dataset.chip);
        rows.forEach(function (row) {
          row.bars.forEach(function (bar) {
            var away =
              hiddenStatus.has(bar.chip) &&
              (!bar.alsoFailed || hiddenStatus.has("Failed"));
            if (away === bar.away) return;
            bar.away = away;
            bar.node.classList.toggle("away", away);
          });
        });
        draw();
      });
    });

    // --- What is pointed at ---------------------------------------------------

    var pointed = null;
    // Every stretch of one run is marked together, on all workers, with its lines.
    function pointAt(id, kind) {
      var next = id ? { id: id, kind: kind || "run" } : null;
      if (
        pointed === next ||
        (pointed &&
          next &&
          pointed.id === next.id &&
          pointed.kind === next.kind)
      )
        return;
      marked(pointed).forEach(function (bar) {
        bar.classList.remove("same");
      });
      pointed = next;
      marked(pointed).forEach(function (bar) {
        bar.classList.add("same");
      });
      drawChosen();
      markTree(next && next.kind === "run" ? next.id : null);
    }
    // The bars of a run; of an event those of the runs that it came from or started.
    function marked(thing) {
      if (!thing) return [];
      if (thing.kind === "run") return barsOf(thing.id);
      var bars = [];
      (linksOfEvent.get(thing.id) || []).forEach(function (link) {
        [link.from.run, link.to.run].forEach(function (run) {
          if (run !== undefined)
            bars.push.apply(bars, barsOf(data.runs[run].id));
        });
      });
      return bars;
    }
    function pointAtNode(node) {
      if (node.dataset.eventId) pointAt(node.dataset.eventId, "event");
      else pointAt(node.dataset.invocationId);
    }
    // The label of a worker lights up all its rows.
    box.querySelectorAll(".wk").forEach(function (worker) {
      var label = worker.querySelector(".group > .l");
      label.addEventListener("mouseenter", function () {
        worker.classList.add("lit");
      });
      label.addEventListener("mouseleave", function () {
        worker.classList.remove("lit");
      });
    });

    // A line of the status history lights up the worker it was on (panel.js).
    document.addEventListener("rustvello:worker", function (event) {
      var id = event.detail && event.detail.id;
      box.querySelectorAll(".wk").forEach(function (worker) {
        var group = worker.querySelector("[data-worker-id]");
        worker.classList.toggle(
          "lit",
          Boolean(id && group && group.dataset.workerId === id),
        );
      });
    });

    // --- The runs that lie on one point -----------------------------------------

    var pick = null;
    var pickedFrom = null;
    function closePick(giveFocus) {
      if (!pick) return;
      pick.remove();
      pick = null;
      if (giveFocus && pickedFrom && pickedFrom.focus)
        pickedFrom.focus({ preventScroll: true });
    }
    function choose(dots, x, y) {
      closePick(false);
      hideTip();
      pickedFrom = document.activeElement;
      pick = element("div", "tl-pick");
      pick.setAttribute("role", "dialog");
      pick.setAttribute("aria-label", "Runs at this place");
      pick.appendChild(element("p", "", dots.length + " runs at this place"));
      dots.slice(0, MAX_PICK).forEach(function (dot) {
        var run = data.runs[dot.run];
        var status = data.statuses[dot.point[2]];
        var choice = element("button");
        choice.type = "button";
        choice.title = data.tasks[run.task] + ", run " + run.id;
        choice.append(
          pill(status[0], status[1]),
          element("span", "task", data.tasks[run.task]),
          element("span", "time", clock(dot.point[1])),
        );
        choice.addEventListener("click", function () {
          closePick(false);
          open("run", run.id);
        });
        choice.addEventListener("mouseenter", function () {
          pointAt(run.id);
        });
        choice.addEventListener("focus", function () {
          pointAt(run.id);
        });
        pick.appendChild(choice);
      });
      if (dots.length > MAX_PICK)
        pick.appendChild(
          element(
            "p",
            "",
            "and " + (dots.length - MAX_PICK) + " more: zoom in to part them",
          ),
        );
      document.body.appendChild(pick);
      placeAt(pick, x, y);
      pick.querySelector("button").focus({ preventScroll: true });
    }
    document.addEventListener("pointerdown", function (event) {
      if (pick && !pick.contains(event.target)) closePick(false);
    });

    // --- The open run or event, in the panel -------------------------------------

    var asked = 0;

    // The address names it: `open` is a run, `event` an event, `keeper` a keeper.
    function openThing() {
      var given = here().searchParams;
      var kind = Object.keys(THINGS).find(function (kind) {
        return given.get(THINGS[kind][0]);
      });
      return kind ? { kind: kind, id: given.get(THINGS[kind][0]) } : null;
    }
    function name(url, thing) {
      Object.keys(THINGS).forEach(function (kind) {
        url.searchParams.delete(THINGS[kind][0]);
      });
      if (thing) url.searchParams.set(THINGS[thing.kind][0], thing.id);
      return url;
    }
    function pageOf(thing) {
      return THINGS[thing.kind][1] + encodeURIComponent(thing.id);
    }
    function panelOf(thing) {
      if (thing.kind !== "keeper") return pageOf(thing) + "/panel";
      // What a keeper was depends on the time that is shown.
      var time = new URLSearchParams({
        time_range: "custom",
        start_date: written(from),
        end_date: written(to),
      });
      return pageOf(thing) + "/panel?" + time;
    }
    function nodesOf(thing) {
      if (thing.kind === "run") return barsOf(thing.id);
      if (thing.kind === "keeper")
        return Array.from(
          box.querySelectorAll('[data-keeper="' + CSS.escape(thing.id) + '"]'),
        );
      return Array.from(
        box.querySelectorAll('[data-event-id="' + CSS.escape(thing.id) + '"]'),
      );
    }
    function markOpen(thing) {
      box.querySelectorAll(".sel").forEach(function (node) {
        node.classList.remove("sel");
      });
      if (thing)
        nodesOf(thing).forEach(function (node) {
          node.classList.add("sel");
        });
      drawChosen();
    }
    function say(thing, words) {
      var text = element("p", "rl-none q", words + " ");
      var link = element("a", "", "Open full page");
      link.href = pageOf(thing);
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
    function tellPanel(thing) {
      // On this page the button changes the time range.
      panel
        .querySelectorAll('a.bt[href^="/invocations/timeline"]')
        .forEach(function (link) {
          link.textContent = "Zoom to it";
        });
      document.dispatchEvent(
        new CustomEvent("rustvello:panel", {
          detail: { id: thing.id, kind: thing.kind },
        }),
      );
    }
    // Its bar stays in sight: under the time axis, above a panel at the bottom.
    function reveal(thing) {
      var node = nodesOf(thing)[0];
      if (!node) return;
      var rect = node.getBoundingClientRect();
      var room = panel.getBoundingClientRect();
      var below = room.left < box.getBoundingClientRect().right;
      var limit =
        (below && !panel.hidden && room.top > 80
          ? Math.min(room.top, global.innerHeight)
          : global.innerHeight) - 24;
      if (rect.bottom > limit) global.scrollBy({ top: rect.bottom - limit });
      else if (rect.top < 32) global.scrollBy({ top: rect.top - 56 });
    }
    async function show(thing) {
      var number = ++asked;
      quietUntil = Date.now() + 700;
      hideTip();
      if (thing.kind === "keeper" && storeRows) storeRows.open = true;
      markOpen(thing);
      if (panel.hidden) {
        say(thing, "Reading the " + thing.kind + ".");
        panel.hidden = false;
      }
      panel.setAttribute("aria-busy", "true");
      panel.setAttribute("aria-label", "The open " + thing.kind);
      try {
        var html = await read(panelOf(thing), true);
        if (number !== asked) return;
        panel.innerHTML = html;
        panel.scrollTop = 0;
        tellPanel(thing);
        if (thing.kind === "run") showTree(thing, number);
      } catch (error) {
        if (number !== asked) return;
        say(thing, "The monitor did not answer.");
      }
      panel.removeAttribute("aria-busy");
      draw();
      reveal(thing);
    }
    // The whole family as a drawing; pointing at a run marks it in the rows too.
    async function showTree(thing, number) {
      if (!panel.querySelector(".rl-family, .rl-tree")) return;
      // A place with an address is filled by panel.js.
      var given = panel.querySelector("[data-tree]");
      if (given && given.dataset.tree) return;
      try {
        var svg = await read(pageOf(thing) + "/family-tree", false);
        if (number !== asked || !svg.includes("ft-node")) return;
        var part = panel.querySelector(".rl-tree");
        if (!part) {
          part = element("section", "rl-sec rl-tree");
          part.appendChild(element("h3", "", "Family tree"));
          var after = panel.querySelector(".rl-actions");
          if (after) after.before(part);
          else panel.appendChild(part);
        }
        var place = part.querySelector("[data-tree]");
        if (!place) {
          place = element("div");
          place.dataset.tree = "";
          part.appendChild(place);
        }
        place.innerHTML = svg;
        part.hidden = false;
        tellPanel(thing);
      } catch (_) {
        // The list of parent and children is there.
      }
    }
    function treeNode(event) {
      return event.target.closest && event.target.closest(".rl-tree .ft-node");
    }
    function markTree(id) {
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
    function open(kind, id) {
      var thing = { kind: kind, id: id };
      var before = openThing();
      if (before && before.kind === kind && before.id === id) return;
      var url = name(here(), thing);
      // One step back closes the panel, however many runs were looked at.
      if (before) global.history.replaceState(null, "", url);
      else global.history.pushState(null, "", url);
      show(thing);
    }
    function hide() {
      asked += 1;
      panel.hidden = true;
      panel.removeAttribute("aria-busy");
      panel.replaceChildren();
      markOpen(null);
    }
    function close() {
      global.history.replaceState(null, "", name(here(), null));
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
      var keeper = event.target.closest("[data-keeper]");
      if (keeper) {
        event.preventDefault();
        open("keeper", keeper.dataset.keeper);
        return;
      }
      var goal = aim(event);
      if (!goal) return;
      if (goal.node) {
        var given = goal.node.dataset;
        if (!given.eventId && !given.invocationId) return;
        event.preventDefault();
        if (given.eventId) open("event", given.eventId);
        else open("run", given.invocationId);
        return;
      }
      event.preventDefault();
      if (goal.dots.length === 1) open("run", data.runs[goal.dots[0].run].id);
      else choose(goal.dots, event.clientX, event.clientY);
    });
    panel.addEventListener("click", function (event) {
      if (event.defaultPrevented || !plain(event)) return;
      if (event.target.closest("[data-close]")) {
        event.preventDefault();
        close();
        return;
      }
      var node = treeNode(event);
      if (node) {
        event.preventDefault();
        open("run", node.dataset.invId);
        return;
      }
      // A run or an event that the panel names opens here; a button leaves the page.
      var link = event.target.closest("a[href]");
      if (!link || link.matches(".bt, [data-full]")) return;
      var url = new URL(link.href);
      var parts = /^\/(invocations|events)\/([^/]+)$/.exec(url.pathname);
      if (!parts || parts[2] === "timeline") return;
      event.preventDefault();
      open(
        parts[1] === "events" ? "event" : "run",
        decodeURIComponent(parts[2]),
      );
    });
    panel.addEventListener("mouseover", function (event) {
      var node = treeNode(event);
      pointAt(node && node.dataset.invId);
    });
    panel.addEventListener("mouseleave", function () {
      pointAt(null);
    });
    global.addEventListener("popstate", function () {
      var thing = openThing();
      if (thing) show(thing);
      else hide();
    });

    // --- To another time, and back to the one before zooming --------------------

    function rangeOf(url) {
      var range = {};
      RANGE_KEYS.forEach(function (key) {
        var value = url.searchParams.get(key);
        if (value) range[key] = value;
      });
      return range;
    }
    // What this script kept when it zoomed to the time that is shown now.
    function zoomed() {
      try {
        var kept = JSON.parse(stored(BEFORE_KEY));
        if (kept && kept.at === JSON.stringify(rangeOf(here()))) return kept;
      } catch (_) {
        // Not written by this script.
      }
      return null;
    }
    function remember(next) {
      var kept = zoomed();
      store(
        BEFORE_KEY,
        JSON.stringify({
          before: kept ? kept.before : rangeOf(here()),
          at: JSON.stringify(rangeOf(next)),
          scroll: global.scrollY,
        }),
      );
    }
    function goTo(left, right) {
      left = Math.round(left);
      right = Math.max(Math.round(right), left + 5);
      var url = new URL(
        global.RustvelloMonitoringLinks.timelineFromCurrent({
          time_range: "custom",
          start_date: written(left),
          end_date: written(right),
        }),
        global.location.origin,
      );
      remember(url);
      global.location.href = url.href;
    }
    var reset = document.getElementById("timeline-reset");
    var kept = zoomed();
    if (kept && reset) {
      var back = here();
      RANGE_KEYS.forEach(function (key) {
        back.searchParams.delete(key);
        if (kept.before[key]) back.searchParams.set(key, kept.before[key]);
      });
      reset.href = back.pathname + back.search;
    } else if (!kept) {
      store(BEFORE_KEY, null);
    }
    // The open run or event goes along to another time or filter of this page.
    document.addEventListener(
      "click",
      function (event) {
        var link = event.target.closest && event.target.closest("a[href]");
        if (!link) return;
        var url = new URL(link.href);
        var selected = url.searchParams.get("selected");
        // A link to another selected run opens that one.
        if (
          url.origin !== global.location.origin ||
          url.pathname !== global.location.pathname ||
          (selected && selected !== here().searchParams.get("selected"))
        )
          return;
        var thing = openThing();
        name(url, thing);
        link.href = url.pathname + url.search;
        if (link === reset) {
          store(BEFORE_KEY, null);
          return;
        }
        if (
          link.closest(".tlp") &&
          !link.closest(".words") &&
          JSON.stringify(rangeOf(url)) !== JSON.stringify(rangeOf(here()))
        )
          remember(url);
      },
      true,
    );
    document.addEventListener("submit", function (event) {
      var thing = openThing();
      if (!thing || !event.target.closest(".tlp")) return;
      var field = document.createElement("input");
      field.type = "hidden";
      field.name = THINGS[thing.kind][0];
      field.value = thing.id;
      event.target.appendChild(field);
    });
    function pan(direction) {
      var step = ((to - from) / 4) * direction;
      // Never into the future.
      if (direction > 0) step = Math.min(step, Date.now() - to);
      if (Math.abs(step) >= (to - from) / 100) goTo(from + step, to + step);
    }
    function press(id) {
      var link = document.getElementById(id);
      if (link) link.click();
    }

    // Ctrl or Cmd with the wheel zooms around the pointer; the page moves there when
    // the wheel stands still.
    var wheel = null;
    box.addEventListener(
      "wheel",
      function (event) {
        if (!event.ctrlKey && !event.metaKey) return;
        if (!event.target.closest(".p") || drag) return;
        event.preventDefault();
        if (!wheel) wheel = { from: from, to: to, timer: 0 };
        var delta = Math.max(-40, Math.min(40, event.deltaY));
        var middle = timeAt(share(event.clientX));
        var factor = Math.exp(delta * 0.01);
        var left = middle - (middle - wheel.from) * factor;
        var right = middle + (wheel.to - middle) * factor;
        right = Math.min(right, Math.max(to, Date.now()));
        if (right - left < 20) return;
        wheel.from = left;
        wheel.to = right;
        put(
          chosen,
          Math.min(1, Math.max(0, (left - from) / (to - from))),
          Math.min(1, Math.max(0, (right - from) / (to - from))),
        );
        card(
          {
            title: factor < 1 ? "Zoom in" : "Zoom out",
            lines: [between(left, right)],
          },
          event.clientX,
          event.clientY,
        );
        global.clearTimeout(wheel.timer);
        wheel.timer = global.setTimeout(function () {
          var goal = wheel;
          wheel = null;
          var change = Math.abs((goal.to - goal.from) / (to - from) - 1);
          if (change > 0.02) {
            goTo(goal.from, goal.to);
            return;
          }
          chosen.hidden = true;
          hideTip();
        }, 320);
      },
      { passive: false },
    );
    function stopWheel() {
      if (!wheel) return false;
      global.clearTimeout(wheel.timer);
      wheel = null;
      chosen.hidden = true;
      hideTip();
      return true;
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
      if (aim(event)) return;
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
          tellTime(null);
        }
        var now = share(event.clientX);
        var left = Math.min(now, drag.share);
        var right = Math.max(now, drag.share);
        put(chosen, left, right);
        card(
          {
            title: "Zoom in",
            lines: [between(timeAt(left), timeAt(right))],
          },
          event.clientX,
          event.clientY,
        );
        return;
      }
      if (event.pointerType === "touch" || wheel) return;
      if (!event.target.closest(".p")) {
        hideTip();
        tellTime(null);
        return;
      }
      tellTime(timeAt(share(event.clientX)));
      var goal = pick ? null : aim(event);
      box.classList.toggle("on-dot", Boolean(goal && goal.dots));
      if (goal && goal.dots) {
        cardOfDots(goal.dots, event.clientX, event.clientY);
        return;
      }
      var node = event.target.closest("[title],[data-tip]");
      if (pick || !node || !node.closest(".p") || !box.contains(node)) {
        if (!pick) hideTip();
        return;
      }
      pointAtNode(node);
      card(cardOf(node, event.clientX), event.clientX, event.clientY);
    });
    function cardOfDots(dots, x, y) {
      var dot = dots[0];
      var run = data.runs[dot.run];
      pointAt(run.id);
      if (dots.length > 1) {
        var names = Array.from(
          new Set(
            dots.map(function (dot) {
              return data.tasks[data.runs[dot.run].task];
            }),
          ),
        );
        card(
          {
            title: dots.length + " runs at this place",
            lines: [
              names.slice(0, 4).join(", ") +
                (names.length > 4 ? " and others" : ""),
            ],
            hint: "click to choose one",
          },
          x,
          y,
        );
        return;
      }
      card(
        {
          pill: data.statuses[dot.point[2]],
          title: data.tasks[run.task],
          id: run.id,
          lines: ["at " + clock(dot.point[1]) + " UTC"],
          hint: "click for details",
        },
        x,
        y,
      );
    }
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
      goTo(left, right);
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
      if (drag) return;
      if (!pick && !wheel) hideTip();
      tellTime(null);
    });
    global.addEventListener(
      "scroll",
      function () {
        hideTip();
        closePick(false);
      },
      { passive: true },
    );

    box.addEventListener("focusin", function (event) {
      var node = event.target.closest(".p a");
      if (!node || !node.matches(":focus-visible")) return;
      var rect = node.getBoundingClientRect();
      pointAtNode(node);
      card(cardOf(node, rect.left), rect.left, rect.bottom - 10);
    });
    box.addEventListener("focusout", hideTip);

    // --- Keys ------------------------------------------------------------------

    function clearSelection() {
      var url = here();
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
      rows = rows.filter(function (row) {
        return row.node.isConnected;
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
    // The runs with a bar, in the order of their first one.
    var order = null;
    function step(by) {
      var now = openThing();
      if (!now || now.kind !== "run") return false;
      if (!order) {
        var first = new Map();
        rows.forEach(function (row) {
          row.bars.forEach(function (bar) {
            var id = bar.node.dataset.invocationId;
            if (id && !(first.get(id) <= bar.left)) first.set(id, bar.left);
          });
        });
        order = Array.from(first.keys()).sort(function (a, b) {
          return first.get(a) - first.get(b);
        });
      }
      var at = order.indexOf(now.id);
      var next = order[at < 0 ? 0 : at + by];
      if (next) open("run", next);
      return true;
    }
    document.addEventListener(
      "keydown",
      function (event) {
        // An open menu takes the key first (monitoring.js).
        if (event.key !== "Escape" || document.querySelector(".mn[open]"))
          return;
        if (pick) {
          closePick(true);
          return;
        }
        if (stopWheel()) return;
        if (drag) {
          stopDrag();
          hideTip();
          skipClick = true;
          return;
        }
        hideTip();
        if (openThing()) close();
        else clearSelection();
      },
      true,
    );
    document.addEventListener("keydown", function (event) {
      if (
        event.defaultPrevented ||
        event.metaKey ||
        event.ctrlKey ||
        event.altKey ||
        pick ||
        document.querySelector(".mn[open]") ||
        event.target.isContentEditable ||
        event.target.closest(
          'input:not([type="checkbox"]), select, textarea, [role="separator"]',
        )
      )
        return;
      var done = true;
      if (event.key === "+" || event.key === "=") press("timeline-zoom-in");
      else if (event.key === "-") press("timeline-zoom-out");
      else if (event.key === "0") press("timeline-reset");
      else if (event.key === "ArrowLeft") pan(-1);
      else if (event.key === "ArrowRight") pan(1);
      else if (event.key === "j" || event.key === "ArrowDown") done = step(1);
      else if (event.key === "k" || event.key === "ArrowUp") done = step(-1);
      else done = false;
      if (done) event.preventDefault();
    });

    // --- The rows of the store and the waiting rows stay as they were left ------

    if (storeRows) {
      storeRows.open = stored(STORE_KEY) !== "0";
      storeRows.addEventListener("toggle", function () {
        store(STORE_KEY, storeRows.open ? "1" : "0");
      });
    }
    var waiting = document.getElementById("timeline-waiting");
    if (waiting) {
      waiting.open = stored(OPEN_KEY) === "1";
      waiting.addEventListener("toggle", function () {
        store(OPEN_KEY, waiting.open ? "1" : "0");
      });
    }

    // --- The first drawing, and the run or event that the address names ----------

    draw();
    var first = openThing();
    if (!first && here().searchParams.get("selected"))
      first = { kind: "run", id: here().searchParams.get("selected") };
    if (first) {
      global.history.replaceState(null, "", name(here(), first));
      show(first);
    } else if (kept && kept.scroll) {
      global.scrollTo(0, kept.scroll);
    }
  }

  if (document.readyState === "loading")
    document.addEventListener("DOMContentLoaded", start);
  else start();
})(window);
