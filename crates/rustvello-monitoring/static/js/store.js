// The page of the store: signs that find their room, the moment under the pointer in
// words, the picture and the list that show the same event, zoom, keys, and the keeper
// that is open in the panel. The page works without it; every sign is a link.
// The part #store-live is read again while the page is open (monitoring.js): then all
// nodes in it are new ones.
(function (global) {
  "use strict";

  var RANGE_KEYS = ["time_range", "start_date", "end_date"];
  // Less than this is a click with an unsteady hand.
  var DRAG_PX = 4;

  function element(tag, className, text) {
    var node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
  }
  function here() {
    return new URL(global.location.href);
  }
  function clock(ms) {
    return new Date(ms).toISOString().slice(11, 19);
  }
  // As the date fields write it: milliseconds, UTC, no zone.
  function written(ms) {
    return new Date(ms).toISOString().slice(0, 23);
  }
  function custom(from, to) {
    return {
      time_range: "custom",
      start_date: written(from),
      end_date: written(to),
    };
  }
  // As words::micros and human_size on the server.
  function micros(value) {
    if (value < 1000) return value + " µs";
    if (value < 9950) return (value / 1000).toFixed(1) + " ms";
    if (value < 999500) return Math.round(value / 1000) + " ms";
    return (value / 1e6).toFixed(value < 9995000 ? 2 : 1) + " s";
  }
  function bytes(value) {
    var units = ["B", "KB", "MB", "GB", "TB"];
    var unit = 0;
    while (value >= 1000 && unit < units.length - 1) {
      value /= 1000;
      unit += 1;
    }
    return (unit ? value.toFixed(1) : value) + " " + units[unit];
  }
  function count(number, one, many) {
    return number + " " + (number === 1 ? one : many);
  }
  function perSecond(value) {
    return value === 0
      ? "0"
      : value.toFixed(value < 10 ? 2 : value < 100 ? 1 : 0);
  }

  function start() {
    if (!document.getElementById("store-live")) return;
    // It stays when what is in it is read again.
    var place = document.getElementById("store-live").parentNode;
    var panel = document.getElementById("keeper-panel");

    // --- What is in the page now --------------------------------------------------

    var box = null;
    var axis = null;
    var data = null;
    var over = null;
    var guide = null;
    var cursor = null;
    var flag = null;
    var chosen = null;
    // What the labels say when no moment is pointed at.
    var usual = new Map();
    // The moment that a click keeps, in milliseconds.
    var kept = null;
    var drag = null;
    var skipClick = false;

    function find() {
      box = document.getElementById("store-picture");
      data = null;
      usual = new Map();
      drag = null;
      if (!box) return;
      axis = box.querySelector(".axis .p");
      try {
        data = JSON.parse(document.getElementById("store-data").textContent);
      } catch (_) {
        // The picture still says it in its tips.
      }
      over = element("div", "over");
      guide = over.appendChild(element("i", "guide"));
      cursor = over.appendChild(element("i", "cursor"));
      chosen = over.appendChild(element("i", "drag"));
      [guide, cursor, chosen].forEach(function (node) {
        node.hidden = true;
      });
      box.appendChild(over);
      flag = element("b", "at");
      flag.hidden = true;
      axis.appendChild(flag);
      box
        .querySelectorAll(
          "[data-role],[data-footing],[data-flush],[data-calls]",
        )
        .forEach(function (node) {
          usual.set(node, node.textContent);
        });
    }

    function share(clientX) {
      var rect = axis.getBoundingClientRect();
      if (!rect.width) return 0;
      return Math.min(1, Math.max(0, (clientX - rect.left) / rect.width));
    }
    function timeAt(part) {
      return data.from + part * (data.to - data.from);
    }
    function put(node, left, right) {
      node.style.left = left * 100 + "%";
      node.style.width = (right - left) * 100 + "%";
      node.hidden = false;
    }

    // --- Signs never lie on each other ----------------------------------------------

    var pen = document.createElement("canvas").getContext("2d");
    function widthOf(text) {
      pen.font = "500 11px " + global.getComputedStyle(box).fontFamily;
      return Math.ceil(pen.measureText(text).width) + 15;
    }
    // Its words where there is room, else its sign. Signs that have no room at all
    // become one with the number of all of them.
    function placeSigns() {
      if (!box) return;
      var width = axis.getBoundingClientRect().width;
      if (!width) return;
      box.querySelectorAll(".ln .p").forEach(function (track) {
        var signs = Array.from(track.querySelectorAll(".ev"), function (node) {
          return {
            node: node,
            at: (Number(node.dataset.at) / 100) * width,
            short: node.dataset.short,
            long: node.dataset.long,
            keys: node.dataset.keys.split(" "),
            many: false,
          };
        });
        var shown = [];
        signs.forEach(function (sign) {
          var last = shown[shown.length - 1];
          var room = last ? last.at + widthOf(last.short) : 0;
          sign.node.hidden = Boolean(last && sign.at < room - 6);
          if (!sign.node.hidden) {
            shown.push(sign);
            return;
          }
          last.keys = last.keys.concat(sign.keys);
          last.many = true;
          last.short = last.short.split(" ")[0] + " " + last.keys.length;
          last.long = last.short;
        });
        var free = 0;
        shown.forEach(function (sign, index) {
          var next = shown[index + 1];
          var left = Math.max(sign.at, free);
          var limit = next ? next.at : width;
          var fits = left + widthOf(sign.long) <= limit;
          var text = fits ? sign.long : sign.short;
          left = Math.max(0, Math.min(left, width - widthOf(text)));
          free = left + widthOf(text);
          sign.node.textContent = text;
          sign.node.style.left = left.toFixed(1) + "px";
          sign.node.dataset.all = sign.keys.join(" ");
          if (sign.many) sign.node.dataset.many = "";
          else delete sign.node.dataset.many;
        });
      });
      var ends = -Infinity;
      box.querySelectorAll(".axis .ax").forEach(function (tick) {
        tick.style.visibility = "";
        var rect = tick.getBoundingClientRect();
        var fits = rect.left >= ends + 10;
        tick.style.visibility = fits ? "" : "hidden";
        if (fits) ends = rect.right;
      });
    }
    function keysOf(sign) {
      return (sign.dataset.all || sign.dataset.keys).split(" ");
    }
    function signsOf(key) {
      return Array.from(box.querySelectorAll(".ev:not([hidden])")).filter(
        function (sign) {
          return keysOf(sign).indexOf(key) >= 0;
        },
      );
    }

    // --- One moment in words -----------------------------------------------------------

    function isAt(keeper, ms) {
      return keeper.is.find(function (one) {
        return one[0] <= ms && ms <= one[1];
      });
    }
    function cellAt(ms) {
      var cells = data.calls.length;
      var part = (ms - data.from) / (data.to - data.from);
      return Math.min(cells - 1, Math.floor(part * cells));
    }
    // `null`: the labels say again what is true at the end of the time.
    function tell(ms) {
      if (!data) return;
      usual.forEach(function (text, node) {
        if (ms === null) node.textContent = text;
      });
      var line = document.getElementById("store-moment");
      var link = line.querySelector("a");
      line.classList.toggle("kept", ms !== null && ms === kept);
      if (ms === null) {
        cursor.hidden = true;
        flag.hidden = true;
        return;
      }
      var part = (ms - data.from) / (data.to - data.from);
      put(cursor, part, part);
      flag.textContent = clock(ms);
      flag.hidden = false;
      var width = axis.getBoundingClientRect().width;
      flag.style.left =
        Math.max(
          0,
          Math.min(
            width - flag.offsetWidth,
            part * width - flag.offsetWidth / 2,
          ),
        ) + "px";

      var cell = cellAt(ms);
      var writer = null;
      var disks = 0;
      var memories = 0;
      var refuge = 0;
      data.keepers.forEach(function (keeper, index) {
        var lane = box.querySelector('[data-lane="' + index + '"]');
        var one = isAt(keeper, ms);
        var flush = keeper.flush[cell];
        lane.querySelector("[data-role]").textContent = one ? one[2] : "–";
        lane.querySelector("[data-footing]").textContent = one
          ? one[3]
          : "not known";
        lane.querySelector("[data-flush]").textContent =
          flush === null || !one ? "" : micros(flush);
        if (!one || (one[2] !== "writer" && one[2] !== "copy")) return;
        if (one[2] === "writer") writer = [keeper.short, one[4]];
        if (one[3] === "on its disk") disks += 1;
        else if (one[3] !== "holds nothing yet") memories += 1;
        refuge += keeper.refuge[cell] || 0;
      });
      var calls = data.calls[cell];
      box.querySelector("[data-calls]").textContent =
        calls === null ? "" : perSecond(calls);
      var words = [];
      if (ms > data.until) words.push("nothing is known yet");
      else {
        words.push(
          writer
            ? writer[0] + " writes, epoch " + writer[1]
            : "nobody writes, calls wait",
        );
        if (disks || memories)
          words.push(
            "answers are on " +
              [
                disks && count(disks, "disk", "disks"),
                memories && count(memories, "memory", "memories"),
              ]
                .filter(Boolean)
                .join(" and "),
          );
        if (refuge) words.push(bytes(refuge) + " only in memory");
      }
      line.querySelector("[data-at]").textContent = clock(ms) + " UTC";
      line.querySelector("[data-words]").textContent = words.join("; ");
      var half = Math.min(600000, Math.max(5000, (data.to - data.from) / 20));
      link.href = global.RustvelloMonitoringLinks.timeline(
        custom(ms - half, ms + half),
      );
      link.hidden = false;
    }
    // Back to the moment that was kept, or to none.
    function rest() {
      if (kept === null) forget();
      else tell(kept);
    }

    // --- Tips -------------------------------------------------------------------------

    var tip = element("div", "tl-tip");
    tip.hidden = true;
    document.body.appendChild(tip);
    function card(title, lines, x, y) {
      tip.replaceChildren(element("p", "head"));
      tip.firstChild.appendChild(element("b", "", title));
      lines.forEach(function (line, index) {
        if (line) tip.appendChild(element("p", index ? "q" : "", line));
      });
      tip.hidden = false;
      var left = Math.min(x + 14, global.innerWidth - tip.offsetWidth - 8);
      var top = y + 18;
      if (top + tip.offsetHeight > global.innerHeight - 8)
        top = y - tip.offsetHeight - 12;
      tip.style.left = Math.max(8, left) + "px";
      tip.style.top = Math.max(8, top) + "px";
    }
    function hideTip() {
      tip.hidden = true;
    }
    // The browser shows a title late and only once; the same words go in the tip.
    function cardOf(node, x, y) {
      if (node.title) {
        node.dataset.tip = node.title;
        if (node.matches("a")) node.setAttribute("aria-label", node.title);
        node.removeAttribute("title");
      }
      var words = (node.dataset.tip || "").split("\n");
      if ("many" in node.dataset)
        words = [keysOf(node).length + " events", "click to read about them"];
      card(words[0], words.slice(1), x, y);
    }

    // --- The picture and the list show the same event -----------------------------------

    function lineOf(key) {
      return document.getElementById(key);
    }
    function light(keys) {
      place.querySelectorAll(".lit").forEach(function (node) {
        node.classList.remove("lit");
      });
      keys.forEach(function (key) {
        var line = lineOf(key);
        if (!line || !box) return;
        line.classList.add("lit");
        signsOf(key).forEach(function (sign) {
          sign.classList.add("lit");
        });
        var of = line.dataset.of;
        if (of) {
          var lane = box.querySelector(
            '.sv-lane[data-keeper="' + CSS.escape(of) + '"]',
          );
          if (lane) lane.classList.add("lit");
        }
      });
      guideTo(keys.length === 1 ? keys[0] : openKey());
    }
    function guideTo(key) {
      var line = key && lineOf(key);
      if (!guide) return;
      guide.hidden = !line;
      if (line) put(guide, line.dataset.left / 100, line.dataset.left / 100);
    }
    function openKey() {
      var line = place.querySelector(".sv-line[open]");
      return line ? line.id : null;
    }
    // The open row is in the address, so that a link shows the same one.
    function nameOpen() {
      var url = here();
      var key = openKey();
      if (key) url.searchParams.set("event", key);
      else url.searchParams.delete("event");
      url.hash = "";
      global.history.replaceState(null, "", url);
      if (!box) return;
      box.querySelectorAll(".ev.sel").forEach(function (sign) {
        sign.classList.remove("sel");
      });
      if (key)
        signsOf(key).forEach(function (sign) {
          sign.classList.add("sel");
        });
      guideTo(key);
    }
    function read(key, focus) {
      var line = lineOf(key);
      if (!line) return;
      line.open = true;
      line.scrollIntoView({ block: "nearest" });
      if (focus) line.querySelector("summary").focus({ preventScroll: true });
    }
    place.addEventListener(
      "toggle",
      function (event) {
        if (event.target.matches(".sv-line")) nameOpen();
      },
      true,
    );
    function step(by) {
      var lines = Array.from(place.querySelectorAll(".sv-line"));
      if (!lines.length) return;
      var at = lines.findIndex(function (line) {
        return line.open;
      });
      var next = lines[at < 0 ? 0 : at + by];
      if (next) read(next.id, true);
    }

    // --- The open keeper ----------------------------------------------------------------

    var asked = 0;
    function markKeeper(name) {
      if (!box) return;
      box.querySelectorAll(".sv-lane").forEach(function (lane) {
        lane.classList.toggle("sel", lane.dataset.keeper === name);
      });
    }
    function rangeQuery() {
      var from = here().searchParams;
      var query = new URLSearchParams();
      RANGE_KEYS.forEach(function (key) {
        if (from.get(key)) query.set(key, from.get(key));
      });
      return query.toString();
    }
    async function showKeeper(name, again) {
      var number = ++asked;
      markKeeper(name);
      try {
        var response = await fetch(
          "/store/keepers/" +
            encodeURIComponent(name) +
            "/panel?" +
            rangeQuery(),
        );
        if (!response.ok) throw new Error("status " + response.status);
        var html = await response.text();
        if (number !== asked) return;
        var old = panel.querySelector(".rl-body");
        var top = again && old ? old.scrollTop : 0;
        panel.innerHTML = html;
        panel.hidden = false;
        panel.querySelector(".rl-body").scrollTop = top;
        if (!again)
          document.dispatchEvent(
            new CustomEvent("rustvello:panel", {
              detail: { id: name, kind: "keeper" },
            }),
          );
      } catch (_) {
        // On a page that is read again the old numbers stay, as those of the page do.
        if (again || number !== asked) return;
        panel.replaceChildren(
          element("p", "rl-none", "The monitor did not answer."),
        );
        panel.hidden = false;
      }
    }
    function openKeeper(name) {
      var url = here();
      url.searchParams.set("keeper", name);
      if (here().searchParams.get("keeper"))
        global.history.replaceState(null, "", url);
      else global.history.pushState(null, "", url);
      showKeeper(name, false);
    }
    function closeKeeper() {
      asked += 1;
      panel.hidden = true;
      panel.replaceChildren();
      markKeeper(null);
    }
    function dropKeeper() {
      var url = here();
      url.searchParams.delete("keeper");
      global.history.replaceState(null, "", url);
      closeKeeper();
    }
    global.addEventListener("popstate", function () {
      var name = here().searchParams.get("keeper");
      if (name) showKeeper(name, false);
      else closeKeeper();
    });
    panel.addEventListener("click", function (event) {
      if (!plain(event)) return;
      if (event.target.closest("[data-close]")) {
        event.preventDefault();
        dropKeeper();
        return;
      }
      var link = event.target.closest("[data-event-key]");
      if (!link || !lineOf(link.dataset.eventKey)) return;
      event.preventDefault();
      // On a phone the panel lies over the list.
      if (global.matchMedia("(max-width: 640px)").matches) dropKeeper();
      read(link.dataset.eventKey, true);
    });

    // --- Mouse ---------------------------------------------------------------------------

    function plain(event) {
      return (
        event.button === 0 &&
        !event.defaultPrevented &&
        !event.metaKey &&
        !event.ctrlKey &&
        !event.shiftKey &&
        !event.altKey
      );
    }
    function goTo(from, to) {
      var url = here();
      var range = custom(
        Math.round(from),
        Math.max(Math.round(to), Math.round(from) + 5),
      );
      RANGE_KEYS.forEach(function (key) {
        url.searchParams.set(key, range[key]);
      });
      global.location.href = url.href;
    }
    function inTrack(event) {
      return box && data && event.target.closest("#store-picture .ln > .p");
    }
    place.addEventListener("pointerdown", function (event) {
      skipClick = false;
      // A finger scrolls the page; it has the zoom buttons.
      if (event.button !== 0 || event.pointerType === "touch") return;
      if (!inTrack(event) || event.target.closest("a")) return;
      drag = { x: event.clientX, share: share(event.clientX), moved: false };
    });
    document.addEventListener("pointermove", function (event) {
      if (!drag) return;
      if (!drag.moved && Math.abs(event.clientX - drag.x) < DRAG_PX) return;
      drag.moved = true;
      box.classList.add("dragging");
      var now = share(event.clientX);
      var left = Math.min(now, drag.share);
      var right = Math.max(now, drag.share);
      put(chosen, left, right);
      card(
        "Zoom in",
        [clock(timeAt(left)) + " to " + clock(timeAt(right)) + " UTC"],
        event.clientX,
        event.clientY,
      );
    });
    function stopDrag() {
      drag = null;
      if (!box) return;
      chosen.hidden = true;
      box.classList.remove("dragging");
      hideTip();
    }
    document.addEventListener("pointerup", function (event) {
      if (!drag) return;
      var moved = drag.moved;
      var left = timeAt(Math.min(share(event.clientX), drag.share));
      var right = timeAt(Math.max(share(event.clientX), drag.share));
      stopDrag();
      if (!moved) return;
      skipClick = true;
      goTo(left, right);
    });
    document.addEventListener("pointercancel", stopDrag);

    place.addEventListener("pointermove", function (event) {
      if (drag || event.pointerType === "touch" || !box) return;
      if (!inTrack(event)) {
        hideTip();
        return;
      }
      tell(timeAt(share(event.clientX)));
      var sign = event.target.closest(".ev");
      light(sign ? keysOf(sign) : []);
      var node = event.target.closest("[title],[data-tip]");
      if (node && node.closest(".ln > .p"))
        cardOf(node, event.clientX, event.clientY);
      else hideTip();
    });
    place.addEventListener("pointerover", function (event) {
      var line = event.target.closest(".sv-line");
      if (line) light([line.id]);
    });
    place.addEventListener("pointerout", function (event) {
      var to = event.relatedTarget;
      var line = event.target.closest(".sv-line");
      if (line && !(to && line.contains(to))) light([]);
      if (!box || !box.contains(event.target) || (to && box.contains(to)))
        return;
      light([]);
      hideTip();
      if (!drag) rest();
    });
    global.addEventListener("scroll", hideTip, { passive: true });

    place.addEventListener("click", function (event) {
      if (skipClick) {
        skipClick = false;
        event.preventDefault();
        return;
      }
      if (!plain(event)) return;
      var sign = event.target.closest(".ln > .p .ev");
      if (sign) {
        event.preventDefault();
        var keys = keysOf(sign);
        // The newest of them is the first in the list.
        read(keys[keys.length - 1], true);
        light(keys);
        return;
      }
      var name = event.target.closest(".sv-lane > .l");
      if (name) {
        event.preventDefault();
        openKeeper(name.parentNode.dataset.keeper);
        return;
      }
      if (!inTrack(event) || event.target.closest("a")) return;
      var ms = timeAt(share(event.clientX));
      kept = kept !== null && Math.abs(kept - ms) < 1 ? null : ms;
      tell(ms);
    });
    place.addEventListener("focusin", function (event) {
      var sign = event.target.closest(".ln > .p .ev");
      if (!sign || !sign.matches(":focus-visible")) return;
      var rect = sign.getBoundingClientRect();
      light(keysOf(sign));
      cardOf(sign, rect.left, rect.bottom - 10);
    });
    place.addEventListener("focusout", function (event) {
      if (!event.target.closest(".ln > .p .ev")) return;
      hideTip();
      light([]);
    });

    // --- Keys, as on the timeline -----------------------------------------------------------

    function pan(direction) {
      if (!data) return;
      var step = ((data.to - data.from) / 4) * direction;
      // Never into the future.
      if (direction > 0) step = Math.min(step, Date.now() - data.to);
      if (Math.abs(step) >= (data.to - data.from) / 100)
        goTo(data.from + step, data.to + step);
    }
    function press(id) {
      var link = document.getElementById(id);
      if (link) link.click();
    }
    // Escape takes away one thing at a time, the last one first.
    function back() {
      if (drag) {
        stopDrag();
        skipClick = true;
        return;
      }
      hideTip();
      if (!panel.hidden) dropKeeper();
      else if (openKey()) lineOf(openKey()).open = false;
      else if (kept !== null) {
        kept = null;
        forget();
      }
    }
    function forget() {
      tell(null);
      var line = document.getElementById("store-moment");
      if (!line) return;
      line.querySelector("[data-at]").textContent = "Point at the picture";
      line.querySelector("[data-words]").textContent =
        "to read a moment. Click to keep it.";
      line.querySelector("a").hidden = true;
    }
    document.addEventListener(
      "keydown",
      function (event) {
        // An open menu takes the key first (monitoring.js).
        if (event.key === "Escape" && !document.querySelector(".mn[open]"))
          back();
      },
      true,
    );
    document.addEventListener("keydown", function (event) {
      if (
        event.defaultPrevented ||
        event.metaKey ||
        event.ctrlKey ||
        event.altKey ||
        document.querySelector(".mn[open]") ||
        event.target.closest('input, select, textarea, [role="separator"]')
      )
        return;
      var done = true;
      if (event.key === "+" || event.key === "=") press("store-zoom-in");
      else if (event.key === "-") press("store-zoom-out");
      else if (event.key === "0") press("store-reset");
      else if (event.key === "ArrowLeft") pan(-1);
      else if (event.key === "ArrowRight") pan(1);
      else if (event.key === "j") step(1);
      else if (event.key === "k") step(-1);
      // Without an open row the arrows scroll the page.
      else if (event.key === "ArrowDown" && openKey()) step(1);
      else if (event.key === "ArrowUp" && openKey()) step(-1);
      else done = false;
      if (done) event.preventDefault();
    });

    // --- The first drawing, and each one after the page was read again ------------------------

    // The row with the focus, which goes to the same row of the new list.
    var focused = null;
    document.addEventListener("focusin", function (event) {
      var line = event.target.closest(".sv-line");
      focused = line ? line.id : null;
    });

    function dress() {
      find();
      placeSigns();
      nameOpen();
      markKeeper(here().searchParams.get("keeper"));
      if (!data) return;
      if (kept !== null && kept >= data.from && kept <= data.to) tell(kept);
      else kept = null;
    }
    document.addEventListener("rustvello:refreshed", function () {
      hideTip();
      dress();
      if (focused && document.activeElement === document.body) {
        var line = lineOf(focused);
        if (line) line.querySelector("summary").focus({ preventScroll: true });
      }
      var name = here().searchParams.get("keeper");
      // Never under the hands of the reader.
      if (name && !panel.hidden && !panel.contains(document.activeElement))
        showKeeper(name, true);
    });
    var planned = 0;
    function placeSoon() {
      if (planned) return;
      planned = global.requestAnimationFrame(function () {
        planned = 0;
        placeSigns();
      });
    }
    global.addEventListener("resize", placeSoon);
    document.addEventListener("rustvello:layout", placeSoon);
    if (document.fonts && document.fonts.ready)
      document.fonts.ready.then(placeSoon);

    if (global.location.hash.length > 1) {
      var named = lineOf(decodeURIComponent(global.location.hash.slice(1)));
      if (named && named.matches(".sv-line")) named.open = true;
    }
    dress();
    if (openKey()) lineOf(openKey()).scrollIntoView({ block: "nearest" });
    var first = here().searchParams.get("keeper");
    if (first) showKeeper(first, false);
  }

  if (document.readyState === "loading")
    document.addEventListener("DOMContentLoaded", start);
  else start();
})(window);
