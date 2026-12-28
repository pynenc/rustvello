// The list of runs: a row opens in the panel, waiting lines open in place, and the list
// reads itself again while nothing is open. Without this script every link still works,
// with a full page each time. panel.js has the size, the place and the tree of the panel.
(function () {
  "use strict";

  var asked = 0;
  var timer = null;

  function panel() {
    return document.getElementById("run-panel");
  }

  function list() {
    return document.getElementById("runs-list");
  }

  function here() {
    return new URL(window.location.href);
  }

  // The address names what is open: `open` is a run, `event` an event.
  function openThing() {
    var given = here().searchParams;
    if (given.get("open")) return { kind: "run", id: given.get("open") };
    if (given.get("event")) return { kind: "event", id: given.get("event") };
    return null;
  }

  function openId() {
    var thing = openThing();
    return thing && thing.kind === "run" ? thing.id : null;
  }

  function name(url, thing) {
    url.searchParams.delete("open");
    url.searchParams.delete("event");
    if (thing)
      url.searchParams.set(thing.kind === "run" ? "open" : "event", thing.id);
    return url;
  }

  function pageOf(thing) {
    return (
      (thing.kind === "run" ? "/invocations/" : "/events/") +
      encodeURIComponent(thing.id)
    );
  }

  function rows() {
    return Array.from(document.querySelectorAll("#runs-list tr[data-open]"));
  }

  function rowOf(id) {
    return rows().find(function (row) {
      return row.dataset.open === id;
    });
  }

  function mark(id) {
    rows().forEach(function (row) {
      row.classList.toggle("sel", row.dataset.open === id);
    });
  }

  function focusRow(row) {
    var link = row && row.querySelector("a");
    if (link) link.focus({ preventScroll: true });
  }

  function say(place, thing, words) {
    var text = document.createElement("p");
    text.className = "rl-none";
    text.textContent = words + " ";
    var link = document.createElement("a");
    link.href = pageOf(thing);
    link.dataset.full = "";
    link.textContent = "Open full page";
    text.appendChild(link);
    place.replaceChildren(text);
  }

  // Fills the panel. The address is the business of the caller.
  async function show(thing) {
    var place = panel();
    var number = ++asked;
    mark(thing.kind === "run" ? thing.id : null);
    if (place.hidden) {
      say(place, thing, "Reading the " + thing.kind + ".");
      place.hidden = false;
    }
    place.setAttribute("aria-busy", "true");
    place.setAttribute("aria-label", "The open " + thing.kind);
    var url = name(here(), null);
    try {
      var response = await fetch(pageOf(thing) + "/panel" + url.search);
      // A run that does not exist has a panel that says so.
      if (!response.ok && response.status !== 404)
        throw new Error("status " + response.status);
      var html = await response.text();
      if (number !== asked) return;
      place.innerHTML = html;
      document.dispatchEvent(
        new CustomEvent("rustvello:panel", {
          detail: { id: thing.id, kind: thing.kind },
        }),
      );
    } catch (error) {
      if (number !== asked) return;
      say(place, thing, "The monitor did not answer.");
    }
    place.removeAttribute("aria-busy");
  }

  function hide() {
    asked += 1;
    var place = panel();
    place.hidden = true;
    place.removeAttribute("aria-busy");
    place.replaceChildren();
    mark(null);
  }

  function open(kind, id) {
    var thing = { kind: kind, id: id };
    var before = openThing();
    if (before && before.kind === kind && before.id === id) return;
    var url = name(here(), thing);
    // One step back closes the panel, however many runs were looked at.
    if (before) window.history.replaceState(null, "", url);
    else window.history.pushState(null, "", url);
    show(thing);
  }

  function close() {
    if (!openThing()) return;
    var id = openId();
    window.history.replaceState(null, "", name(here(), null));
    hide();
    if (id) focusRow(rowOf(id));
    readAgain();
  }

  function step(by) {
    var all = rows();
    var at = all.findIndex(function (row) {
      return row.dataset.open === openId();
    });
    var next = all[at < 0 ? 0 : at + by];
    if (!next) return;
    open("run", next.dataset.open);
    focusRow(next);
    next.scrollIntoView({ block: "nearest" });
  }

  // Puts the head and the list of another answer in the place of the old ones.
  function swap(html) {
    var next = new DOMParser().parseFromString(html, "text/html");
    var newList = next.getElementById("runs-list");
    var newHead = next.getElementById("runs-head");
    if (!newList || !newHead) throw new Error("not the list of runs");
    var old = list();
    var focused = old.contains(document.activeElement)
      ? document.activeElement.closest("tr[data-open]")
      : null;
    var table = old.querySelector(".tw");
    var left = table ? table.scrollLeft : 0;
    old.replaceWith(newList);
    document.getElementById("runs-head").replaceWith(newHead);
    table = newList.querySelector(".tw");
    if (table) table.scrollLeft = left;
    mark(openId());
    if (focused) focusRow(rowOf(focused.dataset.open));
    document.dispatchEvent(new Event("rustvello:refreshed"));
  }

  async function read(url) {
    var response = await fetch(url);
    if (!response.ok) throw new Error("status " + response.status);
    return response.text();
  }

  function busy() {
    return (
      document.hidden ||
      openThing() !== null ||
      document.querySelector("details.mn[open]") !== null
    );
  }

  function plan() {
    window.clearTimeout(timer);
    var seconds = Number(list().dataset.live);
    if (seconds) timer = window.setTimeout(readAgain, seconds * 1000);
  }

  async function readAgain() {
    window.clearTimeout(timer);
    if (!list().dataset.live) return;
    if (!busy()) {
      var address = window.location.href;
      try {
        var html = await read(address);
        // The person did something else in the meantime: their view stays.
        if (!busy() && address === window.location.href) swap(html);
        document.body.classList.remove("stale");
      } catch (error) {
        // An old answer never looks like a new one.
        document.body.classList.add("stale");
      }
    }
    plan();
  }

  async function toggleGroup(link) {
    var url = new URL(link.href);
    name(url, openThing());
    try {
      var html = await read(url);
      window.history.replaceState(null, "", url);
      swap(html);
      var again = Array.from(document.querySelectorAll("a[data-group]")).find(
        function (other) {
          return other.closest("tr").rowIndex === Number(link.dataset.at);
        },
      );
      if (again) again.focus({ preventScroll: true });
    } catch (error) {
      window.location.href = url;
    }
  }

  document.addEventListener("click", function (event) {
    if (event.defaultPrevented || event.button !== 0) return;
    var other =
      event.metaKey || event.ctrlKey || event.shiftKey || event.altKey;
    if (event.target.closest("[data-close]")) {
      if (other) return;
      event.preventDefault();
      close();
      return;
    }
    var group = event.target.closest("a[data-group]");
    if (group) {
      if (other) return;
      event.preventDefault();
      group.dataset.at = group.closest("tr").rowIndex;
      toggleGroup(group);
      return;
    }
    if (!other && openInPanel(event)) return;
    var row = event.target.closest("#runs-list tr[data-open]");
    if (!row) return;
    var link = event.target.closest("a, button");
    if (other) {
      // The browser opens the link itself; the rest of the row does the same.
      if (!link && (event.metaKey || event.ctrlKey))
        window.open("/invocations/" + encodeURIComponent(row.dataset.open));
      return;
    }
    // Selecting a text to copy it is not a click on the row.
    if (!link && String(window.getSelection())) return;
    event.preventDefault();
    open("run", row.dataset.open);
    focusRow(row);
  });

  // A run or an event that the panel names opens in the panel; a button leaves the page.
  function openInPanel(event) {
    if (!event.target.closest("#run-panel")) return false;
    var node = event.target.closest(".ft-node");
    if (node && node.dataset.invId) {
      event.preventDefault();
      open("run", node.dataset.invId);
      return true;
    }
    var link = event.target.closest("a[href]");
    if (!link || link.matches(".bt, [data-full]")) return false;
    var parts = /^\/(invocations|events)\/([^/]+)$/.exec(
      new URL(link.href).pathname,
    );
    if (!parts || parts[2] === "timeline") return false;
    event.preventDefault();
    open(parts[1] === "events" ? "event" : "run", decodeURIComponent(parts[2]));
    return true;
  }

  document.addEventListener(
    "keydown",
    function (event) {
      if (!openThing() || event.metaKey || event.ctrlKey || event.altKey)
        return;
      // The handle of the panel and the drawing of the family use the arrows too.
      if (event.target.closest("input, select, textarea, [role=separator]"))
        return;
      if (event.key === "Escape") {
        // An open menu closes first.
        if (!document.querySelector("details.mn[open]")) close();
      } else if (event.key === "ArrowDown" || event.key === "ArrowUp") {
        // A part of the panel that scrolls keeps its arrows.
        if (event.target.closest("#run-panel [tabindex='0']")) return;
        event.preventDefault();
        step(event.key === "ArrowDown" ? 1 : -1);
      }
    },
    true,
  );

  window.addEventListener("popstate", function () {
    var thing = openThing();
    if (thing) {
      show(thing);
    } else {
      hide();
      readAgain();
    }
  });

  document.addEventListener("DOMContentLoaded", function () {
    if (!list()) return;
    plan();
    // The server fills the panel with a run; an event is read here.
    var thing = openThing();
    if (thing && thing.kind === "event") show(thing);
  });
})();
