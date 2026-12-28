// The list of runs: a row opens in the column at the right, waiting lines open in
// place, and the list reads itself again while no run is open. Without this script
// every link still works, with a full page each time.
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

  function openId() {
    return here().searchParams.get("open");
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

  function say(place, id, words) {
    var text = document.createElement("p");
    text.className = "rl-none q";
    text.textContent = words + " ";
    var link = document.createElement("a");
    link.href = "/invocations/" + encodeURIComponent(id);
    link.textContent = "Open full page";
    text.appendChild(link);
    place.replaceChildren(text);
  }

  // Fills the column. The address is the business of the caller.
  async function show(id) {
    var place = panel();
    var number = ++asked;
    mark(id);
    if (place.hidden) {
      say(place, id, "Reading the run.");
      place.hidden = false;
    }
    place.setAttribute("aria-busy", "true");
    var url = here();
    url.searchParams.delete("open");
    try {
      var response = await fetch(
        "/invocations/" + encodeURIComponent(id) + "/panel" + url.search,
      );
      // A run that does not exist has a column that says so.
      if (!response.ok && response.status !== 404)
        throw new Error("status " + response.status);
      var html = await response.text();
      if (number !== asked) return;
      place.innerHTML = html;
      place.scrollTop = 0;
    } catch (error) {
      if (number !== asked) return;
      say(place, id, "The monitor did not answer.");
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

  function open(id) {
    var url = here();
    var before = url.searchParams.get("open");
    if (before === id) return;
    url.searchParams.set("open", id);
    // One step back closes the column, however many runs were looked at.
    if (before) window.history.replaceState(null, "", url);
    else window.history.pushState(null, "", url);
    show(id);
  }

  function close() {
    var id = openId();
    if (!id) return;
    var url = here();
    url.searchParams.delete("open");
    window.history.replaceState(null, "", url);
    hide();
    focusRow(rowOf(id));
    readAgain();
  }

  function step(by) {
    var all = rows();
    var at = all.findIndex(function (row) {
      return row.dataset.open === openId();
    });
    var next = all[at < 0 ? 0 : at + by];
    if (!next) return;
    open(next.dataset.open);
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
      openId() !== null ||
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
    var id = openId();
    if (id) url.searchParams.set("open", id);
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
    open(row.dataset.open);
    focusRow(row);
  });

  document.addEventListener(
    "keydown",
    function (event) {
      if (!openId() || event.metaKey || event.ctrlKey || event.altKey) return;
      if (event.target.closest("input, select, textarea")) return;
      if (event.key === "Escape") {
        // An open menu closes first.
        if (!document.querySelector("details.mn[open]")) close();
      } else if (event.key === "ArrowDown" || event.key === "ArrowUp") {
        event.preventDefault();
        step(event.key === "ArrowDown" ? 1 : -1);
      }
    },
    true,
  );

  window.addEventListener("popstate", function () {
    var id = openId();
    if (id) {
      show(id);
    } else {
      hide();
      readAgain();
    }
  });

  document.addEventListener("DOMContentLoaded", function () {
    if (list()) plan();
  });
})();
