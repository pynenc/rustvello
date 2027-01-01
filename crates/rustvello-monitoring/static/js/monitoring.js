(function (global) {
  "use strict";

  function apply(url, values) {
    Object.keys(values || {}).forEach(function (key) {
      var value = values[key];
      if (value === null || value === undefined || value === "") {
        url.searchParams.delete(key);
      } else {
        url.searchParams.set(key, String(value));
      }
    });
    return url.pathname + (url.search ? url.search : "");
  }

  function timeline(values) {
    return apply(
      new URL("/invocations/timeline", global.location.origin),
      values,
    );
  }

  function timelineFromCurrent(values) {
    var url = new URL(global.location.href);
    url.pathname = "/invocations/timeline";
    url.hash = "";
    return apply(url, values);
  }

  function fitWindow(startMs, endMs, targetFill) {
    var fill = Math.min(1, Math.max(0.1, targetFill || 0.82));
    var actualSpan = Math.max(0, endMs - startMs);
    var selectionSpan = Math.max(actualSpan, 10);
    var center = actualSpan > 0 ? startMs + actualSpan / 2 : startMs;
    var viewportSpan = selectionSpan / fill;
    return {
      start: new Date(center - viewportSpan / 2),
      end: new Date(center + viewportSpan / 2),
    };
  }

  global.RustvelloMonitoringLinks = {
    fitWindow: fitWindow,
    timeline: timeline,
    timelineFromCurrent: timelineFromCurrent,
  };

  var workflowRequest;
  var workflowUrl;
  var workflowColumns = "2";
  var workflowLegends = true;

  function workflowLayout(page) {
    page.querySelector(".workflow-comparison-grid").dataset.columns =
      workflowColumns;
    page.classList.toggle("workflow-hide-legends", !workflowLegends);
    page.querySelector("[data-workflow-legends]").checked = workflowLegends;
    page.querySelectorAll("[data-workflow-columns]").forEach(function (button) {
      var active = button.dataset.workflowColumns === workflowColumns;
      button.classList.toggle("active", active);
      button.setAttribute("aria-pressed", String(active));
    });
  }

  async function loadWorkflow(url, push) {
    var page = document.querySelector("[data-workflow-comparison]");
    if (!page) return;
    if (workflowRequest) workflowRequest.abort();
    var request = new AbortController();
    var focusedRun = document.activeElement.dataset.workflowId;
    workflowRequest = request;
    workflowUrl = url;
    page.setAttribute("aria-busy", "true");
    try {
      var response = await fetch(url, { signal: request.signal });
      if (!response.ok)
        throw new Error("Unable to load runs (" + response.status + ").");
      var html = new DOMParser().parseFromString(
        await response.text(),
        "text/html",
      );
      if (request.signal.aborted) return;
      var replacement = html.querySelector("[data-workflow-comparison]");
      if (!replacement) throw new Error("Workflow response is incomplete.");
      page.replaceWith(replacement);
      workflowLayout(replacement);
      if (focusedRun) {
        var focusedRow = Array.from(
          replacement.querySelectorAll("[data-workflow-id]"),
        ).find(function (row) {
          return row.dataset.workflowId === focusedRun;
        });
        if (focusedRow) focusedRow.focus({ preventScroll: true });
      }
      if (push !== false) history.pushState(null, "", url);
      workflowUrl = null;
      document.dispatchEvent(new Event("rustvello:refreshed"));
    } catch (error) {
      if (error.name !== "AbortError") {
        page.querySelector("[data-workflow-error]").textContent = error.message;
        workflowUrl = null;
      }
    } finally {
      if (workflowRequest === request) page.removeAttribute("aria-busy");
    }
  }

  function workflowSelection(page, id, clear) {
    var url = new URL(workflowUrl || global.location.href);
    var raw = workflowUrl
      ? url.searchParams.get("histogram_workflow")
      : page.querySelector("#workflow-selection-input").value;
    var selected = new Set((raw || "").split(",").filter(Boolean));
    if (clear) selected.clear();
    else if (selected.has(id)) selected.delete(id);
    else if (selected.size < 10) selected.add(id);
    else {
      page.querySelector("[data-workflow-error]").textContent =
        "Select up to 10 runs.";
      return;
    }
    url.searchParams.set("histogram_workflow", Array.from(selected).join(","));
    page.querySelector("#workflow-selection-input").value =
      Array.from(selected).join(",");
    page.querySelectorAll("[data-workflow-id]").forEach(function (row) {
      var active = selected.has(row.dataset.workflowId);
      row.classList.toggle("table-primary", active);
      row.setAttribute("aria-selected", String(active));
    });
    loadWorkflow(url);
  }

  document.addEventListener("click", function (event) {
    var page = event.target.closest("[data-workflow-comparison]");
    if (!page) return;
    var columns = event.target.closest("[data-workflow-columns]");
    if (columns) {
      workflowColumns = columns.dataset.workflowColumns;
      workflowLayout(page);
      return;
    }
    if (event.target.closest("[data-workflow-clear]")) {
      workflowSelection(page, null, true);
      return;
    }
    if (event.target.closest("[data-workflow-refresh]")) {
      loadWorkflow(new URL(global.location.href));
      return;
    }
    var remove = event.target.closest("[data-workflow-remove]");
    if (remove) {
      workflowSelection(page, remove.dataset.workflowRemove);
      return;
    }
    var row = event.target.closest("[data-workflow-id]");
    if (row && !event.target.closest("a,button,input")) {
      workflowSelection(page, row.dataset.workflowId);
      return;
    }
    var link = event.target.closest(".pagination a");
    if (
      link &&
      !event.ctrlKey &&
      !event.metaKey &&
      !event.shiftKey &&
      !event.altKey
    ) {
      event.preventDefault();
      var destination = new URL(link.href);
      destination.searchParams.set(
        "histogram_workflow",
        page.querySelector("#workflow-selection-input").value,
      );
      destination.searchParams.set(
        "histogram_status",
        page.querySelector('input[name="histogram_status"]').value,
      );
      loadWorkflow(destination);
    }
  });
  document.addEventListener("keydown", function (event) {
    if (
      (event.key === "Enter" || event.key === " ") &&
      event.target.matches("[data-workflow-id]")
    ) {
      event.preventDefault();
      workflowSelection(
        event.target.closest("[data-workflow-comparison]"),
        event.target.dataset.workflowId,
      );
    }
  });
  document.addEventListener("change", function (event) {
    var page = event.target.closest("[data-workflow-comparison]");
    if (!page) return;
    if (event.target.matches("[data-workflow-legends]")) {
      workflowLegends = event.target.checked;
      workflowLayout(page);
    }
    if (event.target.matches("[data-workflow-page-size]")) {
      var url = new URL(global.location.href);
      url.searchParams.set("limit", event.target.value);
      url.searchParams.delete("after");
      url.searchParams.set(
        "histogram_workflow",
        page.querySelector("#workflow-selection-input").value,
      );
      loadWorkflow(url);
    }
  });
  document.addEventListener("submit", function (event) {
    if (event.target.id !== "workflow-selection-form") return;
    event.preventDefault();
    var url = new URL(workflowUrl || global.location.href);
    new FormData(event.target).forEach(function (value, key) {
      url.searchParams.set(key, value);
    });
    loadWorkflow(url);
  });
  global.addEventListener("popstate", function () {
    if (document.querySelector("[data-workflow-comparison]"))
      loadWorkflow(new URL(global.location.href), false);
  });

  // --- Time range, small menus, rows, copy ---------------------------------

  var RANGE_KEYS = ["time_range", "start_date", "end_date"];

  function rangeOf(url) {
    var found = {};
    RANGE_KEYS.forEach(function (key) {
      var value = url.searchParams.get(key);
      if (value) found[key] = value;
    });
    return found;
  }

  // The range follows a person to the next page: menu links carry it.
  function keepRange() {
    var here = new URL(global.location.href);
    var range = rangeOf(here);
    document.querySelectorAll("a[data-keeps-range]").forEach(function (link) {
      var url = new URL(link.href);
      RANGE_KEYS.forEach(function (key) {
        url.searchParams.delete(key);
      });
      link.href = apply(url, range);
    });
    // A choice in the range menu keeps the other parameters of the page.
    document.querySelectorAll("a[data-range-value]").forEach(function (link) {
      var url = new URL(here);
      url.searchParams.delete("start_date");
      url.searchParams.delete("end_date");
      url.searchParams.delete("page");
      link.href = apply(url, { time_range: link.dataset.rangeValue });
    });
  }
  document.addEventListener("DOMContentLoaded", keepRange);

  document.addEventListener("submit", function (event) {
    if (!event.target.matches("[data-range-form]")) return;
    event.preventDefault();
    var url = new URL(global.location.href);
    url.searchParams.delete("page");
    var values = {};
    new FormData(event.target).forEach(function (value, key) {
      values[key] = value;
    });
    global.location.href = apply(url, values);
  });

  // A small menu closes with a click elsewhere and with Escape.
  document.addEventListener("click", function (event) {
    document.querySelectorAll("details.mn[open]").forEach(function (menu) {
      if (!menu.contains(event.target)) menu.open = false;
    });
    var copy = event.target.closest("[data-copy]");
    if (copy) {
      event.preventDefault();
      event.stopPropagation();
      if (navigator.clipboard) navigator.clipboard.writeText(copy.dataset.copy);
      var before = copy.textContent;
      copy.textContent = "copied";
      global.setTimeout(function () {
        copy.textContent = before;
      }, 900);
      return;
    }
    // A whole row is the link of its first link.
    var row = event.target.closest("tr[data-href]");
    if (row && !event.target.closest("a,button,input,summary")) {
      if (event.metaKey || event.ctrlKey) global.open(row.dataset.href);
      else global.location.href = row.dataset.href;
    }
  });
  document.addEventListener("keydown", function (event) {
    if (event.key !== "Escape") return;
    document.querySelectorAll("details.mn[open]").forEach(function (menu) {
      menu.open = false;
      menu.querySelector("summary").focus();
    });
  });

  // The menu at the left: signs with words, or signs only.
  document.addEventListener("click", function (event) {
    if (!event.target.closest("[data-fold-menu]")) return;
    var small = document.documentElement.classList.toggle("small-menu");
    try {
      global.localStorage.setItem("rustvello-menu", small ? "small" : "wide");
    } catch (_) {
      // Without storage the choice lasts for this page.
    }
    document.dispatchEvent(new Event("rustvello:layout"));
  });

  // A browser shows one app at a time: when one tab goes to another app, the others
  // follow.
  var APP_KEY = "rustvello-app";
  document.addEventListener("DOMContentLoaded", function () {
    try {
      global.localStorage.setItem(APP_KEY, document.body.dataset.app);
    } catch (_) {
      // Without storage a tab follows with its next refresh.
    }
  });
  global.addEventListener("storage", function (event) {
    if (event.key === APP_KEY && event.newValue !== document.body.dataset.app)
      global.location.reload();
  });

  // <div id="…" data-refresh="5"> is read again from the same address every N
  // seconds while the page is in sight and no menu is open.
  function refresh(part) {
    var seconds = Number(part.dataset.refresh) || 5;
    global.setTimeout(async function () {
      var current = document.getElementById(part.id);
      if (!current || !current.dataset.refresh) return;
      if (document.hidden || document.querySelector("details.mn[open]")) {
        refresh(current);
        return;
      }
      try {
        var response = await fetch(global.location.href);
        if (!response.ok) throw new Error("status " + response.status);
        var html = new DOMParser().parseFromString(
          await response.text(),
          "text/html",
        );
        // Never a part of one app, with its buttons, in the page of another one.
        if (html.body.dataset.app !== document.body.dataset.app) {
          global.location.reload();
          return;
        }
        var next = html.getElementById(part.id);
        if (next) current.replaceWith(next);
        // The menu shows the risk of the store as it is now.
        var store = document.querySelector("[data-menu-store]");
        var newer = html.querySelector("[data-menu-store]");
        if (store && newer) store.replaceWith(newer);
        document.body.classList.remove("stale");
        keepRange();
        document.dispatchEvent(new Event("rustvello:refreshed"));
      } catch (error) {
        // An old answer never looks like a new one.
        document.body.classList.add("stale");
      }
      var again = document.getElementById(part.id);
      if (again) refresh(again);
    }, seconds * 1000);
  }
  document.addEventListener("DOMContentLoaded", function () {
    document.querySelectorAll("[data-refresh][id]").forEach(refresh);
  });
})(window);
