// "Task occupancy": the cursor with its tip, the legend, the statuses to count.
// The server draws the chart (src/histogram/panel.rs); this file draws it again
// only when a task is hidden.
//
// Shares its time with the timeline through the event `rustvello:time` on the
// document: { ms: number or null, source: "histogram" or "timeline" }.
(function (global) {
  "use strict";

  var tip = null;

  function all(place, selector) {
    return Array.from(place.querySelectorAll(selector));
  }

  function element(name, className, text) {
    var node = document.createElement(name);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
  }

  function read(panel) {
    var script = document.getElementById(panel.dataset.histogramData || "");
    if (!script) return null;
    try {
      return JSON.parse(script.textContent);
    } catch (_) {
      return null;
    }
  }

  // --- The cursor ----------------------------------------------------------

  /** The column at `ms`, or null outside of the chart. */
  function columnAt(data, ms) {
    if (ms === null || !(ms >= data.start && ms <= data.end)) return null;
    var index = Math.floor((ms - data.start) / data.size);
    return Math.min(data.labels.length - 1, Math.max(0, index));
  }

  function showCursor(chart, ms) {
    var column = columnAt(chart.data, ms);
    chart.cursor.hidden = column === null;
    if (column === null) return;
    var whole = chart.data.end - chart.data.start;
    chart.cursor.style.left = ((ms - chart.data.start) / whole) * 100 + "%";
  }

  /** Here, in the charts beside this one, and in the timeline above. */
  function pointAt(chart, ms) {
    if (chart.data.relative) {
      all(document, "[data-histogram-relative]").forEach(function (panel) {
        if (panel.histogramChart) showCursor(panel.histogramChart, ms);
      });
      return;
    }
    showCursor(chart, ms);
    document.dispatchEvent(
      new CustomEvent("rustvello:time", {
        detail: { ms: ms, source: "histogram" },
      }),
    );
  }

  // --- The tip -------------------------------------------------------------

  function row(place, sign, name, count) {
    var line = element("div", "hg-tip-row");
    line.append(sign, element("span", "", name), element("b", "n", count));
    place.append(line);
  }

  function lineSign(className) {
    var space = "http://www.w3.org/2000/svg";
    var svg = document.createElementNS(space, "svg");
    var path = document.createElementNS(space, "path");
    svg.setAttribute("viewBox", "0 0 20 4");
    path.setAttribute("class", "histogram-worker-line " + className);
    path.setAttribute("d", "M0 2H20");
    svg.append(path);
    return svg;
  }

  /** The shown tasks of a column with at least one run, the most runs first. */
  function tasksAt(chart, column) {
    return chart.data.tasks
      .filter(function (task) {
        return !chart.hidden.has(task.id) && task.counts[column] > 0;
      })
      .sort(function (a, b) {
        return b.counts[column] - a.counts[column];
      });
  }

  function total(tasks, column) {
    return tasks.reduce(function (sum, task) {
      return sum + task.counts[column];
    }, 0);
  }

  function fillTip(chart, column) {
    var data = chart.data;
    if (!tip) {
      tip = element("div", "hg-tip");
      tip.setAttribute("aria-hidden", "true");
    }
    if (!tip.isConnected) document.body.append(tip);
    tip.textContent = "";
    tip.append(element("div", "hg-tip-time n", data.labels[column]));
    var tasks = tasksAt(chart, column);
    row(tip, element("i"), "Runs", total(tasks, column));
    data.slots.forEach(function (slots) {
      row(tip, lineSign(slots.class), slots.name, slots.counts[column]);
    });
    if (tasks.length) tip.append(element("hr"));
    tasks.forEach(function (task) {
      row(tip, element("i", task.class), task.name, task.counts[column]);
    });
    if (data.click && chart.links.has(column))
      tip.append(element("div", "hg-tip-help", data.click));
  }

  function placeTip(x, y) {
    var width = tip.offsetWidth;
    var left = x + 14;
    if (left + width > global.innerWidth - 8) left = x - 14 - width;
    var lowest = global.innerHeight - tip.offsetHeight - 8;
    tip.style.left = Math.max(8, left) + "px";
    tip.style.top = Math.max(8, Math.min(y + 14, lowest)) + "px";
  }

  function leave(chart) {
    chart.column = null;
    if (tip) tip.remove();
    pointAt(chart, null);
  }

  /** Shows column and tip for a time; `x` and `y` are places in the window. */
  function enter(chart, ms, x, y) {
    var column = columnAt(chart.data, ms);
    if (column === null) return;
    if (column !== chart.column || !tip || !tip.isConnected) {
      chart.column = column;
      fillTip(chart, column);
    }
    placeTip(x, y);
    pointAt(chart, ms);
  }

  // --- Keys: the chart is one stop, the arrows move through the columns ----

  function describe(chart, column) {
    var plot = chart.plot;
    var shown = tasksAt(chart, column);
    var words = [chart.data.labels[column], "runs " + total(shown, column)];
    shown.concat(chart.data.slots).forEach(function (series) {
      words.push(series.name + " " + series.counts[column]);
    });
    plot.setAttribute("aria-valuenow", String(column));
    plot.setAttribute("aria-valuetext", words.join(", "));
  }

  function toColumn(chart, column) {
    var data = chart.data;
    var next = Math.min(data.labels.length - 1, Math.max(0, column));
    var ms = Math.min(data.end, data.start + (next + 0.5) * data.size);
    var box = chart.plot.getBoundingClientRect();
    var part = (ms - data.start) / (data.end - data.start);
    enter(chart, ms, box.left + part * box.width, box.top);
    describe(chart, next);
  }

  function onKey(chart, event) {
    var last = chart.data.labels.length - 1;
    var now = chart.column;
    var moves = {
      ArrowLeft: now === null ? last : now - 1,
      ArrowRight: now === null ? 0 : now + 1,
      Home: 0,
      End: last,
    };
    if (Object.prototype.hasOwnProperty.call(moves, event.key)) {
      event.preventDefault();
      toColumn(chart, moves[event.key]);
    } else if (event.key === "Enter" && now !== null && chart.links.has(now)) {
      chart.links.get(now).click();
    } else if (event.key === "Escape") {
      leave(chart);
    }
  }

  // --- The legend ----------------------------------------------------------

  /** Stacks the shown tasks from the baseline up, as src/histogram/panel.rs does. */
  function stack(chart) {
    var data = chart.data;
    var below = data.labels.map(function () {
      return 0;
    });
    var x = function (index) {
      var part = (index * data.size) / (data.end - data.start);
      return (Math.min(1, part) * data.width).toFixed(2);
    };
    var y = function (count) {
      return (data.height - (count / data.top) * data.height).toFixed(2);
    };
    data.tasks
      .slice()
      .sort(function (a, b) {
        return a.colour - b.colour;
      })
      .forEach(function (task) {
        var path = "";
        if (!chart.hidden.has(task.id))
          task.counts.forEach(function (count, index) {
            if (!count) return;
            var bottom = y(below[index]);
            below[index] += count;
            path +=
              "M" +
              x(index) +
              " " +
              bottom +
              "V" +
              y(below[index]) +
              "H" +
              x(index + 1) +
              "V" +
              bottom +
              "Z";
          });
        chart.marks.forEach(function (mark) {
          if (mark.dataset.taskId === task.id) mark.setAttribute("d", path);
        });
      });
  }

  /** The marks in the drawing that a part of the legend stands for. */
  function marksOf(chart, key) {
    return chart.marks.filter(function (mark) {
      return key.dataset.histogramTaskId !== undefined
        ? mark.dataset.taskId === key.dataset.histogramTaskId
        : key.dataset.histogramSlots !== undefined &&
            mark.dataset.runtime === key.dataset.histogramSlots;
    });
  }

  function stress(chart, key) {
    var marks =
      key && key.getAttribute("aria-pressed") === "true"
        ? marksOf(chart, key)
        : [];
    chart.panel.classList.toggle("hg-fade", marks.length > 0);
    chart.marks.forEach(function (mark) {
      mark.classList.toggle("hg-on", marks.includes(mark));
    });
  }

  function toggle(chart, key) {
    var show = key.getAttribute("aria-pressed") !== "true";
    key.setAttribute("aria-pressed", String(show));
    if (key.dataset.histogramTaskId !== undefined) {
      if (show) chart.hidden.delete(key.dataset.histogramTaskId);
      else chart.hidden.add(key.dataset.histogramTaskId);
      stack(chart);
    } else {
      marksOf(chart, key).forEach(function (mark) {
        mark.style.display = show ? "" : "none";
      });
    }
    stress(chart, show ? key : null);
  }

  function openRest(panel, button) {
    var open = button.getAttribute("aria-expanded") !== "true";
    button.setAttribute("aria-expanded", String(open));
    button.textContent = open ? "fewer" : button.dataset.histogramMore;
    all(panel, "[data-histogram-rest]").forEach(function (part) {
      part.hidden = !open;
    });
  }

  // --- The statuses to count: the page is read again -----------------------

  function chooseStatuses(panel) {
    var chosen = all(panel, ".histogram-status-toggle:checked")
      .map(function (input) {
        return input.value;
      })
      .join(",");
    var form =
      panel.dataset.histogramForm &&
      document.getElementById(panel.dataset.histogramForm);
    if (form) {
      var field = form.querySelector('input[name="histogram_status"]');
      if (!field) {
        field = element("input");
        field.type = "hidden";
        field.name = "histogram_status";
        form.append(field);
      }
      field.value = chosen;
      form.requestSubmit();
      return;
    }
    var url = new URL(global.location.href);
    url.searchParams.set("histogram_status", chosen);
    global.location.assign(url.toString());
  }

  // --- One panel -----------------------------------------------------------

  function bindChart(panel, data) {
    var plot = panel.querySelector(".hg-plot");
    var chart = {
      panel: panel,
      plot: plot,
      data: data,
      cursor: plot.querySelector(".hg-cursor"),
      marks: all(plot, "path[data-task-id], path[data-runtime]"),
      links: new Map(),
      hidden: new Set(),
      column: null,
    };
    all(plot, "[data-bucket-index]").forEach(function (link) {
      chart.links.set(Number(link.dataset.bucketIndex), link);
    });
    panel.histogramChart = chart;

    plot.setAttribute("role", "slider");
    plot.setAttribute("aria-label", "Time in the task occupancy chart");
    plot.setAttribute("aria-valuemin", "0");
    plot.setAttribute("aria-valuemax", String(data.labels.length - 1));
    describe(chart, 0);

    plot.addEventListener("pointermove", function (event) {
      var box = plot.getBoundingClientRect();
      if (!box.width) return;
      var part = (event.clientX - box.left) / box.width;
      part = Math.min(1, Math.max(0, part));
      var ms = data.start + part * (data.end - data.start);
      enter(chart, ms, event.clientX, event.clientY);
    });
    plot.addEventListener("pointerleave", function () {
      leave(chart);
    });
    plot.addEventListener("blur", function () {
      leave(chart);
    });
    plot.addEventListener("keydown", function (event) {
      onKey(chart, event);
    });

    var legend = panel.querySelector(".hg-legend");
    ["pointerover", "focusin"].forEach(function (name) {
      legend.addEventListener(name, function (event) {
        stress(chart, event.target.closest(".hg-key"));
      });
    });
    ["pointerleave", "focusout"].forEach(function (name) {
      legend.addEventListener(name, function () {
        stress(chart, null);
      });
    });
    legend.addEventListener("click", function (event) {
      var more = event.target.closest("[data-histogram-more]");
      var key = event.target.closest("button.hg-key");
      if (more) openRest(panel, more);
      else if (key) toggle(chart, key);
    });
  }

  function bind(panel) {
    if (panel.dataset.histogramBound) return;
    panel.dataset.histogramBound = "1";
    panel.addEventListener("change", function (event) {
      if (event.target.closest(".histogram-status-toggle"))
        chooseStatuses(panel);
    });
    var data = panel.querySelector(".hg-plot") && read(panel);
    if (data) bindChart(panel, data);
  }

  function bindAll() {
    // The chart under an open tip may be gone.
    if (tip) tip.remove();
    all(document, "[data-histogram-panel]").forEach(bind);
  }

  function start() {
    bindAll();
    document.addEventListener("rustvello:refreshed", bindAll);
    document.addEventListener("rustvello:time", function (event) {
      var detail = event.detail || {};
      if (detail.source === "histogram") return;
      var ms = Number.isFinite(detail.ms) ? detail.ms : null;
      all(document, "[data-histogram-panel]").forEach(function (panel) {
        var chart = panel.histogramChart;
        if (chart && !chart.data.relative) showCursor(chart, ms);
      });
    });
  }

  if (document.readyState === "loading")
    document.addEventListener("DOMContentLoaded", start);
  else start();
})(window);
