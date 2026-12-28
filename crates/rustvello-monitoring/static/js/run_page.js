// The page of one run: what a person unfolded stays open when the page refreshes.
// The drawing of the family tree and its tools are in panel.js.
(function () {
  "use strict";

  // "… more, not shown here" of the family opens the drawing.
  document.addEventListener("click", function (event) {
    var link =
      event.target.closest && event.target.closest('a[href="#family-tree"]');
    var tree = document.getElementById("family-tree");
    if (link && tree) tree.open = true;
  });

  // toggle does not bubble, so it is caught on the way down.
  var unfolded = new Set();
  document.addEventListener(
    "toggle",
    function (event) {
      var part = event.target;
      if (!part.id || !part.closest("#run")) return;
      if (part.open) unfolded.add(part.id);
      else unfolded.delete(part.id);
    },
    true,
  );
  document.addEventListener("rustvello:refreshed", function () {
    unfolded.forEach(function (id) {
      var part = document.getElementById(id);
      if (part) part.open = true;
    });
  });
})();
