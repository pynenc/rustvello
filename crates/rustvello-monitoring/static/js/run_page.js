// The page of one run: the family tree on request, and what a person unfolded
// stays open when the page refreshes.
(function () {
  "use strict";

  var tree = document.getElementById("family-tree");

  async function loadTree() {
    var place = tree.querySelector(".tree");
    if (!tree.open || tree.dataset.loaded) return;
    tree.dataset.loaded = "1";
    try {
      var response = await fetch(tree.dataset.src);
      if (!response.ok) throw new Error("status " + response.status);
      place.innerHTML = await response.text();
    } catch (error) {
      // The link to the drawing is still there, and opening it again tries again.
      delete tree.dataset.loaded;
    }
  }

  function nodeOf(event) {
    return event.target.closest && event.target.closest(".ft-node");
  }

  function mark(node) {
    var group = tree.querySelector("#ft-group");
    if (!group) return;
    group.classList.toggle("ft-hover", Boolean(node));
    group.querySelectorAll(".ft-related").forEach(function (item) {
      item.classList.remove("ft-related");
    });
    if (!node) return;
    var id = node.dataset.invId;
    var related = new Set([id]);
    group.querySelectorAll(".ft-edge").forEach(function (edge) {
      if (edge.dataset.parentId !== id && edge.dataset.childId !== id) return;
      edge.classList.add("ft-related");
      related.add(edge.dataset.parentId);
      related.add(edge.dataset.childId);
    });
    group.querySelectorAll(".ft-node").forEach(function (item) {
      if (related.has(item.dataset.invId)) item.classList.add("ft-related");
    });
  }

  if (tree) {
    tree.addEventListener("toggle", loadTree);
    tree.addEventListener("mouseover", function (event) {
      mark(nodeOf(event));
    });
    tree.addEventListener("mouseleave", function () {
      mark(null);
    });
    tree.addEventListener("click", function (event) {
      var node = nodeOf(event);
      if (!node || !node.dataset.invId) return;
      event.preventDefault();
      window.location.href =
        "/invocations/" + encodeURIComponent(node.dataset.invId);
    });
    document.addEventListener("click", function (event) {
      var link =
        event.target.closest && event.target.closest('a[href="#family-tree"]');
      if (link) tree.open = true;
    });
  }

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
