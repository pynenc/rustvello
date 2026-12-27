from __future__ import annotations

import datetime
import sys
import tomllib
from pathlib import Path
from typing import Any

# -- Project information -----------------------------------------------------
project = "rustvello"
author = "Luis Diaz"
# The workspace version, so the docs always announce the release they describe.
_cargo = Path(__file__).resolve().parent.parent / "Cargo.toml"
version = tomllib.loads(_cargo.read_text())["workspace"]["package"]["version"]
release = version
current_year = datetime.datetime.now(datetime.timezone.utc).year
copyright = f"{current_year}, {author}"

# -- General configuration ---------------------------------------------------
extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.extlinks",
    "sphinx.ext.intersphinx",
    "sphinx.ext.napoleon",
    "sphinx.ext.todo",
    "myst_parser",
    "sphinx_copybutton",
    "sphinx_design",
    "sphinx_inline_tabs",
    "sphinxcontrib.mermaid",
]

# -- Python API page ---------------------------------------------------------
# Read from the Python sources; the compiled module is replaced by a stand-in,
# so building the docs never builds the extension.
sys.path.insert(0, str(_cargo.parent / "py-rustvello"))
autodoc_mock_imports = ["rustvello.rustvello"]
autodoc_member_order = "bysource"
autodoc_typehints = "description"
autodoc_typehints_description_target = "documented"
autodoc_preserve_defaults = True

# -- Options for extlinks ----------------------------------------------------
extlinks = {
    "crate": ("https://crates.io/crates/%s", "%s"),
    "docsrs": ("https://docs.rs/%s", "%s"),
    "pypi": ("https://pypi.org/project/%s/", "%s"),
}

templates_path = ["_templates"]
exclude_patterns = ["_build", "Thumbs.db", ".DS_Store"]

# -- Intersphinx configuration -----------------------------------------------
intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
    "pynenc": ("https://docs.pynenc.org/en/stable", None),
    "pynenc-redis": ("https://pynenc-redis.readthedocs.io/en/stable/", None),
    "pynenc-mongo": ("https://pynenc-mongo.readthedocs.io/en/stable/", None),
    "pynenc-rabbitmq": ("https://pynenc-rabbitmq.readthedocs.io/en/stable/", None),
}

# -- MyST settings ---------------------------------------------------
myst_enable_extensions = [
    "dollarmath",
    "amsmath",
    "deflist",
    "fieldlist",
    "html_admonition",
    "html_image",
    "colon_fence",
    "smartquotes",
    "replacements",
    "strikethrough",
    "substitution",
    "tasklist",
    "attrs_inline",
    "attrs_block",
]
myst_heading_anchors = 3
myst_footnote_transition = True
myst_dmath_double_inline = True
myst_enable_checkboxes = True
myst_substitutions = {
    "version": version,
}

# -- Options for HTML output -------------------------------------------------
html_theme = "furo"
html_title = "rustvello"
html_logo = "_static/logo.png"
html_favicon = "_static/favicon.ico"

language = "en"
html_static_path = ["_static"]
# Served at the documentation root: https://rustvello.readthedocs.io/en/latest/llms.txt
html_extra_path = ["../llms.txt"]
html_css_files = ["custom.css"]
html_js_files = ["logo-animations.js", "lightbox.js"]
html_theme_options: dict[str, Any] = {
    "light_css_variables": {
        "color-brand-primary": "#c04020",
        "color-brand-content": "#d05030",
        "color-admonition-title--note": "#d05030",
        "color-admonition-title-background--note": "#d050301a",
        "color-background-primary": "#faf8f6",
        "color-background-secondary": "#f2ece6",
        "color-foreground-primary": "#2c1a14",
        "color-foreground-secondary": "#6b5147",
        "color-foreground-muted": "#a89288",
        "color-background-border": "#e0d6d0",
    },
    "dark_css_variables": {
        "color-brand-primary": "#e07050",
        "color-brand-content": "#e08060",
        "color-admonition-title--note": "#e07050",
        "color-admonition-title-background--note": "#e070501a",
        "color-background-primary": "#1e1210",
        "color-background-secondary": "#2a1a16",
    },
    "navigation_with_keys": True,
    "footer_icons": [
        {
            "name": "GitHub",
            "url": "https://github.com/pynenc/rustvello",
            "html": """
                <svg stroke="currentColor" fill="currentColor" stroke-width="0" viewBox="0 0 16 16">
                    <path fill-rule="evenodd" d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0 0 16 8c0-4.42-3.58-8-8-8z"></path>
                </svg>
            """,
            "class": "",
        },
    ],
    "source_repository": "https://github.com/pynenc/rustvello/",
    "source_branch": "main",
    "source_directory": "docs/",
    "announcement": f"<b>{version}</b> is now available. See the <a href='changelog.html'>Changelog</a> for details.",
}
