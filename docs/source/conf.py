# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

# Configuration file for the Sphinx documentation builder.
#
# For the full list of built-in configuration values, see the documentation:
# https://www.sphinx-doc.org/en/master/usage/configuration.html

import logging
import os
import re
import sys

import pytorch_sphinx_theme2
from sphinx.util.logging import getLogger as _sphinx_logger

# -- Project information -----------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#project-information

# Detect docs version from CI environment (set by doc_build workflow)
docs_version = os.getenv("DOCS_VERSION", "dev")

project = "Monarch"
copyright = "2025"
author = ""
version = docs_version
release = docs_version

# -- General configuration ---------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#general-configuration

extensions = [
    "sphinx_design",
    "sphinx_sitemap",
    "sphinxcontrib.mermaid",
    "pytorch_sphinx_theme2",
    "sphinxext.opengraph",
    "myst_parser",
    "sphinx_gallery.gen_gallery",
    "sphinx.ext.autodoc",
    "sphinx.ext.autosummary",
    "sphinx.ext.napoleon",
    "sphinx.ext.intersphinx",
    "sphinx.ext.viewcode",
]

sphinx_gallery_conf = {
    "examples_dirs": [
        "./examples",
    ],  # path to your example scripts
    "gallery_dirs": "./generated/examples",  # path to where to save gallery generated output
    "filename_pattern": r".*\.py$",  # Include all Python files
    # sphinx-gallery matches ignore_pattern against file basenames, so the
    # supplementary ddp train script is excluded by name, not by path.
    "ignore_pattern": r"(__init__|train)\.py",  # Exclude __init__.py and supplementary files
    "plot_gallery": "False",
    "only_warn_on_example_error": "True",
    # No example runs, so every time is zero and the pages cross-reference
    # titles that unlisted examples may not have.
    "write_computation_times": False,
}


templates_path = ["_templates"]
exclude_patterns = [
    # mdBook scaffolding, not site pages. Each SUMMARY.md still drives the
    # Sphinx toctrees; see add_book_toctree below.
    "books/*/README.md",
    "books/*/src/SUMMARY.md",
    # Sphinx-Gallery copies these into the generated gallery indexes, so
    # reading the sources too would publish every index twice.
    "examples/README.rst",
    "examples/*/README.rst",
    # CI copies cargo doc's output here before running Sphinx. It's HTML to
    # serve alongside the site, not source, and its bundled font license
    # would otherwise become an orphaned page.
    "target",
]


# -- Options for HTML output -------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#options-for-html-output

# Add the repository root to the path so Sphinx can find the notebook files
sys.path.insert(0, os.path.abspath("."))
sys.path.insert(0, os.path.abspath("../.."))
sys.path.insert(0, os.path.abspath("_ext"))  # Add our custom extensions

html_theme = "pytorch_sphinx_theme2"
html_theme_path = [pytorch_sphinx_theme2.get_html_theme_path()]

ogp_site_url = "https://meta-pytorch.org/monarch"
ogp_image = "https://pytorch.org/assets/images/social-share.jpg"

html_theme_options = {
    "llm_description": (
        "Check for `torchmonarch` in the project's Python environment with "
        "`pip show torchmonarch` and try `monarch --help`. For short, offline "
        "examples and API docs matching the installed version, use "
        "`monarch help actors` or `monarch help monarch.actor.ProcMesh.spawn`. "
        "Use the guides below for end-to-end examples."
    ),
    "navigation_with_keys": False,
    "show_lf_header": False,
    "show_lf_footer": False,
    "analytics_id": "GTM-NPLPKN5G",
    "canonical_url": "https://meta-pytorch.org/monarch",
    "logo": {
        "text": "",
        "image_light": "_static/torch-monarch-logo.svg",
        "image_dark": "_static/torch-monarch-logo-light.svg",
    },
    "icon_links": [
        {
            "name": "X",
            "url": "https://x.com/PyTorch",
            "icon": "fa-brands fa-x-twitter",
        },
        {
            "name": "GitHub",
            "url": "https://github.com/meta-pytorch/monarch",
            "icon": "fa-brands fa-github",
        },
        {
            "name": "Discourse",
            "url": "https://dev-discuss.pytorch.org/",
            "icon": "fa-brands fa-discourse",
        },
        {
            "name": "PyPi",
            "url": "https://pypi.org/project/torchmonarch/",
            "icon": "fa-brands fa-python",
        },
    ],
    "use_edit_page_button": True,
    "navbar_center": "navbar-nav",
    "switcher": {
        "json_url": "https://meta-pytorch.org/monarch/versions.json",
        "version_match": docs_version,
    },
    "show_version_warning_banner": True,
    "navbar_start": ["navbar-logo", "version-switcher"],
}

html_favicon = "_static/torch-monarch-icons.svg"
html_css_files = ["custom.css"]

html_sidebars = {
    "index": [],
    "generated/examples/getting_started": [],
    "rust-api": [],
    "installation": [],
}

theme_variables = pytorch_sphinx_theme2.get_theme_variables()
templates_path = [
    "_templates",
    os.path.join(os.path.dirname(pytorch_sphinx_theme2.__file__), "templates"),
]

html_context = {
    "theme_variables": theme_variables,
    "display_github": True,
    "github_url": "https://github.com",
    "github_user": "meta-pytorch",
    "github_repo": "monarch",
    "feedback_url": "https://github.com/meta-pytorch/monarch",
    "github_version": "main",
    "doc_path": "docs/source",
    "library_links": theme_variables.get("library_links", []),
    "community_links": theme_variables.get("community_links", []),
    "language_bindings_links": html_theme_options.get("language_bindings_links", []),
}

# Enable MyST extensions for markdown files including those in books
myst_enable_extensions = [
    "colon_fence",
    "deflist",
    "html_image",
]

html_baseurl = "https://meta-pytorch.org/monarch/"

sitemap_locales = [None]
sitemap_excludes = [
    "search.html",
    "genindex.html",
]
sitemap_url_scheme = "{link}"


# CI runs cargo doc before Sphinx; a docs-only local build has no Rust
# API HTML to copy, and Sphinx warns about a missing extra path.
html_extra_path = ["../../target/doc"] if os.path.isdir("../../target/doc") else []
html_static_path = ["_static"]

# Configure MyST-Parser to find markdown files in the books directory
myst_update_mathjax = False
myst_heading_anchors = 3
# Configure code blocks with just mermaid to be rendered as diagrams.
myst_fence_as_directive = ["mermaid"]
mermaid_version = "12.1.0"

# The suffix(es) of source filenames.
source_suffix = {
    ".rst": "restructuredtext",
    ".md": "markdown",
}

# Configure MyST-Parser to properly handle relative links in the books directory
myst_url_schemes = ["http", "https", "mailto"]

# Add the books directory to the Sphinx extensions path
sys.path.insert(0, os.path.abspath("../../books"))

# Allow errors in notebook execution
nbsphinx_allow_errors = True

# Napoleon settings for docstring parsing
napoleon_google_docstring = True
napoleon_numpy_docstring = True
napoleon_include_init_with_doc = False
napoleon_include_private_with_doc = False
napoleon_use_param = True
napoleon_use_rtype = True

# Autodoc settings
autodoc_default_options = {
    "members": True,
    "member-order": "bysource",
    "special-members": "__init__",
    "undoc-members": True,
    "exclude-members": "__weakref__",
}

# Autosummary settings
autosummary_generate = True
autosummary_imported_members = True

# Add monarch package to Python path
sys.path.insert(0, os.path.abspath("../../python"))

# Autodoc configuration - Environment-based mocking
# In CI: Rust bindings are built, so no mocking needed
# Locally: Mock Rust bindings if they're not available

if os.getenv("CI"):
    # CI environment: Monarch is fully built with Rust bindings
    print("CI environment detected: Using real Monarch imports")
    autodoc_mock_imports = []
else:
    # Local development: Mock Rust bindings that may not be available
    print("Local environment detected: Using mocked imports for Rust bindings")
    autodoc_mock_imports = [
        "monarch._rust_bindings",
        "monarch._rust_bindings.monarch_extension",
        "monarch._rust_bindings.monarch_hyperactor",
        "monarch._rust_bindings.monarch_hyperactor.shape",
        "monarch._rust_bindings.monarch_hyperactor.selection",
        "monarch._rust_bindings.monarch_hyperactor.proc",
        "torch._C._autograd",
        "torch.autograd.graph",
        # Additional mocking for specific imports
        "monarch._rust_bindings.monarch_extension.tensor_worker",
        "monarch.gradient._gradient_generator",
        "torchshow",
        "torch.utils._python_dispatch",
        "torch.nn.attention",
        "torch.nn.functional",
        # Mock any other problematic dependencies
        "monarch.worker._testing_function",
        "monarch.builtins.log",
        "monarch.builtins.random",
    ]

# Additional autodoc settings for better documentation generation
autodoc_typehints = "description"
autodoc_typehints_description_target = "documented"

# Suppress warnings for missing modules during import
suppress_warnings = ["autodoc.import_object"]

# Intersphinx mapping
intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
    "torch": ("https://pytorch.org/docs/stable/", None),
}

# Configuration for the public API generator extension
public_api_source_module = "monarch"
public_api_output_file = "api/index.rst"


def truncate_index_file_at_raw_html(file_path):
    """
    Truncate the Sphinx-Gallery index file at the first occurrence of the
    raw HTML div with class 'sphx-glr-thumbnails'.

    Parameters:
    - file_path (str): The path to the index file to be truncated.
    """
    try:
        with open(file_path, "r") as file:
            lines = file.readlines()

        # Find the index of the first occurrence of the target lines
        target_lines = [
            ".. raw:: html\n",
            "\n",
            '    <div class="sphx-glr-thumbnails">\n',
        ]

        # Search for the sequence in the lines
        truncate_index = None
        for i in range(len(lines) - len(target_lines) + 1):
            if lines[i : i + len(target_lines)] == target_lines:
                truncate_index = i
                break

        # A missing block means the file was already truncated, which is
        # the usual case for the build-finished pass below.
        if truncate_index is not None:
            truncated_lines = lines[:truncate_index]
            with open(file_path, "w") as file:
                file.writelines(truncated_lines)
            print(f"File {file_path} truncated at line {truncate_index}.")

    except Exception as e:
        print(f"An error occurred while truncating the file: {e}")


# Truncate the Sphinx-Gallery index file at the first occurrence of raw HTML
def truncate_gallery_index_file(app):
    """
    This function runs at the beginning of the build process to truncate the index.rst file.
    It first checks if the file exists, and if not, it runs sphinx-gallery to generate it.
    """
    # Use the source directory path - index file is now in generated/examples
    index_file = os.path.join(app.srcdir, "generated", "examples", "index.rst")

    # Check if the file exists
    if os.path.exists(index_file):
        # Truncate the file
        truncate_index_file_at_raw_html(index_file)
        print(f"Truncated existing file: {index_file}")
    else:
        print(
            f"File {index_file} does not exist yet. It will be generated during the build process."
        )


# GITHUB_SHA is set in CI, pinning links to the exact embedded commit; local
# builds fall back to main.
_COOKBOOK_REF = os.getenv("GITHUB_SHA", "main")
_COOKBOOK_BLOB = (
    f"https://github.com/meta-pytorch/monarch/blob/{_COOKBOOK_REF}"
    "/python/tests/test_cookbook.py"
)


def _cookbook_region_ranges(test_path):
    """Map each ``# cookbook: <slug>`` region to its (start, end) line range.

    The range excludes the marker lines themselves, matching the
    ``literalinclude`` ``start-after``/``end-before`` bounds so the linked lines
    are exactly the embedded snippet.
    """
    ranges = {}
    pending = None
    with open(test_path, encoding="utf-8") as f:
        for lineno, line in enumerate(f, start=1):
            stripped = line.strip()
            if stripped == "# cookbook: end":
                if pending is not None:
                    slug, start = pending
                    ranges[slug] = (start + 1, lineno - 1)
                    pending = None
            elif re.fullmatch(r"# cookbook: [\w-]+", stripped):
                pending = (stripped.removeprefix("# cookbook: "), lineno)
    return ranges


def expand_cookbook_source_links(app, docname, source):
    """Replace ``%%SRC:<slug>%%`` tokens with a line-anchored GitHub URL.

    Line numbers are computed from the marker positions at build time, so they
    cannot go stale as the test file changes.
    """
    if "%%SRC:" not in source[0]:
        return
    test_path = os.path.abspath(
        os.path.join(app.srcdir, "..", "..", "python", "tests", "test_cookbook.py")
    )
    ranges = _cookbook_region_ranges(test_path)

    def replace(match):
        slug = match.group(1)
        if slug not in ranges:
            raise ValueError(f"unknown cookbook slug in {docname}: {slug}")
        start, end = ranges[slug]
        return f"{_COOKBOOK_BLOB}#L{start}-L{end}"

    source[0] = re.sub(r"%%SRC:([\w-]+)%%", replace, source[0])


_BOOKS = ("hyperactor-book", "hyperactor-mesh-book")
# Greedy title: macro chapters are titled e.g. [`#[derive(Handler)]`](...).
_SUMMARY_ENTRY = re.compile(r"^(\s*)-\s+\[.*\]\(([^)]+\.md)\)\s*$")


def _book_children(srcdir):
    """Map each book document to the children its ``SUMMARY.md`` nests under it.

    mdBook reads the summary's list nesting as the book's table of contents,
    while Sphinx only learns a document's place from a ``toctree``. Deriving
    the toctrees here keeps the summary the one place either build is
    edited, so a new chapter cannot reach mdBook and silently orphan on the
    site, and the chapters themselves carry no MyST fences for mdBook to
    render as code blocks. A summary's first entry is the book's landing
    page; the other top-level entries hang from it.
    """
    children = {}
    for book in _BOOKS:
        summary = os.path.join(srcdir, "books", book, "src", "SUMMARY.md")
        with open(summary, encoding="utf-8") as f:
            entries = [
                (len(match.group(1)), match.group(2))
                for match in map(_SUMMARY_ENTRY.match, f)
                if match
            ]
        docs = [
            (
                indent,
                f"books/{book}/src/{os.path.normpath(path).removesuffix('.md')}",
            )
            for indent, path in entries
        ]
        # Indent widths vary within a summary, so nest by comparison with
        # the open entries rather than by dividing by a fixed step.
        stack = [(-1, docs[0][1])]
        for indent, doc in docs[1:]:
            while stack[-1][0] >= indent:
                stack.pop()
            children.setdefault(stack[-1][1], []).append(doc)
            stack.append((indent, doc))
    return children


def add_book_toctree(children):
    def handler(app, docname, source):
        if docname in children:
            entries = "\n".join(f"/{doc}" for doc in children[docname])
            source[0] += f"\n\n```{{toctree}}\n:hidden:\n\n{entries}\n```\n"

    return handler


class _MockedObjectFilter(logging.Filter):
    """Drop autodoc's mocked-object warning when this file asked for the mocks.

    A build without Rust bindings mocks them on purpose, and any class the
    Python package re-exports straight from Rust then looks mocked and
    undocumented. CI builds the bindings, so it still sees the warning if a
    real object ever loses its documentation.
    """

    def filter(self, record):
        return not record.getMessage().startswith("A mocked object is detected:")


def setup(app):
    # Connect to the builder-inited event, which runs at the beginning of the build process
    app.connect("builder-inited", truncate_gallery_index_file)

    # Expand cookbook source-link tokens using live marker line numbers
    app.connect("source-read", expand_cookbook_source_links)

    # Give the mdBook chapters the toctrees their SUMMARY.md files describe
    app.connect("source-read", add_book_toctree(_book_children(app.srcdir)))

    if autodoc_mock_imports:
        _sphinx_logger("sphinx.ext.autodoc").logger.addFilter(_MockedObjectFilter())

    # Also connect to the build-finished event as a backup
    app.connect(
        "build-finished",
        lambda app, exception: (
            truncate_index_file_at_raw_html(
                os.path.join(app.srcdir, "generated", "examples", "index.rst")
            )
            if exception is None
            and os.path.exists(
                os.path.join(app.srcdir, "generated", "examples", "index.rst")
            )
            else None
        ),
    )
