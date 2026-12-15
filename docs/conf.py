# Configuration file for the Sphinx documentation builder.
#
# For the full list of built-in configuration values, see the documentation:
# https://www.sphinx-doc.org/en/master/usage/configuration.html

# -- Project information -----------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#project-information

import importlib.metadata as metadata
import sys
from pathlib import Path

# local extensions
sys.path.insert(0, str(Path(__file__).parent / "_ext"))

project = "btmc"
copyright = "2026, sneakers-the-rat"
author = "sneakers-the-rat"
release = metadata.version("btmc")

# -- General configuration ---------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#general-configuration

extensions = [
    "sphinx.ext.napoleon",
    "sphinx.ext.autodoc",
    "sphinx.ext.intersphinx",
    "sphinx.ext.viewcode",
    "sphinx.ext.inheritance_diagram",
    "sphinx_click",
    "sphinx_design",
    "myst_parser",
    "sphinx.ext.todo",
    "btmc_events",
]

# importing mfusepy fails without a FUSE library, which docs builders don't have
autodoc_mock_imports = ["mfusepy"]

templates_path = ["_templates"]
exclude_patterns = ["_build", "Thumbs.db", ".DS_Store"]

intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
    "torrent_models": ("https://torrent-models.readthedocs.io/en/latest/", None),
}

# -- Options for HTML output -------------------------------------------------
# https://www.sphinx-doc.org/en/master/usage/configuration.html#options-for-html-output

html_theme = "furo"
html_static_path = ["_static"]
html_css_files = ["custom.css"]

autodoc_member_order = "bysource"
add_module_names = False

# Napoleon settings
napoleon_google_docstring = True
napoleon_numpy_docstring = True
napoleon_include_init_with_doc = False
napoleon_include_private_with_doc = False
napoleon_include_special_with_doc = True
napoleon_use_admonition_for_examples = False
napoleon_use_admonition_for_notes = False
napoleon_use_admonition_for_references = False
napoleon_use_ivar = False
napoleon_use_param = True
napoleon_use_rtype = True
napoleon_preprocess_types = False
napoleon_type_aliases = None
napoleon_attr_annotations = True

# todo
todo_include_todos = True
todo_link_only = True

# myst
myst_heading_anchors = 3
myst_enable_extensions = ["attrs_block"]

# inheritance diagrams
inheritance_graph_attrs = {"rankdir": "TB"}
# the background is transparent, so black arrows would vanish in the dark theme
inheritance_edge_attrs = {"color": "gray50"}
graphviz_output_format = "svg"
