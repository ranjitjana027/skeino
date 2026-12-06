"""mkdocs-llmstxt preprocess: trim the agent-readable Markdown copies.

mkdocs-llmstxt calls ``preprocess`` on each page listed under its
``sections`` before converting the HTML to Markdown (configured in
mkdocs.yml). The Python API page embeds the source of every symbol
(mkdocstrings ``show_source``), which is most of ``llms-full.txt`` and repeats
the code agents can read in the package itself. Drop those blocks from the
Markdown copies only; the HTML pages keep them.
"""

from __future__ import annotations

from typing import Any


def preprocess(soup: Any, output: str) -> None:
    """Remove mkdocstrings "Source code in ..." blocks from ``soup`` in place."""
    for block in soup.select("details.mkdocstrings-source"):
        block.decompose()
