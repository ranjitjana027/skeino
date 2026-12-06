"""mkdocs-llmstxt preprocess: trim the agent-readable Markdown copies.

mkdocs-llmstxt calls ``preprocess`` on each page listed under its
``sections`` before converting the HTML to Markdown (configured in
mkdocs.yml). The Python API page embeds the source of every symbol
(mkdocstrings ``show_source``), which is most of ``llms-full.txt`` and repeats
the code agents can read in the package itself. Drop those blocks from the
Markdown copies only; the HTML pages keep them.

If the Python API page yields no source blocks, mkdocstrings' markup has
changed and nothing would be stripped; the warning below fails the strict
build instead of letting ``llms-full.txt`` silently grow back.
"""

from __future__ import annotations

import logging
from pathlib import PurePath
from typing import Any

log = logging.getLogger("mkdocs.plugins.skeino")

_SOURCE_BLOCKS = "details.mkdocstrings-source"
_PYTHON_API_PAGE = PurePath("api-reference", "python", "index.md")


def preprocess(soup: Any, output: str) -> None:
    """Remove mkdocstrings "Source code in ..." blocks from ``soup`` in place."""
    blocks = soup.select(_SOURCE_BLOCKS)
    for block in blocks:
        block.decompose()
    if not blocks and PurePath(output).parts[-3:] == _PYTHON_API_PAGE.parts:
        log.warning(
            "llmstxt preprocess: no %r blocks on the Python API page; "
            "mkdocstrings markup may have changed, so source code would "
            "stay in llms-full.txt",
            _SOURCE_BLOCKS,
        )
