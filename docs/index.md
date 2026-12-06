---
template: home.html
title: skeino — an embeddable LangGraph HTTP server
hide:
  - navigation
  - toc
---

## Two ways in

=== "Programmatic"

    ```python
    from skeino import create_app, SkeinoSettings
    from my_project.graph import graph

    app = create_app(
        graphs={"my_agent": graph},
        settings=SkeinoSettings(
            checkpointer_scheme="postgres",
            checkpointer_uri="postgresql://localhost/skeino",
        ),
    )
    ```

=== "langgraph.json"

    ```python
    from skeino import from_langgraph_json

    app = from_langgraph_json("langgraph.json")
    ```

Then serve it like any ASGI app:

```bash
uvicorn app:app --port 8000
```

Your graph is now reachable over the LangGraph HTTP API, with interactive
OpenAPI docs at `/docs` — and an always-current [API explorer](api-reference/explorer.md)
right here in these docs.

## Explore the docs

<div class="grid cards" markdown>

-   :material-rocket-launch-outline: **[Getting started](getting-started.md)**

    Install skeino and stand up a server — programmatically or from
    `langgraph.json`.

-   :material-sitemap-outline: **[Concepts](concepts/threads-and-runs.md)**

    The thread/run/checkpoint model, streaming semantics, and persistence.

-   :material-api: **[API reference](api-reference/http.md)**

    Every v1 HTTP endpoint, the interactive explorer, and the generated Python
    API.

-   :material-wrench-outline: **[How-to guides](guides/embedding-fastapi.md)**

    Embed in an existing app, configure Postgres, write a checkpointer, deploy.

</div>
