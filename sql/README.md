# Canonical SQL marts

The executable SQL is stored once, next to the Python package:

- [`src/content_pipeline/sql/`](../src/content_pipeline/sql/)

`content_pipeline.analytics` loads those files with `importlib.resources`, so
the same queries are inspectable in GitHub, executed at runtime and included in
the built wheel. CSV column order is an explicit contract in
`analytics.MARTS`; export fails fast if a query drifts from it.

The package metadata must include:

```toml
[tool.setuptools.package-data]
content_pipeline = ["sql/*.sql"]
```
