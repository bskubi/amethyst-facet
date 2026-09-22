"""Amethyst outputs, written from an alnbase_agg product.

facet no longer aggregates alnbase hit tables. `alnbase-agg` compiles a recipe
into one DuckDB query and hands over a relation; this package owns the Amethyst
H5 format -- it also converts, windows and deletes those files -- so what lives
here is the writers that turn such a relation into a file, and the format details
they need.

Nothing is imported at package import time, on purpose. `writers` needs
alnbase_agg, which is an optional dependency, and the entry point in
`pyproject.toml` is what imports it: someone who only runs `facet agg` should not
need the aggregator installed.
"""
