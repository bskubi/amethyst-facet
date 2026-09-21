"""alnbase-agg: aggregate alnbase hit rows into per-cell methylation products.

The pieces are usable on their own, so an analysis can stop at a DuckDB relation
instead of a file:

    import amethyst_facet.alnbase as aa
    recipe = aa.Recipe.load("recipe.toml")
    print(recipe.explain())
"""

from .recipe import (  # noqa: F401
    Context,
    CountRange,
    ReadFilter,
    Recipe,
    RecipeError,
    Rule,
    rewrite_predicate,
)

__all__ = [
    "Context",
    "CountRange",
    "ReadFilter",
    "Recipe",
    "RecipeError",
    "Rule",
    "rewrite_predicate",
]
