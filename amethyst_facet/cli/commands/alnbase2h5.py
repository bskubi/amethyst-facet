"""`facet alnbase2h5`: where aggregating alnbase hit tables went.

The command is kept, and does nothing but say where to go, because a removed
command answers `No such command 'alnbase2h5'` and teaches nothing. Anything
typed after it is accepted and ignored so that an old invocation reaches this
message rather than an error about an option.

Aggregation now lives in `alnbase-agg`, which ships from the alnbase repository.
facet keeps the Amethyst side of it: `amethyst_facet/alnbase/writers.py`
registers `amethyst-h5` and `premethyst-cellinfo` with that tool through an entry
point, so a recipe naming either format works as soon as facet is installed, with
no second copy of the recipe grammar, the manifest reader or the aggregation here.

What that bought, beyond the deletion: one query over every shard instead of one
process per shard, so a cell whose rows are spread across shards is no longer a
special case to detect and refuse; a read threshold that is an ordinary predicate
on the product (`where = "passed >= 1000"`) and shows up in the generated SQL
rather than an option on this command; and any number of outputs per run, each
with its own group key and its own writers.
"""

import click

MESSAGE = """\
Aggregating alnbase hit tables is now `alnbase-agg`, from the alnbase repository:

    pip install -e alnbase/python
    alnbase-agg explain recipe.toml --hits 'calls_*_*.parquet'
    alnbase-agg run     recipe.toml --hits 'calls_*_*.parquet' -r genome.fa

facet still writes the Amethyst formats. It registers them with alnbase-agg, so a
recipe asks for one the way it asks for a TSV, and `alnbase-agg formats` lists
them when facet is installed:

    [output.sites]
    by = ["cell", "site"]
    contexts = ["CG", "CH"]

    [output.sites.amethyst-h5]
    path = "sample.h5"

Output paths are in the recipe rather than on the command line, which is what lets
one run write several files from one pass over the hit tables. A recipe written for
`facet alnbase2h5` needs its flat [output] table turned into one [output.NAME] per
file; `alnbase-agg explain recipe.toml --prose-only` reports what it read.

The other facet commands are unchanged: `facet agg` for windows, `facet convert`,
`facet calls2h5`, `facet delete`.\
"""


@click.command(
    context_settings=dict(
        ignore_unknown_options=True,
        allow_extra_args=True,
        help_option_names=[],
    )
)
@click.argument("ignored", nargs=-1, type=click.UNPROCESSED)
def alnbase2h5(ignored) -> None:
    """Moved to `alnbase-agg run` (this prints how to get there)."""
    raise click.ClickException(MESSAGE)
