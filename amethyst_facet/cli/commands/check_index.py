import glob
import itertools
import sys
from typing import *

import click
import h5py
from loguru import logger

import amethyst_facet as fct
from amethyst_facet import coordinates as coords


@click.command(name="check-index")
@click.option(
    "--reference", "--ref", "-r", "reference",
    required=True,
    type=click.Path(exists=True, dir_okay=False),
    help="Reference genome FASTA the calls were made against (plain, with or without a .fai index, or gzipped)."
)
@click.option(
    "--h5", "--globh5", "--glob", "-g", "_globs",
    multiple=True,
    type=str,
    help="Globs of Amethyst H5 files to check, in addition to FILENAMES."
)
@click.option(
    "--max-cells", "-n", "max_cells",
    type=click.IntRange(min=1),
    default=None,
    help="Check at most this many cells per context in each file. Default: every cell."
)
@click.option(
    "--only-contexts", "--only-ctx", "--contexts", "-c", "only_contexts",
    type=str,
    multiple=True,
    help="Only check these contexts (i.e. '-c CG'). Default: every context whose sequence is known (CG, CH, CHG, CHH)."
)
@click.option(
    "--expect",
    type=click.IntRange(min=0, max=1),
    default=coords.AMETHYST_BASE,
    show_default=True,
    help="The base the positions should be in. Amethyst expects 1. Files in the other base get a warning and the 'facet reindex' command that converts them."
)
@click.option(
    "--tsv",
    type=click.Path(dir_okay=False),
    default=None,
    help="Also write the counts to this file, one row per file and context."
)
@click.argument("filenames", nargs=-1, type=str)
def check_index(reference, _globs, max_cells, only_contexts, expect, tsv, filenames):
    """Report whether positions in Amethyst H5 files are 0-based or 1-based.

    Every call is looked up in the reference genome twice, once as a 0-based
    and once as a 1-based position, and the sequence found there is compared
    with the context the call is stored under (CG, CH, ...). With the right
    base every call lies on its context; with the wrong one only some do.

    \b
    Example:
    facet check-index -r mm10.fa --max-cells 20 cells.h5

    A base the file declares in /metadata/coordinate_base is compared with
    the base found in the data, and confirmed or contradicted.

    The exit status is 0 when every file is in the expected base, and 1 when a
    file is in the other base, its base could not be determined, or its
    declared base contradicts its data.
    """
    paths: List[str] = list(filenames) + list(itertools.chain.from_iterable(glob.glob(it) for it in _globs))
    if not paths:
        raise click.UsageError("No H5 files given.")
    for path in paths:
        if not h5py.is_hdf5(path):
            raise click.ClickException(f"{path} is not an HDF5 file.")
    try:
        genome = coords.Reference.open(reference)
    except coords.ReferenceError as e:
        raise click.ClickException(str(e))

    reports = []
    for path in paths:
        try:
            report = coords.check_file(path, genome, max_cells=max_cells, only_contexts=tuple(only_contexts))
        except coords.ReferenceError as e:
            raise click.ClickException(str(e))
        reports.append(report)
        click.echo("\n".join(coords.describe(report)))

    for line in coords.amethyst_warning(reports, expected=expect):
        click.echo(line)

    if tsv:
        with open(tsv, "w") as out:
            out.write("file\tcontext\tcells\tsites\tmatch_0based\tmatch_1based\tsites_unplaced\tcall\n")
            for report in reports:
                call = "" if report.call is None else str(report.call)
                for tally in report.tallies:
                    out.write(
                        f"{report.path}\t{tally.context}\t{tally.cells}\t{tally.sites}\t"
                        f"{tally.matches[0]}\t{tally.matches[1]}\t{tally.unplaced}\t{call}\n"
                    )

    ok = all(
        r.call == expect and not r.poor_fit and not r.reindex_pending and not coords.declaration_wrong(r)
        for r in reports
    )
    if not ok:
        sys.exit(1)
