from concurrent.futures import ProcessPoolExecutor, as_completed
import glob
import itertools
import multiprocessing
from pathlib import Path
import shutil
from typing import *

import click
from loguru import logger

from amethyst_facet import coordinates as coords


def _reindex(args: Tuple[str, int, int | None]) -> int:
    path, shift, declare_base = args
    return coords.reindex_file(path, shift, declare_base)


@click.command
@click.option(
    "--shift", "-s", "shift",
    required=True,
    type=int,
    help="Number to add to every position. 1 turns 0-based positions into 1-based ones; -1 does the reverse. 0 with --declare-base changes only the declared base."
)
@click.option(
    "--declare-base", "declare_base",
    type=click.IntRange(min=0, max=1),
    default=None,
    help="Record this as the files' coordinate base afterwards, in /metadata/coordinate_base. Without it, a base a file already declares is moved by the shift."
)
@click.option(
    "--out-dir", "-o", "out_dir",
    type=click.Path(file_okay=False),
    default=None,
    help="Leave the input files as they are and write shifted copies of them to this directory."
)
@click.option(
    "--h5", "--globh5", "--glob", "-g", "_globs",
    multiple=True,
    type=str,
    help="Globs of Amethyst H5 files to reindex, in addition to FILENAMES."
)
@click.option(
    "--nproc", "--processes", "-p", "nproc",
    type=click.IntRange(min=1),
    default=1,
    show_default=True,
    help="Number of worker processes, one file each."
)
@click.argument("filenames", nargs=-1, type=str)
def reindex(shift, declare_base, out_dir, _globs, nproc, filenames):
    """Add a constant to every position in Amethyst H5 files.

    Single-base calls have 'pos' shifted, and window datasets have 'start' and
    'end' shifted by the same amount. Counts do not change. Window datasets
    keep their names, so a name such as '1500:500+0' no longer states the
    offset of its windows afterwards.

    \b
    Make 0-based files 1-based, as Amethyst expects:
    facet reindex --shift 1 --declare-base 1 cells.h5

    The files are rewritten in place unless --out-dir is given. A run that is
    interrupted leaves the file it was working on half shifted; that file is
    marked and refused from then on, and has to be restored from its source.
    Keep the originals until the result has been checked with
    'facet check-index'.
    """
    paths: List[str] = list(filenames) + list(itertools.chain.from_iterable(glob.glob(it) for it in _globs))
    if not paths:
        raise click.UsageError("No H5 files given.")
    if shift == 0 and declare_base is None:
        logger.info("A shift of 0 with no --declare-base changes nothing.")
        return

    # Check every file before changing any: the change is in place, and a bad
    # file found half way would leave the run partly applied.
    try:
        for path in paths:
            coords.check_reindexable(path, shift)
    except coords.ReindexError as e:
        raise click.ClickException(str(e))

    if out_dir is not None:
        out = Path(out_dir)
        out.mkdir(parents=True, exist_ok=True)
        names = [Path(p).name for p in paths]
        if len(set(names)) != len(names):
            raise click.ClickException("Two input files have the same name, so their copies in --out-dir would collide.")
        copies = []
        for path in paths:
            target = out / Path(path).name
            if target.exists():
                raise click.ClickException(f"{target} already exists. Remove it, or choose another --out-dir.")
            copies.append(str(target))
        for path, target in zip(paths, copies):
            shutil.copy2(path, target)
        paths = copies

    failures = {}
    datasets = 0
    with ProcessPoolExecutor(max_workers=nproc, mp_context=multiprocessing.get_context("spawn")) as pool:
        futures = {pool.submit(_reindex, (path, shift, declare_base)): path for path in paths}
        for future in as_completed(futures):
            path = futures[future]
            try:
                datasets += future.result()
            except Exception as e:
                failures[path] = e
                logger.error("Reindexing failed for {}: {}", path, e)

    logger.info(
        "Shifted positions by {:+d} in {} datasets across {} of {} files.",
        shift, datasets, len(paths) - len(failures), len(paths)
    )
    if failures:
        raise click.ClickException(
            f"Reindexing failed for {len(failures)} of {len(paths)} files: {', '.join(failures)}. "
            f"These files may be half shifted; restore them from their source. The other files were shifted."
        )
