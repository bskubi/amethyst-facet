from concurrent.futures import ProcessPoolExecutor, as_completed
import glob
import multiprocessing
import itertools
from pathlib import Path
from typing import *
import h5py
import click
from loguru import logger

import amethyst_facet as fct

# /metadata holds the Amethyst format version marker rather than cell data, and
# deleting it leaves a file that no longer identifies itself as Amethyst v2.
protected_groups = frozenset({"metadata"})

class ProtectedGroup(click.ClickException):
    def __init__(self, name: str):
        super().__init__(
            f"/{name} is not cell data: it holds the Amethyst format version marker, "
            f"and a file without it no longer identifies itself as Amethyst v2.0.0. "
            f"Refusing to delete it."
        )

@logger.catch(reraise=True)
def delete_from_h5(args: Tuple[str]):
    """Delete all datasets matching dataset_name for all contexts and barcodes
    """
    amethyst_h5_file, name, level = args

    deleted = 0
    with h5py.File(amethyst_h5_file, 'a') as f:
        for context in list(f):
            if context in protected_groups:
                continue
            if level == "context" and context == name:
                del f[context]
                logger.info("Deleted /{} from {}", context, amethyst_h5_file)
                deleted += 1
            elif level in ["barcode", "dataset"]:
                for barcode in list(f[context]):
                    if level == "barcode" and barcode == name:
                        del f[context][barcode]
                        logger.info("Deleted /{}/{} from {}", context, barcode, amethyst_h5_file)
                        deleted += 1
                    elif level == "dataset":
                        for dataset in list(f[context][barcode]):
                            if dataset == name:
                                del f[context][barcode][dataset]
                                logger.info("Deleted /{}/{}/{} from {}", context, barcode, dataset, amethyst_h5_file)
                                deleted += 1
    return deleted

def check_deletable(path: str) -> None:
    """Raise unless `path` is an Amethyst v2 file this command can edit.

    Checked up front for every file, because deletion happens file by file with
    no way to undo the files already done.
    """
    if not Path(path).exists():
        raise click.ClickException(f"{Path(path).absolute()} does not exist.")
    if not h5py.is_hdf5(path):
        raise click.ClickException(f"{Path(path).absolute()} is not an HDF5 file.")
    version = fct.h5.read_version(path)
    if version != fct.h5.version:
        raise click.ClickException(
            f"{Path(path).absolute()} has /metadata/version={version!r}, not {fct.h5.version!r}. "
            f"In the v1 format /[context]/[barcode] is itself a dataset, so there is nothing to "
            f"delete a dataset from; convert the file first with 'facet convert'."
        )

@click.command
@click.option(
    "--h5", "--globh5", "--glob", "-g", "_globs",
    multiple=True,
    type=str,
    help = "Amethyst v2 files structured as /[context]/[barcode]/[observations]"
)
@click.option(
    "--nproc", "--processes", "-p", "nproc",
    type=click.IntRange(min=1),
    default=1,
    show_default = True,
    help = "Number of worker processes to delete from multiple H5 files in parallel"
)
@click.argument(
    "h5obj",
    type = click.Choice(["context", "barcode", "dataset"], case_sensitive=True)
)
@click.argument(
    "h5obj_name",
    type=str
)
@click.argument(
    "filenames",
    nargs=-1,
    type=str
)
def delete(_globs: Tuple[str], nproc: int, h5obj: str, h5obj_name: str, filenames: Tuple[str]):
    """Delete contexts, barcodes, or datasets from an Amethyst 2.0.0 format HDF5 file

    Required arguments:

    {context|barcode|dataset} (case sensitive), the type of object to be deleted. Skips nonexistent groups and datasets.

    H5OBJ_NAME: the name of the object type to be deleted

    FILENAMES: a glob or list of Amethyst v 2.0.0 filenames

    Example to delete all datasets named "500" in every context and barcode:

    facet delete dataset 500 demo.h5

    \b
    Note: HDF5 does not return the freed storage to the filesystem, so the files
    do not shrink. Run 'h5repack in.h5 out.h5' afterwards to reclaim the space.
    """
    filenames: List[str] = list(filenames) + list(itertools.chain.from_iterable([glob.glob(it) for it in _globs]))

    if not filenames:
        logger.info("No filenames specified, no action will be taken.")
        return

    if h5obj == "context" and h5obj_name in protected_groups:
        raise ProtectedGroup(h5obj_name)

    # Validate every file before touching any of them: deletion is in place and
    # per file, so a bad file discovered halfway through would leave the run
    # partly applied with no record of where it stopped.
    for filename in filenames:
        check_deletable(filename)

    deleted = 0
    failures = {}
    # Spawn, not the Linux default of fork, so that a worker does not inherit
    # the locks of HDF5's or a dependency's thread pools without the threads
    # that hold them.
    with ProcessPoolExecutor(
        max_workers=nproc,
        mp_context=multiprocessing.get_context("spawn")
    ) as ppe:
        # Submit everything before waiting on any result. Calling .result()
        # inside the comprehension blocks on each task before the next is
        # submitted, so only one task is ever in flight whatever -p is set to.
        futures = {
            ppe.submit(delete_from_h5, (filename, h5obj_name, h5obj)): filename
            for filename in filenames
        }
        for future in as_completed(futures):
            filename = futures[future]
            try:
                deleted += future.result()
            except Exception as e:
                failures[filename] = e
                logger.error("Deletion failed for {}: {}", filename, e)

    logger.info(
        "Deleted {} {}(s) named '{}' across {} of {} files.",
        deleted, h5obj, h5obj_name, len(filenames) - len(failures), len(filenames)
    )
    if deleted:
        logger.info(
            "HDF5 does not release the freed storage, so these files have not shrunk. "
            "Run 'h5repack in.h5 out.h5' on them to reclaim the space."
        )
    if failures:
        raise click.ClickException(
            f"Deletion failed for {len(failures)} of {len(filenames)} files: "
            f"{', '.join(failures)}. The other files were modified as requested."
        )
