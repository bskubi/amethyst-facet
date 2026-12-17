import concurrent.futures as cf
import logging
import multiprocessing
from typing import *

import click
from loguru import logger

from ..parse import CLIOptionsParser, VariableWindowsParser, UniformWindowsParser
from ..decorators import *

class AmethystH5Aggregator():
    def aggregate_paths(
        self,
        paths,
        windows,
        only_observations,
        only_contexts,
        only_barcodes,
        skip_barcodes,
        compression,
        compression_opts,
        overwrite,
        h5_out
    ):
        """Aggregate every observations dataset in ``paths``, into ``h5_out`` or in place."""
        import amethyst_facet as fct

        skip = {"barcodes": skip_barcodes}
        only = {
            "observations": only_observations,
            "contexts": only_contexts,
            "barcodes": only_barcodes
        }
        # Only an in-place run needs write access to its inputs. Opening them
        # read-only otherwise keeps read-only and concurrently-read inputs
        # usable, and makes a mistyped path an error instead of a new empty file.
        reader = fct.h5.ReaderV2(
            paths = paths,
            skip = skip,
            only = only,
            mode = "r" if h5_out else "a"
        )

        for window in windows:
            display_sample = True
            for observation in reader.observations():
                result = window.aggregate(observation)
                # More than one observations dataset per barcode is supported
                # (--only-observations is repeatable), and every one of them
                # would otherwise land on /context/barcode/<window name> and
                # collide. Qualify the output with the source dataset name
                # unless it is the conventional "1", which leaves the usual
                # output path unchanged.
                if observation.name != "1":
                    result.name = f"{observation.name}.{result.name}"
                # Windows are written only where there is an observation, and a
                # dataset with no observation in any window has none to write.
                if len(result.data) == 0:
                    logger.debug("No windows for {}: nothing written.", result.display_path)
                    continue
                result.writev2(h5_out, compression, compression_opts, display_sample = display_sample, overwrite = overwrite)
                display_sample = False

    def aggregate_one_path(self, path, **kwargs):
        """Worker entry point: aggregate one file, reporting failures portably.

        An exception raised in a worker returns to the parent by pickling, which
        re-runs __init__ on the pickled args. This package's exceptions take a
        path or a dataset rather than their formatted message, so the message
        would come back nested inside a second copy of itself. RuntimeError
        round-trips faithfully, and keeping the original class name in the text
        preserves what it was.
        """
        try:
            self.aggregate_paths([path], **kwargs)
        except Exception as e:
            raise RuntimeError(f"{type(e).__name__}: {e}") from None

    @logger.catch(reraise=True)
    def aggregate(
        self,
        globs,
        only_observations,
        only_contexts,
        only_barcodes,
        skip_barcodes,
        variable_windows,
        uniform_windows,
        compression,
        compression_opts,
        processes,
        overwrite,
        h5_out,
        h5_in
    ):
        if not h5_in and not globs:
            logger.warning("No paths supplied for [H5_IN] or --glob, so no aggregations will be computed.")
        parser = CLIOptionsParser()
        paths = parser.combine_paths_globs(h5_in, globs)
        compression, compression_opts = parser.parse_h5py_compression(compression, compression_opts)
        # The barcode options name files holding newline-separated barcodes, so
        # they have to be read; passing the filename through as if it were a set
        # of barcodes made --only-barcodes match nothing and --skip-barcodes
        # skip nothing, both silently.
        only_barcodes = parser.read_barcode_file(only_barcodes, allow_empty = False)
        skip_barcodes = parser.read_barcode_file(skip_barcodes)

        variable_windows = [VariableWindowsParser().parse(arg) for arg in variable_windows]
        uniform_windows = [UniformWindowsParser().parse(arg) for arg in uniform_windows]
        windows = variable_windows + uniform_windows

        if not windows:
            logger.warning("No window schemes supplied, so no aggregations will be computed.")

        work = dict(
            windows = windows,
            only_observations = only_observations,
            only_contexts = only_contexts,
            only_barcodes = only_barcodes,
            skip_barcodes = skip_barcodes,
            compression = compression,
            compression_opts = compression_opts,
            overwrite = overwrite
        )

        # Files are independent when each is aggregated in place, so they can be
        # done in parallel. With --h5-out they all write to one file, which has
        # to stay serial.
        if processes > 1 and h5_out:
            logger.warning(
                "--processes {} was requested, but every input writes to the single --h5-out {}, "
                "so aggregation runs in one process.",
                processes, h5_out
            )
            processes = 1

        if processes > 1 and len(paths) > 1:
            logger.info("Aggregating {} files using {} worker processes.", len(paths), processes)
            # Spawn, not the Linux default of fork: DuckDB (used by variable
            # windows) and polars keep their own thread pools, and a forked
            # child inherits their locks without the threads that hold them,
            # which deadlocks the worker on its first query.
            with cf.ProcessPoolExecutor(
                max_workers = processes,
                mp_context = multiprocessing.get_context("spawn")
            ) as pool:
                # Submit every task before waiting on any of them. Calling
                # result() inside the comprehension would block on each task
                # before the next was submitted, leaving one task in flight
                # however many workers were asked for.
                futures = {
                    pool.submit(self.aggregate_one_path, path, h5_out = None, **work): path
                    for path in paths
                }
                failures = {}
                for future in cf.as_completed(futures):
                    path = futures[future]
                    try:
                        future.result()
                    except Exception as e:
                        failures[path] = e
                        logger.error("Aggregation failed for {}: {}", path, e)
                if failures:
                    raise RuntimeError(
                        f"Aggregation failed for {len(failures)} of {len(paths)} input files: "
                        f"{', '.join(str(p) for p in failures)}. The remaining files were aggregated."
                    )
        else:
            self.aggregate_paths(paths, h5_out = h5_out, **work)

@click.command
@input_globs
@h5_subsets
@click.option(
    "--only-observations", "--observations", "--obs",
    type=str,
    multiple=True,
    show_default=True,
    help = "Name of observations dataset to aggregate in Amethyst H5 files at /[context]/[barcode]/[observations] with columns (chr, pos, c, t)"
)
@click.option(
    "--variable-windows", "--variable", "--windows", "--win", "-v", "-w",
    multiple=True,
    type=str,
    help = (
        r"Nonuniform window sums. Format options: {name}={path} or {path}. {name} "
        "will become part of the Amethyst H5 path to the window aggregation results "
        "at /[context]/[barcode]/[name]. "
        "{path} is the path to a columnar file (CSV, TSV, etc. - schema sniffed by DuckDB read_csv) with a header "
        "containing column names 'chr', 'start', and 'end'."
    )
)
@click.option(
    "--uniform-windows", "--uniform", "--unif", "--uw", "-u",
    multiple=True,
    type=str,
    help = (
        r"Uniform window sums. Format options: {size}, {name}={size}:{step}+{offset}, "
        "or subsets ({name}=, :{step}, +{offset} are optional). "
        "{name} is the dataset name for the aggregation stored under /[context]/[barcode]/[name], "
        "{size} is the window size, {step} is the constant stride between window start sites (defaults to size), "
        r"and {offset} is the position the first window starts at (defaults to 1, matching Amethyst's "
        "1-based positions). Windows are half-open: a window covers start <= pos < end. "
        r"The name defaults to {size}:{step}+{offset}. "
        "Examples: -u 500 -u step_1000=1000:250 -u 10000=10000+0"
    )
)
@click.option(
    "--overwrite/--no-overwrite",
    default=False,
    show_default=True,
    help=(
        "Replace window datasets that already exist at the output path. Without it, "
        "a name that is already present is an error, so a re-run does not silently "
        "change results that are already there."
    )
)
@click.option(
    "--processes", "--procs", "-p",
    type=click.IntRange(min=1),
    default=1,
    show_default=True,
    help=(
        "Number of worker processes to aggregate input files with. Input files are "
        "processed in parallel only when each is aggregated in place; with --h5-out "
        "every input writes to one file, so aggregation is serial."
    )
)
@compression
@h5_out
@click.argument("h5-in", nargs=-1)
def agg(
    globs,
    only_observations,
    only_contexts,
    only_barcodes,
    skip_barcodes,
    variable_windows,
    uniform_windows,
    compression,
    compression_opts,
    processes,
    overwrite,
    h5_out,
    h5_in):
    """Compute window sums over methylation observations stored in Amethyst v2.0.0 format.

    Windows are only written if they contain at least one observation.

    \b
    Examples:

    \b
    Compute uniform 10kb windows over all datasets at /context/barcode/1
    and add them to cells.h5 at /context/barcode/10000 (in place):
    facet agg --uniform-windows 10000=10000 cells.h5

    \b
    Compute 10kb windows with a 5kb step, the first starting at bp position 1,
    over all datasets at /context/barcode/1, writing the results to a new file
    at /context/barcode/10000:5000+1:
    facet agg --uniform-windows 10000:5000 --h5-out windows.h5 cells.h5

    \b
    Compute two window schemes over every .h5 in two directories, using 8
    worker processes and adding the results to each file in place:
    facet agg -u 500 -u step_1000=1000:250 -p 8 -g 'run1/*.h5' -g 'run2/*.h5'
    """
    aggregator = AmethystH5Aggregator()
    aggregator.aggregate(
        globs,
        only_observations,
        only_contexts,
        only_barcodes,
        skip_barcodes,
        variable_windows,
        uniform_windows,
        compression,
        compression_opts,
        processes,
        overwrite,
        h5_out,
        h5_in
    )