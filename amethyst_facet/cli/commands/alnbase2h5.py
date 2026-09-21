"""`facet alnbase2h5`: aggregate alnbase hit tables into Amethyst H5 and cellInfo.

The input is a run of alnbase hit-row parquet: one row per aligned base that a
query matched, with a manifest describing the run. The work is done one shard at
a time, and each shard becomes its own Amethyst H5 file.

That shape is deliberate. alnbase can be asked to partition its output so that
every row for a cell lands in one file (`--partition-by CB:Z`), which makes a
shard's cells complete in themselves: nothing has to be merged across shards
afterwards, so peak memory is set by the largest shard rather than by the size of
the experiment. The invariant is checked rather than assumed, because it is what
makes the per-shard result exact.
"""

import concurrent.futures as cf
import multiprocessing
from pathlib import Path

import click
import duckdb
from loguru import logger

from ...alnbase import verify, write
from ...alnbase.aggregate import UNIT_FRAGMENT, UNIT_READ, ShardAggregator
from ...alnbase.hits import HitDataset, HitError, compile_barcode
from ...alnbase.recipe import Recipe, RecipeError


def aggregate_shard(
    shard: str,
    hits: str,
    recipe_path: str,
    out_dir: str,
    unit: str,
    memory_limit: str | None,
    threads: int,
    compression: str | None,
    compression_opts: object,
    reference_check: str | None = None,
):
    """Aggregate one shard into its own H5 plus its slice of the cellInfo tables.

    Runs in a worker process, so it takes only picklable arguments and reopens
    the recipe and the dataset itself.
    """
    shard = Path(shard)
    recipe = Recipe.load(recipe_path)
    dataset = HitDataset.open(hits)
    out_dir = Path(out_dir)

    con = duckdb.connect()
    try:
        if memory_limit:
            con.execute(f"SET memory_limit = '{memory_limit}'")
        con.execute(f"SET threads = {threads}")

        barcode = compile_barcode(recipe.barcode, dataset.columns)
        aggregator = ShardAggregator(con, dataset, recipe, barcode, unit)
        result = aggregator.run(shard)

        cells = aggregator.cells_to_write(recipe.min_reads)
        provenance = write.Provenance(
            recipe=Path(recipe_path).name,
            run_ids=tuple(sorted({m.run_id for m in dataset.manifests})),
            reference_check=reference_check,
        )
        h5_path = out_dir / f"{shard.stem}.h5"
        write.write_h5(
            con,
            h5_path,
            cells,
            recipe.h5_contexts,
            provenance,
            compression=compression,
            compression_opts=compression_opts,
        )

        rows = write.cellinfo_rows(con, recipe.cellinfo_cg, recipe.cellinfo_ch)
        cellinfo_path = out_dir / f"{shard.stem}.cellInfo.txt"
        qc_path = out_dir / f"{shard.stem}.qc.tsv"
        write.write_cellinfo(cellinfo_path, rows)
        write.write_qc(qc_path, rows, shard.name)

        return {
            "shard": str(shard),
            "summary": result.summary,
            "cells_written": len(cells),
            "barcodes": len(rows),
            "h5": str(h5_path),
            "cellinfo": str(cellinfo_path),
            "qc": str(qc_path),
        }
    except Exception as e:
        # Custom exceptions here take a path or a dataset rather than their
        # formatted message, so pickling one back to the parent would nest the
        # message inside a second copy of itself. RuntimeError round-trips.
        raise RuntimeError(f"{type(e).__name__}: {e}") from None
    finally:
        con.close()


@click.command()
@click.option(
    "--recipe", "recipe_path",
    required=True,
    type=click.Path(exists=True, dir_okay=False),
    help="TOML recipe declaring the contexts, the cell barcode, the read filters and the outputs.",
)
@click.option(
    "--hits",
    default=None,
    help=(
        "Glob matching the alnbase hit-table parquet files, for example "
        "'calls_*_*.parquet'. Defaults to the `hits` key of the recipe's [input] section."
    ),
)
@click.option(
    "--out-dir", "-o",
    default=".",
    show_default=True,
    type=click.Path(file_okay=False),
    help="Directory the per-shard .h5, .cellInfo.txt and .qc.tsv files are written to.",
)
@click.option(
    "--unit",
    type=click.Choice([UNIT_FRAGMENT, UNIT_READ]),
    default=UNIT_FRAGMENT,
    show_default=True,
    help=(
        "What the read filter and the fragment counts apply to. 'fragment' groups "
        "mates by query name, so an overlapping pair contributes one call per "
        "position; 'read' treats each record separately."
    ),
)
@click.option(
    "--processes", "--procs", "-p",
    type=click.IntRange(min=1),
    default=1,
    show_default=True,
    help="Number of shards to aggregate at a time, each in its own process.",
)
@click.option(
    "--memory-budget",
    default=None,
    help=(
        "Total memory for the whole run, divided across workers and given to DuckDB "
        "as a per-worker limit (for example '32GB' with -p 4 gives each worker 8GB). "
        "Unset leaves DuckDB to its own default."
    ),
)
@click.option(
    "--threads-per-process",
    type=click.IntRange(min=1),
    default=1,
    show_default=True,
    help="DuckDB threads per worker process. Multiply by --processes for the total.",
)
@click.option(
    "--allow-split-cells",
    is_flag=True,
    default=False,
    help=(
        "Aggregate even if a cell's rows are spread across shards. The per-shard "
        "result is then partial for those cells, so the outputs would have to be "
        "merged afterwards; without this flag a spread cell is an error."
    ),
)
@click.option(
    "--reference", "-r", "reference_path",
    default=None,
    type=click.Path(exists=True, dir_okay=False),
    help=(
        "Reference FASTA to verify the coordinates against before anything is "
        "written: the run's contigs must be in it at the same lengths, and a "
        "sample of hit rows must hold the reference base at the position this "
        "command would write it to. Defaults to the `reference` key of the "
        "recipe's [input] section."
    ),
)
@click.option(
    "--verify-sites",
    type=click.IntRange(min=0),
    default=2000,
    show_default=True,
    help="Positions sampled for the reference check; 0 checks the contigs only.",
)
@click.option(
    "--verify-shards",
    type=click.IntRange(min=1),
    default=4,
    show_default=True,
    help=(
        "Shards the sample is drawn from, spread evenly across the run. A shifted "
        "coordinate is systematic, so a few shards settle it; each extra one is "
        "another pass over a column of a large file."
    ),
)
@click.option(
    "--allow-reference-mismatch",
    is_flag=True,
    default=False,
    help=(
        "Aggregate even when the reference check fails. The positions written are "
        "then known not to match the reference given, so this is for a run whose "
        "reference is a near relation of the one the reads were aligned to."
    ),
)
@click.option("--explain", is_flag=True, default=False, help="Describe what the recipe will do and exit.")
@click.option(
    "--compression", default="gzip", show_default=True,
    help="Compression algorithm for the written HDF5 datasets ('' or 'none' for no compression).",
)
@click.option(
    "--compression-opts", default="6", show_default=True,
    help="compression_opts passed to h5py.create_dataset.",
)
def alnbase2h5(
    recipe_path,
    hits,
    out_dir,
    unit,
    processes,
    memory_budget,
    threads_per_process,
    allow_split_cells,
    reference_path,
    verify_sites,
    verify_shards,
    allow_reference_mismatch,
    explain,
    compression,
    compression_opts,
):
    """Aggregate alnbase hit tables into per-shard Amethyst v2.0.0 H5 files.

    \b
    One H5, one premethyst-style cellInfo and one headed QC table are written per
    input shard, named after it. Positions are shifted to Amethyst's 1-based
    convention using the coordinate base the alnbase manifest declares, and the
    result is recorded in each file's /metadata/coordinate_base.

    \b
    Give --reference to check that convention against the genome before anything
    is written: the run's contigs must be in the FASTA at the same lengths, and a
    sample of positions must hold the base alnbase read there. A shift of one
    base is otherwise invisible, in this pipeline and in every one downstream.

    \b
    Example:
    facet alnbase2h5 --recipe cg_ch.toml --hits 'calls_*_*.parquet' -o h5/ -p 8 --memory-budget 32GB
    """
    from ..parse import CLIOptionsParser

    recipe = Recipe.load(recipe_path)
    if explain:
        click.echo(recipe.explain())
        return

    pattern = hits or recipe.hits
    if not pattern:
        raise click.UsageError(
            "No hit tables named. Pass --hits with a glob such as 'calls_*_*.parquet', "
            "or set `hits` in the recipe's [input] section."
        )

    compression, compression_opts = CLIOptionsParser().parse_h5py_compression(
        compression, compression_opts
    )

    dataset = HitDataset.open(pattern)
    logger.info(
        "{} shard(s) from {} alnbase run(s), {}-based positions, shifting by {}.",
        len(dataset.shards), len(dataset.manifests),
        dataset.coordinate_base, dataset.to_one_based,
    )

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    # Both pre-flight checks run before any output is written, and the reference
    # comes first because it is the cheaper of the two and rules out the fault
    # that would invalidate everything else.
    reference_path = reference_path or recipe.reference
    reference_check = None
    con = duckdb.connect()
    try:
        if reference_path:
            try:
                reference_check = verify.verify_reference(
                    con, dataset, reference_path,
                    sites=verify_sites,
                    max_shards=verify_shards,
                    strict=not allow_reference_mismatch,
                )
            except verify.VerifyError as e:
                raise click.ClickException(
                    f"The reference check failed, so nothing was written.\n{e}\n"
                    f"Pass --allow-reference-mismatch to aggregate anyway."
                ) from None
        else:
            logger.warning(
                "No reference given, so the coordinates were not verified. A "
                "one-base shift produces output that looks correct everywhere and "
                "is wrong at every position; pass --reference genome.fa to check a "
                "sample of positions against the reference before writing."
            )

        # The sharding invariant, measured against the data: the per-shard result
        # is only exact if each cell lives in exactly one shard.
        barcode = compile_barcode(recipe.barcode, dataset.columns)
        dataset.check_cells_are_shard_local(con, barcode, allow_merge=allow_split_cells)
    finally:
        con.close()

    per_worker_memory = None
    if memory_budget:
        per_worker_memory = _divide_memory(memory_budget, processes)
        logger.info(
            "Memory budget {} across {} worker(s): {} each.",
            memory_budget, processes, per_worker_memory
        )

    work = dict(
        hits=pattern,
        recipe_path=str(recipe_path),
        out_dir=str(out_dir),
        unit=unit,
        memory_limit=per_worker_memory,
        threads=threads_per_process,
        compression=compression,
        compression_opts=compression_opts,
        reference_check=reference_check,
    )

    results, failures = [], {}
    if processes > 1 and len(dataset.shards) > 1:
        # Spawn, not fork: DuckDB keeps its own thread pool and a forked child
        # inherits its locks without the threads that hold them.
        with cf.ProcessPoolExecutor(
            max_workers=processes,
            mp_context=multiprocessing.get_context("spawn"),
        ) as pool:
            futures = {
                pool.submit(aggregate_shard, str(shard), **work): shard
                for shard in dataset.shards
            }
            for future in cf.as_completed(futures):
                shard = futures[future]
                try:
                    results.append(future.result())
                except Exception as e:
                    failures[shard] = e
                    logger.error("Aggregation failed for {}: {}", shard, e)
    else:
        for shard in dataset.shards:
            try:
                results.append(aggregate_shard(str(shard), **work))
            except Exception as e:
                failures[shard] = e
                logger.error("Aggregation failed for {}: {}", shard, e)

    for result in sorted(results, key=lambda r: r["shard"]):
        logger.info("{} -> {} cells written", result["summary"], result["cells_written"])

    logger.info(
        "Aggregated {} of {} shard(s); {} barcode(s) in cellInfo, {} cell dataset group(s) written.",
        len(results), len(dataset.shards),
        sum(r["barcodes"] for r in results),
        sum(r["cells_written"] for r in results),
    )

    if failures:
        raise click.ClickException(
            f"Aggregation failed for {len(failures)} of {len(dataset.shards)} shards: "
            f"{', '.join(str(s) for s in failures)}. The other shards were written."
        )


def _divide_memory(budget: str, processes: int) -> str:
    """Split a total memory budget such as '32GB' into a per-worker limit.

    Resource settings name a total for the whole run, so that the run can be
    sized against the machine it is on rather than by multiplying in one's head.
    """
    text = budget.strip().upper().replace(" ", "")
    for suffix in ("KB", "MB", "GB", "TB", "KIB", "MIB", "GIB", "TIB", "B"):
        if text.endswith(suffix):
            number = text[: -len(suffix)]
            break
    else:
        number, suffix = text, "GB"
    try:
        total = float(number)
    except ValueError:
        raise click.UsageError(
            f"--memory-budget {budget!r} is not a size; write it as '32GB' or '512MB'."
        ) from None
    if total <= 0:
        raise click.UsageError(f"--memory-budget {budget!r} must be positive.")
    share = total / processes
    # DuckDB accepts a decimal here, but a whole number reads better in a log.
    return f"{share:.0f}{suffix}" if share >= 1 else f"{share * 1024:.0f}{'MB' if suffix == 'GB' else 'KB'}"
