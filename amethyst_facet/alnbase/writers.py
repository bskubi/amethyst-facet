"""Amethyst formats, written from an alnbase_agg product.

This is the seam between the two packages. alnbase_agg compiles a recipe into one
DuckDB query and hands over a relation; facet owns the Amethyst H5 format -- it
also converts, windows and deletes those files -- so facet is what turns that
relation into one. Neither package holds a second implementation of the other's
job, and a new output format never means releasing alnbase.

Registration happens on import, and the entry point in `pyproject.toml` is what
makes `alnbase-agg run` find these writers without the user having to know which
package supplies them.

Two things about the H5 are worth saying out loud, because both are silent when
wrong:

*Row order.* Amethyst records only the first row index and the row count for each
chromosome and then reads that one contiguous block, so every dataset must be
ordered by chromosome and then position. The generated SQL orders the product that
way, and this writer streams it in that order rather than sorting again -- so
`_flush` refuses a cell it has already written, which is what a reordering
upstream would look like from here.

*Coordinates.* alnbase hit tables declare their own base in their manifest and
Amethyst is 1-based; the shift is applied once, in the generated SQL, from the
declared base rather than from a hardcoded `+1`. What arrives here is already
1-based, and the file records that in `/metadata/coordinate_base` so a later
reader need not take it on trust.
"""

from __future__ import annotations

from pathlib import Path

import h5py
import numpy as np
from loguru import logger

from alnbase_agg.writers import WriterError, register

from amethyst_facet.h5.dataset import observations_v2_dtype, sized_dtype

from .write import Provenance, write_cellinfo, write_metadata

# Rows fetched per call while streaming a product. The buffer that matters is one
# cell's worth of rows, which this only has to be small enough not to overshoot.
BATCH = 100_000


def _provenance(ctx) -> Provenance:
    run_id = getattr(ctx.manifest, "run_id", None)
    return Provenance(
        recipe=Path(getattr(ctx.recipe, "source", "recipe")).name,
        run_ids=(run_id,) if run_id else (),
        # Only present when alnbase-agg checked the coordinates against a
        # reference. An unverified file must carry no marker saying it was
        # verified, so this stays None rather than becoming a hopeful default.
        reference_check=getattr(ctx, "reference_check", None),
    )


def _indices(relation, needed: list[str], fmt: str) -> dict[str, int]:
    """Column positions, with a message naming the product when one is missing."""
    columns = list(relation.columns)
    missing = [name for name in needed if name not in columns]
    if missing:
        raise WriterError(
            f"the {fmt} writer needs column(s) {', '.join(missing)}, which this "
            f"product does not have. It has: {', '.join(columns)}."
        )
    return {name: columns.index(name) for name in needed}


def _contexts(options: dict, product, fmt: str) -> list[str]:
    wanted = options.get("contexts")
    if wanted is None:
        return list(product.contexts)
    if isinstance(wanted, str):
        wanted = [wanted]
    unknown = [name for name in wanted if name not in product.contexts]
    if unknown:
        raise WriterError(
            f"[output.{product.name}.{fmt}] `contexts` names "
            f"{', '.join(unknown)}, which this output does not count "
            f"(it counts {', '.join(product.contexts)})."
        )
    return list(wanted)


# ---------------------------------------------------------------------------
# Amethyst H5
# ---------------------------------------------------------------------------


@register("amethyst-h5")
def write_amethyst_h5(relation, options: dict, ctx) -> None:
    """One `/context/barcode/NAME` dataset per cell per context.

    A cell with no observation in a context gets no dataset for it, which is how
    premethyst-derived files read. A product with no rows at all still gets a
    file, holding only `/metadata`: an empty result is a result, and a missing
    file is indistinguishable from a crash.
    """
    product = ctx.product
    if tuple(product.by) != ("cell", "site"):
        by = ", ".join(product.by)
        hint = (
            "This writer writes base-resolution datasets, and `facet agg` computes "
            "window datasets from one of those -- including the sliding windows a "
            "recipe cannot express. Aggregating the windows here instead would mean "
            "two implementations of Amethyst's window layout."
            if "window" in product.by
            else "An Amethyst base-resolution dataset is one cell's positions, so "
            'the product has to be by = ["cell", "site"].'
        )
        raise WriterError(
            f"[output.{product.name}.amethyst-h5] is over a product grouped by "
            f"{by}. {hint}"
        )

    contexts = _contexts(options, product, "amethyst-h5")
    name = str(options.get("dataset", "1"))
    compression = options.get("compression", "gzip")
    if compression in ("", "none", None):
        compression, compression_opts = None, None
    else:
        compression_opts = options.get("compression_opts", 6)
        if isinstance(compression_opts, str) and compression_opts.isdigit():
            compression_opts = int(compression_opts)

    idx = _indices(
        relation,
        ["cell", "chr", "pos"]
        + [f"{c}_{state}" for c in contexts for state in ("c", "t")],
        "amethyst-h5",
    )
    pairs = {c: (idx[f"{c}_c"], idx[f"{c}_t"]) for c in contexts}
    path = Path(options["path"])
    written = cells = 0

    with h5py.File(path, "w") as file:
        write_metadata(file, _provenance(ctx))
        done: set[str] = set()
        current: str | None = None
        buffers: dict[str, list[tuple]] = {c: [] for c in contexts}

        def flush() -> int:
            nonlocal buffers
            if current is None:
                return 0
            if current in done:
                raise WriterError(
                    f"cell {current!r} appears twice in {product.name}, which means "
                    f"the rows did not arrive grouped by cell. This writer streams "
                    f"them in the order the query produced, so a dataset cannot be "
                    f"written in two pieces."
                )
            done.add(current)
            count = 0
            for context, rows in buffers.items():
                if not rows:
                    continue
                chroms = [row[0] for row in rows]
                data = np.array(
                    [(chrom.encode(), pos, c, t) for chrom, pos, c, t in rows],
                    dtype=sized_dtype(observations_v2_dtype, chroms),
                )
                file.create_dataset(
                    f"/{context}/{current}/{name}",
                    data=data,
                    compression=compression,
                    compression_opts=compression_opts,
                )
                count += 1
            buffers = {c: [] for c in contexts}
            return count

        while True:
            batch = relation.fetchmany(BATCH)
            if not batch:
                break
            for row in batch:
                cell = row[idx["cell"]]
                if cell != current:
                    written += flush()
                    cells += 1
                    current = cell
                chrom, pos = row[idx["chr"]], row[idx["pos"]]
                for context, (ci, ti) in pairs.items():
                    c, t = row[ci], row[ti]
                    if c or t:
                        # A position no read covered in this context is not an
                        # observation of zero methylation; it is not an
                        # observation, and Amethyst counts rows.
                        buffers[context].append((chrom, pos, c, t))
        written += flush()

    logger.info(
        "Wrote {} dataset(s) for {} cell(s) across {} context(s) to {}, with "
        "1-based positions recorded in /metadata/coordinate_base.",
        written, cells, len(contexts), path,
    )


# ---------------------------------------------------------------------------
# premethyst cellInfo
# ---------------------------------------------------------------------------


@register("premethyst-cellinfo")
def write_premethyst_cellinfo(relation, options: dict, ctx) -> None:
    """premethyst's ten positional columns, one row per cell.

    Every cell gets a row, including cells the recipe's own filters left with
    nothing to show, so that a threshold can be revisited without re-aggregating.

    Two columns mean something slightly different from premethyst's, and the
    difference is deliberate:

    `cov` counts calls while `cg_cov` and `ch_cov` count distinct positions
    covered, which is what premethyst counts in each -- hence the product's
    `positions = true`, because at this grain the two are not the same number.

    `xpct_m` (column 10) holds the number of reads this run's read filter
    rejected. In premethyst that column ends up counting reads with no CH call at
    all, which it discards too; here those reads are kept on purpose, so the
    informative count is the filter's.
    """
    product = ctx.product
    if tuple(product.by) != ("cell",):
        raise WriterError(
            f"[output.{product.name}.premethyst-cellinfo] is over a product grouped "
            f"by {', '.join(product.by)}. A cellInfo table is one row per cell, so "
            f'the product has to be by = ["cell"].'
        )
    if not (product.units and product.positions):
        missing = " and ".join(
            k for k, v in (("units", product.units), ("positions", product.positions))
            if not v
        )
        raise WriterError(
            f"[output.{product.name}] needs `{missing} = true` for a cellInfo table: "
            f"`units` counts the cell's reads (columns 7 to 10) and `positions` "
            f"counts the positions it covered (columns 3 and 5, which are not the "
            f"same as its call counts)."
        )

    cg = options.get("cg", "CG" if "CG" in product.contexts else None)
    ch = options.get("ch", "CH" if "CH" in product.contexts else None)
    for key, name in (("cg", cg), ("ch", ch)):
        if name is not None and name not in product.contexts:
            raise WriterError(
                f"[output.{product.name}.premethyst-cellinfo] `{key}` names context "
                f"{name!r}, which this output does not count (it counts "
                f"{', '.join(product.contexts)})."
            )
    if cg is None and ch is None:
        raise WriterError(
            f"[output.{product.name}.premethyst-cellinfo] has no context to report. "
            f"cellInfo's columns are positional, so say which of "
            f"{', '.join(product.contexts)} fills each pair, with `cg` and `ch`."
        )

    needed = ["cell", "units", "pairs", "singles", "rejected"]
    for name in (cg, ch):
        if name:
            needed += [f"{name}_c", f"{name}_t", f"{name}_positions"]
    idx = _indices(relation, needed, "premethyst-cellinfo")

    def counts(row, name):
        if name is None:
            return 0, 0, 0
        return (
            row[idx[f"{name}_c"]],
            row[idx[f"{name}_t"]],
            row[idx[f"{name}_positions"]],
        )

    rows = []
    for row in relation.fetchall():
        cg_c, cg_t, cg_cov = counts(row, cg)
        ch_c, ch_t, ch_cov = counts(row, ch)
        rows.append((
            row[idx["cell"]],
            (cg_c + cg_t) + (ch_c + ch_t),
            cg_cov,
            100.0 * cg_c / (cg_c + cg_t) if (cg_c + cg_t) else 0.0,
            ch_cov,
            100.0 * ch_c / (ch_c + ch_t) if (ch_c + ch_t) else 0.0,
            row[idx["units"]],
            row[idx["pairs"]],
            row[idx["singles"]],
            row[idx["rejected"]],
        ))

    write_cellinfo(options["path"], rows)
    logger.info("Wrote {} cellInfo row(s) to {}.", len(rows), options["path"])
