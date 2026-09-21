"""The output side: an Amethyst v2 H5 per shard, and a premethyst cellInfo.

Both files are written from the same materialised tables (`site_t`, `cell_ctx`,
`cell_unit`) that `ShardAggregator.run` leaves in the connection, so the H5 and
the cellInfo row for a cell cannot disagree about that cell.

Two things about the H5 are worth saying out loud, because both are silent when
wrong:

*Row order.* Amethyst records only the first row index and the row count for each
chromosome and then reads that one contiguous block, so every dataset is ordered
by chromosome and then position. DuckDB compares strings bytewise, which is the
same order numpy gives the fixed-width byte strings the file holds.

*Coordinates.* alnbase hit tables are 0-based and say so in their manifest;
Amethyst is 1-based. The shift is applied once, in the aggregation, from the
`coordinate_base` the manifest declares rather than from a hardcoded `+1`, and
the result is then recorded in the file as `/metadata/coordinate_base` so that a
later reader need not take it on trust. Files written by other tools will not
have that dataset, so its absence is not an error anywhere.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

import h5py
import numpy as np
from loguru import logger

import amethyst_facet as fct
from amethyst_facet.h5.dataset import observations_v2_dtype, sized_dtype

# The coordinate convention of what we write, not of what we read.
AMETHYST_COORDINATE_BASE = 1

# premethyst's cellInfo, in order. Written without a header, because Amethyst's
# addCellInfo names the columns positionally.
CELLINFO_COLUMNS = (
    "cell_id",
    "cov",
    "cg_cov",
    "mcg_pct",
    "ch_cov",
    "mch_pct",
    "n_frag",
    "n_pair",
    "n_single",
    "xpct_m",
)


@dataclass(frozen=True)
class Provenance:
    """What made this file, recorded in /metadata so a result can be traced."""

    recipe: str
    run_ids: tuple[str, ...] = ()
    coordinate_base: int = AMETHYST_COORDINATE_BASE
    # What the reference check found, when one was asked for. Recorded in the
    # file because the evidence that these coordinates were verified is worth
    # more beside the data than in a terminal that has since been closed.
    reference_check: str | None = None

    def datasets(self) -> dict[str, object]:
        out = {
            "version": fct.h5.version,
            "coordinate_base": self.coordinate_base,
            "written_by": f"amethyst-facet {_facet_version()}",
            "recipe": self.recipe,
            "alnbase_run_ids": ",".join(self.run_ids),
        }
        if self.reference_check:
            out["reference_check"] = self.reference_check
        return out


def _facet_version() -> str:
    from amethyst_facet.cli.commands.version import get_version

    return get_version()


def write_metadata(file: h5py.File, provenance: Provenance) -> None:
    """Write /metadata, including the coordinate convention of the positions."""
    for name, value in provenance.datasets().items():
        path = f"/metadata/{name}"
        if path in file:
            del file[path]
        file.create_dataset(path, data=value)


def read_coordinate_base(path: str | Path) -> int | None:
    """The coordinate base an Amethyst file declares, or None if it does not.

    None means "not stated", not "wrong": premethyst, ScaleMethyl and earlier
    versions of facet write no such dataset, and most files in existence have
    none. Callers warn on None and never fail on it.
    """
    if not Path(path).exists():
        return None
    try:
        with h5py.File(path, "r") as file:
            if "/metadata/coordinate_base" not in file:
                return None
            return int(file["/metadata/coordinate_base"][()])
    except Exception as e:
        logger.debug("Could not read /metadata/coordinate_base from {}: {}", path, e)
        return None


def check_coordinate_base(path: str | Path, expected: int = AMETHYST_COORDINATE_BASE) -> None:
    """Warn, never fail, about a file's declared coordinate convention."""
    base = read_coordinate_base(path)
    if base is None:
        logger.warning(
            "{} does not declare /metadata/coordinate_base, so its positions are "
            "assumed to be {}-based as Amethyst expects. Files written by "
            "premethyst, ScaleMethyl or facet before 1.3.0 carry no such marker.",
            path, expected
        )
    elif base != expected:
        logger.warning(
            "{} declares /metadata/coordinate_base={}, but {}-based positions were "
            "expected. Its positions are shifted by {} relative to this data.",
            path, base, expected, expected - base
        )


def write_h5(
    con,
    path: str | Path,
    cells: Iterable[str],
    contexts: Iterable[str],
    provenance: Provenance,
    compression: str | None = "gzip",
    compression_opts: object = 6,
) -> int:
    """Write /context/barcode/1 for each cell, from the connection's `site_t`.

    Returns the number of datasets written. A shard whose cells all fell below
    the read threshold still gets a file, holding only /metadata: an empty
    output is a result, and a missing file is indistinguishable from a crash.
    """
    path = Path(path)
    cells = list(cells)
    contexts = list(contexts)
    written = 0

    with h5py.File(path, "w") as file:
        write_metadata(file, provenance)

        for context in contexts:
            for cell in cells:
                rows = con.execute(
                    """
                    SELECT chr, pos, c, t FROM site_t
                    WHERE ctx = ? AND cell = ?
                    ORDER BY chr, pos
                    """,
                    [context, cell],
                ).fetchall()
                if not rows:
                    # A cell with no observation in this context gets no dataset,
                    # matching how premethyst-derived files omit empty contexts.
                    continue

                chroms = [row[0] for row in rows]
                data = np.array(
                    [(chrom.encode(), pos, c, t) for chrom, pos, c, t in rows],
                    dtype=sized_dtype(observations_v2_dtype, chroms),
                )
                file.create_dataset(
                    f"/{context}/{cell}/1",
                    data=data,
                    compression=compression,
                    compression_opts=compression_opts,
                )
                written += 1

    logger.info(
        "Wrote {} dataset(s) for {} cell(s) across {} context(s) to {}, with "
        "{}-based positions recorded in /metadata/coordinate_base.",
        written, len(cells), len(contexts), path, provenance.coordinate_base
    )
    return written


def cellinfo_rows(con, cellinfo_cg: str | None, cellinfo_ch: str | None) -> list[tuple]:
    """premethyst's ten cellInfo columns, one row per barcode.

    Every barcode gets a row, including those left out of the H5 by min_reads, so
    that the threshold can be revisited without re-running and so QC plots see
    the barcodes that were dropped.

    Two columns differ in meaning from premethyst's, unavoidably:

    `cov` and the per-context `*_cov` columns count what premethyst counts --
    calls for `cov`, distinct positions for `cg_cov` and `ch_cov`.

    `xpct_m` (column 10) holds the number of fragments this run's read filter
    rejected. In premethyst the same column ends up counting fragments with no CH
    call at all, which it also discards; here those fragments are kept on
    purpose, so the count that is actually informative is the filter's.
    """
    def context_expr(name: str | None, column: str) -> str:
        if name is None:
            return "0"
        return f"coalesce(max(CASE WHEN ctx = '{name}' THEN {column} END), 0)"

    return con.execute(
        f"""
        WITH ctx AS (
            SELECT cell,
                   {context_expr(cellinfo_cg, 'obs')}   AS cg_obs,
                   {context_expr(cellinfo_cg, 'met')}   AS cg_met,
                   {context_expr(cellinfo_cg, 'sites')} AS cg_sites,
                   {context_expr(cellinfo_ch, 'obs')}   AS ch_obs,
                   {context_expr(cellinfo_ch, 'met')}   AS ch_met,
                   {context_expr(cellinfo_ch, 'sites')} AS ch_sites
            FROM cell_ctx GROUP BY cell
        )
        SELECT u.cell,
               coalesce(c.cg_obs, 0) + coalesce(c.ch_obs, 0),
               coalesce(c.cg_sites, 0),
               coalesce(c.cg_met * 100.0 / nullif(c.cg_obs, 0), 0.0),
               coalesce(c.ch_sites, 0),
               coalesce(c.ch_met * 100.0 / nullif(c.ch_obs, 0), 0.0),
               u.n_frag, u.n_pair, u.n_single, u.n_reject
        FROM cell_unit u LEFT JOIN ctx c USING (cell)
        ORDER BY u.cell
        """
    ).fetchall()


def write_cellinfo(path: str | Path, rows: Iterable[tuple], append: bool = False) -> int:
    """Write premethyst's ten tab-separated columns, with no header.

    Amethyst's addCellInfo names the columns by position and only names the
    first N when the count is not one it recognises, so the column count is part
    of the format and must stay at ten.
    """
    rows = list(rows)
    with open(path, "a" if append else "w") as out:
        for cell, cov, cg_cov, mcg_pct, ch_cov, mch_pct, n_frag, n_pair, n_single, xpct_m in rows:
            out.write(
                f"{cell}\t{cov}\t{cg_cov}\t{mcg_pct:.2f}\t{ch_cov}\t{mch_pct:.2f}\t"
                f"{n_frag}\t{n_pair}\t{n_single}\t{xpct_m}\n"
            )
    return len(rows)


def write_qc(path: str | Path, rows: Iterable[tuple], shard: str, append: bool = False) -> int:
    """A headed companion to cellInfo, for people rather than for Amethyst.

    cellInfo has to stay at premethyst's ten positional columns, which leaves no
    room to say which shard a barcode came from or how the read filter treated
    it. This file has a header, so columns can be added to it freely.
    """
    rows = list(rows)
    exists = Path(path).exists()
    with open(path, "a" if append else "w") as out:
        if not (append and exists):
            out.write("\t".join(CELLINFO_COLUMNS) + "\tshard\n")
        for row in rows:
            fields = [f"{f:.2f}" if isinstance(f, float) else str(f) for f in row]
            out.write("\t".join(fields) + f"\t{shard}\n")
    return len(rows)
