"""What an Amethyst file says about itself, and premethyst's cellInfo.

The writers in `writers.py` turn an alnbase_agg product into files; this module
holds the two pieces of that which are about the formats rather than about the
rows: the `/metadata` an Amethyst file carries, and the ten positional columns of
a premethyst cellInfo.

*Coordinates.* alnbase hit tables declare their own base in their manifest and
Amethyst is 1-based. The shift is applied once, in the SQL alnbase_agg generates,
from the declared base rather than from a hardcoded `+1`; what reaches a writer is
already 1-based, and the file records that in `/metadata/coordinate_base` so a
later reader need not take it on trust. Files written by other tools have no such
dataset, so its absence is never an error -- `check_coordinate_base` warns.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

import h5py
from loguru import logger

import amethyst_facet as fct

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
