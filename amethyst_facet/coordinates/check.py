"""Decide whether a file's positions are 0-based or 1-based, from a reference genome.

A methylation call sits on a cytosine in a known sequence context, and the
context is in the file: the name of the group the call is stored under. So
each position can be looked up in the reference twice, once as if positions
counted from 0 and once as if they counted from 1, and the context found there
compared with the context the file claims. The right base puts every call on
its context. The wrong one puts each call one base away, where only some
happen to land on the same context again.

A call can be on either strand. A plus-strand call is on a C followed by the
rest of the context. A minus-strand call is on a G in the reference, preceded
by the complement of the rest. Both count as a match, because Amethyst files
do not record the strand.

Amethyst itself expects 1-based positions (see `AMETHYST_USES`).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import h5py
import numpy as np
from loguru import logger

from .reference import PAD, Reference

AMETHYST_BASE = 1
REINDEX_MARKER = "reindex_in_progress"

# Context name (upper case) -> the cytosine and the bases after it, in IUPAC codes.
CONTEXT_PATTERNS = {
    "CG": "CG",
    "CPG": "CG",
    "CH": "CH",
    "CPH": "CH",
    "CHG": "CHG",
    "CHH": "CHH",
}

IUPAC = {
    "A": "A", "C": "C", "G": "G", "T": "T",
    "H": "ACT", "N": "ACGT", "R": "AG", "Y": "CT", "W": "AT", "S": "CG",
    "K": "GT", "M": "AC", "B": "CGT", "D": "AGT", "V": "ACG",
}
COMPLEMENT = {"A": "T", "C": "G", "G": "C", "T": "A"}

# Below this share of matching sites, neither base explains the file.
POOR_FIT = 0.9

# What in Amethyst depends on the base, for the warning. Each of these compares
# a call's position with coordinates that are 1-based and inclusive.
AMETHYST_USES = (
    "makeWindows(genes = ...) and makeWindows(promoter = TRUE): gene and promoter "
    "coordinates come from a GTF (1-based), matched as start <= pos <= end",
    "makeWindows(bed = ...): regions are matched as start <= pos <= end",
    "DMR and window coordinates that Amethyst reports (calcSmoothedWindows, testDMR, "
    "collapseDMR's gene annotation) are in the positions' own base, so they are one base "
    "off against a 1-based annotation",
)


def _table(letters: str) -> np.ndarray:
    table = np.zeros(256, dtype=bool)
    for letter in letters:
        table[ord(letter)] = True
    return table


def _pattern_tables(pattern: str) -> tuple[list[np.ndarray], list[np.ndarray]]:
    """Lookup tables for a context on the plus strand and on the minus strand.

    plus[k] says which reference bases are allowed k bases after the call.
    minus[k] says which are allowed k bases before it, for a call on the minus
    strand: the complement of the same code.
    """
    plus = [_table(IUPAC[code]) for code in pattern]
    minus = [_table("".join(COMPLEMENT[base] for base in IUPAC[code])) for code in pattern]
    return plus, minus


def count_matches(sequence: np.ndarray, positions: np.ndarray, base: int, pattern: str) -> int:
    """How many positions lie on `pattern`, if positions count from `base`.

    `sequence` is a chromosome as `Reference.get` returns it: padded with PAD
    bytes that match nothing, so a context running off either end is no match.
    """
    plus, minus = _pattern_tables(pattern)
    assert len(pattern) <= PAD
    length = len(sequence) - 2 * PAD
    index = positions.astype(np.int64) - base
    index = index[(index >= 0) & (index < length)]       # a position off the chromosome matches nothing
    if len(index) == 0:
        return 0
    at = index + PAD
    on_plus = np.ones(len(at), dtype=bool)
    on_minus = np.ones(len(at), dtype=bool)
    for k in range(len(pattern)):
        on_plus &= plus[k][sequence[at + k]]
        on_minus &= minus[k][sequence[at - k]]
    return int(np.count_nonzero(on_plus | on_minus))


@dataclass
class ContextTally:
    """Counts for one context of one file."""
    context: str
    pattern: str
    sites: int = 0                    # calls on chromosomes the reference has
    matches: dict[int, int] = field(default_factory=lambda: {0: 0, 1: 0})
    unplaced: int = 0                 # calls on chromosomes the reference lacks
    cells: int = 0
    cells_disagreeing: int = 0        # cells whose own best base differs from the file's
    cell_calls: list = field(default_factory=list)

    def fraction(self, base: int) -> float | None:
        return self.matches[base] / self.sites if self.sites else None


@dataclass
class FileReport:
    path: str
    tallies: list[ContextTally] = field(default_factory=list)
    skipped_contexts: list[str] = field(default_factory=list)
    missing_chromosomes: set[str] = field(default_factory=set)
    declared_base: int | None = None
    reindex_pending: bool = False
    cells_checked: int = 0
    cells_total: int = 0

    @property
    def sites(self) -> int:
        return sum(t.sites for t in self.tallies)

    def matches(self, base: int) -> int:
        return sum(t.matches[base] for t in self.tallies)

    def fraction(self, base: int) -> float | None:
        return self.matches(base) / self.sites if self.sites else None

    @property
    def call(self) -> int | None:
        """The base the positions are in, or None when the data cannot say."""
        return call_base(self.sites, self.matches(0), self.matches(1))

    @property
    def perfect(self) -> bool:
        call = self.call
        return call is not None and self.matches(call) == self.sites

    @property
    def poor_fit(self) -> bool:
        call = self.call
        return call is not None and self.matches(call) / self.sites < POOR_FIT


def call_base(sites: int, matches0: int, matches1: int) -> int | None:
    if sites == 0 or matches0 == matches1:
        return None
    return 0 if matches0 > matches1 else 1


def _observation_datasets(file: h5py.File):
    """Yield (context, barcode, dataset) for every dataset of single-base calls.

    Covers the v2 layout, /context/barcode/name, and the v1 layout, where
    /context/barcode is itself the dataset. Window datasets have no `pos`
    field and are passed over.
    """
    for context in file:
        if context == "metadata" or not isinstance(file[context], h5py.Group):
            continue
        for barcode, item in file[context].items():
            if isinstance(item, h5py.Dataset):
                if item.dtype.names and "pos" in item.dtype.names:
                    yield context, barcode, item
            elif isinstance(item, h5py.Group):
                for dataset in item.values():
                    if isinstance(dataset, h5py.Dataset) and dataset.dtype.names and "pos" in dataset.dtype.names:
                        yield context, barcode, dataset


def _chromosome_runs(chromosomes: np.ndarray):
    """(name, slice-or-mask) per chromosome. Rows are usually sorted, so try runs first."""
    if len(chromosomes) == 0:
        return
    change = np.flatnonzero(chromosomes[1:] != chromosomes[:-1]) + 1
    starts = np.concatenate([[0], change])
    ends = np.concatenate([change, [len(chromosomes)]])
    names = chromosomes[starts]
    if len(set(names.tolist())) == len(names):           # sorted: each chromosome is one run
        for name, start, end in zip(names, starts, ends):
            yield name, slice(int(start), int(end))
    else:
        for name in np.unique(chromosomes):
            yield name, chromosomes == name


def check_file(path: str | Path, reference: Reference, max_cells: int | None = None,
               only_contexts: tuple[str, ...] = ()) -> FileReport:
    """Tally context matches under both bases for the cells of one file."""
    report = FileReport(path=str(path))
    tallies: dict[str, ContextTally] = {}
    cells_seen: dict[str, set[str]] = {}
    with h5py.File(path, "r") as file:
        if "metadata" in file:
            report.reindex_pending = REINDEX_MARKER in file["metadata"].attrs
            if "coordinate_base" in file["metadata"]:
                report.declared_base = int(file["metadata/coordinate_base"][()])
        all_cells: set[str] = set()
        for context, barcode, dataset in _observation_datasets(file):
            all_cells.add(barcode)
            if only_contexts and context not in only_contexts:
                continue
            pattern = CONTEXT_PATTERNS.get(context.upper())
            if pattern is None:
                if context not in report.skipped_contexts:
                    report.skipped_contexts.append(context)
                continue
            seen = cells_seen.setdefault(context, set())
            if barcode not in seen and max_cells is not None and len(seen) >= max_cells:
                continue
            seen.add(barcode)
            tally = tallies.setdefault(context, ContextTally(context, pattern))

            data = dataset[()]
            cell_sites, cell_matches = 0, {0: 0, 1: 0}
            for name, rows in _chromosome_runs(data["chr"]):
                positions = data["pos"][rows]
                label = name.decode() if isinstance(name, bytes) else str(name)
                sequence = reference.get(label)
                if sequence is None:
                    tally.unplaced += len(positions)
                    report.missing_chromosomes.add(label)
                    continue
                cell_sites += len(positions)
                for base in (0, 1):
                    cell_matches[base] += count_matches(sequence, positions, base, pattern)
            tally.sites += cell_sites
            for base in (0, 1):
                tally.matches[base] += cell_matches[base]
            tally.cells += 1
            tally.cell_calls.append(call_base(cell_sites, cell_matches[0], cell_matches[1]))
        report.cells_total = len(all_cells)
    report.tallies = list(tallies.values())
    report.cells_checked = len(set().union(*cells_seen.values())) if cells_seen else 0
    file_call = report.call
    for tally in report.tallies:
        tally.cells_disagreeing = sum(1 for call in tally.cell_calls if call is not None and call != file_call)
    return report


def percent(fraction: float | None) -> str:
    if fraction is None:
        return "n/a"
    if fraction == 1:
        return "100%"
    # Never round an imperfect match up to 100%.
    return f"{min(fraction * 100, 99.99):.2f}%"


def describe(report: FileReport) -> list[str]:
    """The report for one file, as lines of text."""
    lines = [f"{report.path}"]
    if report.reindex_pending:
        lines.append(
            "  WARNING: a 'facet reindex' on this file did not finish. Some of its datasets are "
            "shifted and some are not. Restore the file from its source."
        )
    if not report.tallies or report.sites == 0:
        lines.append("  No sites could be checked.")
    for tally in report.tallies:
        if tally.sites == 0:
            lines.append(f"  {tally.context}: no sites on chromosomes of the reference")
            continue
        lines.append(
            f"  {tally.context}: {tally.sites:,} sites in {tally.cells:,} cells; on a {tally.pattern} context "
            f"if 0-based: {tally.matches[0]:,} ({percent(tally.fraction(0))}), "
            f"if 1-based: {tally.matches[1]:,} ({percent(tally.fraction(1))})"
        )
        if tally.cells_disagreeing:
            lines.append(f"    {tally.cells_disagreeing:,} of {tally.cells:,} cells fit the other base better than the file does")
    if report.skipped_contexts:
        lines.append(f"  not checked (no known sequence context): {', '.join(report.skipped_contexts)}")
    if report.missing_chromosomes:
        unplaced = sum(t.unplaced for t in report.tallies)
        some = ", ".join(sorted(report.missing_chromosomes)[:5])
        more = "" if len(report.missing_chromosomes) <= 5 else f" and {len(report.missing_chromosomes) - 5} more"
        lines.append(f"  {unplaced:,} sites are on chromosomes the reference does not have ({some}{more}); they were left out")
    if report.cells_checked < report.cells_total:
        lines.append(f"  checked {report.cells_checked:,} of {report.cells_total:,} cells")

    call = report.call
    if report.sites == 0:
        lines.append("  CALL: undetermined")
    elif call is None:
        lines.append(
            f"  CALL: undetermined. Both bases match equally often ({percent(report.fraction(0))})."
        )
    elif report.perfect:
        lines.append(f"  CALL: {call}-based. All {report.sites:,} sites match their context with {call}-based positions (100%).")
    else:
        other = 1 - call
        lines.append(
            f"  CALL: {call}-based, not a perfect match: {percent(report.fraction(call))} of {report.sites:,} sites "
            f"match with {call}-based positions, {percent(report.fraction(other))} with {other}-based."
        )
        if report.poor_fit:
            lines.append(
                f"  WARNING: fewer than {POOR_FIT:.0%} of sites match under either base. This reference is "
                f"probably not the one the calls were made against, so the call is not reliable."
            )
    lines.append("  " + describe_declaration(report))
    return lines


def describe_declaration(report: FileReport) -> str:
    """Whether the base the file declares in /metadata/coordinate_base is the base of its data."""
    declared, call = report.declared_base, report.call
    if declared is None:
        return "METADATA: the file declares no /metadata/coordinate_base."
    if call is None or report.poor_fit:
        return f"METADATA: the file declares /metadata/coordinate_base={declared}. The data could not confirm it."
    if declared == call:
        return f"METADATA: the file declares /metadata/coordinate_base={declared}, and the data confirm it."
    return (
        f"METADATA: WARNING: the file declares /metadata/coordinate_base={declared}, "
        f"but its positions are {call}-based."
    )


def declaration_wrong(report: FileReport) -> bool:
    return (
        report.declared_base is not None and report.call is not None
        and not report.poor_fit and report.declared_base != report.call
    )


def reindex_command(paths: list[str], shift: int, declare: int) -> str:
    import shlex
    return f"facet reindex --shift {shift} --declare-base {declare} " + " ".join(shlex.quote(p) for p in paths)


def amethyst_warning(reports: list[FileReport], expected: int = AMETHYST_BASE) -> list[str]:
    """Lines warning about files Amethyst would misread, with the command that fixes them."""
    wrong = [r for r in reports if r.call is not None and r.call != expected and not r.poor_fit and not r.reindex_pending]
    # Positions already in the expected base, under a declaration that says otherwise.
    mislabelled = [r for r in reports if declaration_wrong(r) and r.call == expected and not r.reindex_pending]
    lines = []
    if mislabelled:
        lines += [
            "",
            f"WARNING: {len(mislabelled)} file(s) hold {expected}-based positions but declare another base in "
            f"/metadata/coordinate_base.",
            "To correct the declaration (positions are not changed):",
            "",
            "  " + reindex_command([r.path for r in mislabelled], 0, expected),
        ]
    if not wrong:
        return lines
    found = wrong[0].call
    lines += [
        "",
        f"WARNING: {len(wrong)} file(s) hold {found}-based positions, and Amethyst expects {expected}-based.",
        "These parts of Amethyst compare a call's position with 1-based coordinates:",
    ]
    lines += [f"  - {use}" for use in AMETHYST_USES]
    lines += [
        "A call on the first or last base of a region is assigned to the wrong side of it, and reported "
        "coordinates are one base off. Windows made by 'facet agg' and Amethyst's fixed-size windows are "
        "consistent within a file in either base.",
        "",
        f"To make the positions {expected}-based (this rewrites the files in place; see 'facet reindex --help'):",
        "",
        "  " + reindex_command([r.path for r in wrong], expected - found, expected),
    ]
    return lines
