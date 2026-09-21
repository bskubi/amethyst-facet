"""The input side: shards, their manifests, and the cell key.

alnbase writes a run as `{stem}_{worker}_{shard}.parquet` plus a
`{stem}.manifest.json`, and the manifest exists only for a run that finished. So
the manifest is not decoration here: it is how this package tells a complete run
from a half-written one, and a glob alone cannot do that. The alnbase
documentation warns that a glob can also pick up shards left behind by an
*earlier*, wider run, which would double-count cells silently, so files found on
disk are reconciled against the manifest rather than trusted.

The other job of this module is the cell key. `barcode = "{XB}"` is a format
string over parquet columns, compiled to SQL so that `"{RG}.{CB}"` works as
naturally. Whether the run's sharding actually puts each cell in one file is then
*measured* rather than inferred from the partition key, because that invariant is
what makes per-shard aggregation exact, and it is cheap to check directly.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path

from .recipe import RecipeError

# `{stem}_{worker}_{shard}.{ext}`, the only naming alnbase uses for hit tables.
SHARD_RE = re.compile(r"^(?P<stem>.+)_(?P<worker>\d+)_(?P<shard>\d+)(?P<ext>\.[^.]*)?$")

# The hit columns alnbase always writes, whatever record fields were selected.
HIT_COLUMNS = ("shard", "record_id", "name", "off_5p", "off_3p", "refr_pos", "qual")


class HitError(Exception):
    """A problem with the input files, as opposed to with the recipe."""


# ---------------------------------------------------------------------------
# manifests
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Manifest:
    """One alnbase run's manifest, reduced to what aggregation needs."""

    path: Path
    run_id: str
    format_version: str
    coordinate_base: int
    partition_by: tuple[str, ...]
    fields: tuple[str, ...]
    files: tuple[Path, ...]
    rows: tuple[int, ...]
    contigs: tuple[str, ...]
    only_hits: bool
    # Every `@SQ` contig with its length, which is what makes a reference FASTA
    # checkable exactly rather than by sampling; see `verify.check_contigs`.
    contig_lengths: dict[str, int] = field(default_factory=dict)
    # The reference index the run itself read, as given on its command line.
    reference: str | None = None

    @classmethod
    def load(cls, path: str | Path) -> "Manifest":
        path = Path(path)
        try:
            doc = json.loads(path.read_text())
        except FileNotFoundError:
            raise HitError(f"no manifest at {path}") from None
        except json.JSONDecodeError as exc:
            raise HitError(f"{path}: not readable as JSON ({exc})") from None

        try:
            out = doc["output"]
            files = tuple(path.parent / name for name in out["files"])
            # Recorded as a string in the parquet footer and as a number in the
            # JSON, depending on version; both spellings mean the same thing.
            base = int(doc.get("coordinate_base", 0))
        except (KeyError, TypeError, ValueError) as exc:
            raise HitError(
                f"{path}: does not look like an alnbase run manifest ({exc})"
            ) from None

        return cls(
            path=path,
            run_id=doc.get("run_id", ""),
            format_version=str(doc.get("format_version", "")),
            coordinate_base=base,
            # `--partition-by CB:Z` becomes the column `CB`; the type code is
            # part of the tag spelling, not of the column name.
            partition_by=tuple(
                p.split(":", 1)[0] for p in (out.get("partition_by") or [])
            ),
            fields=tuple(out.get("fields") or ()),
            files=files,
            rows=tuple(doc.get("result", {}).get("rows") or ()),
            contigs=tuple(c["name"] for c in doc.get("contigs") or ()),
            only_hits=bool(out.get("only_hits", False)),
            contig_lengths={
                c["name"]: int(c.get("length") or 0)
                for c in doc.get("contigs") or ()
            },
            reference=doc.get("reference"),
        )

    @property
    def stem(self) -> str:
        return self.path.name[: -len(".manifest.json")]


def manifest_for(shard: Path) -> Path:
    """The manifest a shard file belongs to, by alnbase's naming."""
    match = SHARD_RE.match(shard.name)
    if not match:
        raise HitError(
            f"{shard.name} is not named like an alnbase hit table "
            f"({{stem}}_{{worker}}_{{shard}}.parquet), so its run manifest cannot "
            f"be found"
        )
    return shard.parent / f"{match.group('stem')}.manifest.json"


# ---------------------------------------------------------------------------
# the cell key
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Barcode:
    """A compiled cell key: the SQL that builds it and the columns it reads."""

    fmt: str
    sql: str
    columns: tuple[str, ...]

    @property
    def defined_sql(self) -> str:
        """True for rows where every column the barcode needs has a value.

        Worth being explicit about, because DuckDB's `concat` skips NULLs: a
        record with no barcode tag would otherwise quietly join whichever cell
        its remaining fields spell, instead of being counted as unassigned.
        """
        if not self.columns:
            return "TRUE"
        return " AND ".join(f'"{c}" IS NOT NULL' for c in self.columns)


_PLACEHOLDER_RE = re.compile(r"\{([^{}]*)\}")


def compile_barcode(fmt: str, available: dict[str, str]) -> Barcode:
    """Compile `"{RG}.{CB}"` into SQL over the shard's columns.

    Literal text between placeholders is kept as written, so separators and
    prefixes need no escaping by the user. Every placeholder must name a real
    column; a missing one is reported with the columns that do exist, since the
    usual cause is a tag that was not carried into the hit table with `-F`.
    """
    pieces: list[str] = []
    used: list[str] = []
    last = 0
    for match in _PLACEHOLDER_RE.finditer(fmt):
        name = match.group(1).strip()
        if not name:
            raise RecipeError(
                f"barcode {fmt!r} has an empty {{}}; put a column name in it"
            )
        if name not in available:
            raise RecipeError(
                f"barcode {fmt!r} uses column {name!r}, which the hit table does "
                f"not have. Columns present: {', '.join(sorted(available))}. A "
                f"cell barcode tag has to be selected when the hits are written, "
                f"for example `alnbase query -F {name}:Z ...`"
            )
        literal = fmt[last : match.start()]
        if literal:
            pieces.append("'" + literal.replace("'", "''") + "'")
        # Cast rather than assume: a barcode held in a numeric column is unusual
        # but legal, and concat of a non-VARCHAR is a needless error.
        pieces.append(f'CAST("{name}" AS VARCHAR)')
        if name not in used:
            used.append(name)
        last = match.end()
    tail = fmt[last:]
    if tail:
        pieces.append("'" + tail.replace("'", "''") + "'")

    if not used:
        raise RecipeError(
            f"barcode {fmt!r} names no column, so every read would land in one "
            f'cell. Write it over columns, such as "{{XB}}"'
        )

    sql = pieces[0] if len(pieces) == 1 else "concat(" + ", ".join(pieces) + ")"
    return Barcode(fmt=fmt, sql=sql, columns=tuple(used))


# ---------------------------------------------------------------------------
# the dataset
# ---------------------------------------------------------------------------


@dataclass
class HitDataset:
    """A complete set of hit-table shards, with the manifests that vouch for them."""

    shards: tuple[Path, ...]
    manifests: tuple[Manifest, ...]
    columns: dict[str, str]
    coordinate_base: int
    contigs: tuple[str, ...]

    @property
    def to_one_based(self) -> int:
        """What to add to a hit coordinate to make it 1-based.

        alnbase's hit tables are 0-based (`coordinate_base` in the manifest),
        while premethyst `.cov` files, Amethyst H5 positions and every downstream
        reader are 1-based. The offset is read from the manifest rather than
        hardcoded, so a future run that records a different base is converted
        correctly instead of silently shifted.
        """
        return 1 - self.coordinate_base

    @classmethod
    def open(
        cls,
        inputs: "str | Path | list[str | Path]",
        con=None,
    ) -> "HitDataset":
        """Find the shards named by a path, directory or glob, and vouch for them.

        Several runs can be combined -- a pipeline that splits its barcodes and
        runs alnbase per chunk produces one manifest per chunk -- provided they
        agree on the schema and the coordinate base.
        """
        paths = cls._discover(inputs)
        if not paths:
            raise HitError(f"no parquet shards matched {inputs!r}")

        # Group by manifest, then insist each run is complete and that nothing
        # was found that no manifest claims.
        wanted: dict[Path, Manifest] = {}
        for shard in paths:
            mpath = manifest_for(shard)
            if mpath not in wanted:
                if not mpath.exists():
                    raise HitError(
                        f"{shard.name} has no run manifest at {mpath.name}. "
                        f"alnbase writes the manifest only after every shard is "
                        f"closed, so this is either an unfinished or failed run, "
                        f"or output from a version before manifests existed. "
                        f"Aggregating it would silently under-count cells."
                    )
                wanted[mpath] = Manifest.load(mpath)
        manifests = tuple(wanted.values())

        listed: set[Path] = set()
        for man in manifests:
            missing = [f.name for f in man.files if not f.exists()]
            if missing:
                raise HitError(
                    f"{man.path.name} lists {len(man.files)} shard(s) but "
                    f"{len(missing)} are absent: {', '.join(missing[:5])}"
                    f"{' ...' if len(missing) > 5 else ''}"
                )
            listed.update(man.files)

        stale = sorted(p.name for p in set(paths) - listed)
        if stale:
            raise HitError(
                f"{len(stale)} file(s) match the input but belong to no manifest: "
                f"{', '.join(stale[:5])}{' ...' if len(stale) > 5 else ''}. "
                f"alnbase does not remove shards from an earlier run that wrote "
                f"more files, so these are most likely stale; counting them would "
                f"mix two runs. Remove them, or name the shards you want "
                f"explicitly."
            )

        narrow = sorted(p.name for p in listed - set(paths))
        if narrow:
            raise HitError(
                f"the input matches fewer shards than the run wrote: missing "
                f"{', '.join(narrow[:5])}{' ...' if len(narrow) > 5 else ''}. "
                f"Aggregating part of a run would drop whole cells without any "
                f"sign of it. Widen the pattern, or aggregate the run as written."
            )

        bases = {m.coordinate_base for m in manifests}
        if len(bases) > 1:
            raise HitError(
                f"the runs disagree about their coordinate base ({sorted(bases)}); "
                f"they cannot be aggregated together"
            )
        fields = {m.fields for m in manifests}
        if len(fields) > 1:
            raise HitError(
                "the runs selected different record fields, so their shards do "
                "not share a schema:\n  "
                + "\n  ".join(
                    f"{m.path.name}: {', '.join(m.fields) or '(none)'}"
                    for m in manifests
                )
            )

        # Contig order for output: @SQ order, not lexicographic. Runs that agree
        # on the reference agree on this; if they do not, ordering is ambiguous.
        contig_sets = {m.contigs for m in manifests}
        contigs = manifests[0].contigs if len(contig_sets) == 1 else ()

        columns = cls._schema(paths[0], con)
        return cls(
            shards=tuple(sorted(paths)),
            manifests=manifests,
            columns=columns,
            coordinate_base=bases.pop(),
            contigs=contigs,
        )

    @staticmethod
    def _discover(inputs) -> list[Path]:
        if isinstance(inputs, (str, Path)):
            inputs = [inputs]
        found: list[Path] = []
        for item in inputs:
            path = Path(item)
            if path.is_dir():
                found.extend(sorted(path.glob("*.parquet")))
            elif any(ch in str(item) for ch in "*?["):
                # Resolve relative to the pattern's own directory so an absolute
                # or nested pattern works the same way.
                base = path.parent if str(path.parent) else Path(".")
                found.extend(sorted(base.glob(path.name)))
            elif path.exists():
                found.append(path)
            else:
                raise HitError(f"no such file: {item}")
        # Order-stable de-duplication: the same shard can match two patterns.
        seen, out = set(), []
        for p in found:
            rp = p.resolve()
            if rp not in seen:
                seen.add(rp)
                out.append(p)
        return out

    @staticmethod
    def _schema(shard: Path, con=None) -> dict[str, str]:
        import duckdb

        own = con is None
        con = con or duckdb.connect()
        try:
            rows = con.execute(
                "SELECT column_name, column_type FROM "
                "(DESCRIBE SELECT * FROM read_parquet(?))",
                [str(shard)],
            ).fetchall()
        finally:
            if own:
                con.close()
        return {name: str(dtype) for name, dtype in rows}

    # -- checks that need the data -------------------------------------------

    def require_columns(self, names) -> None:
        missing = [n for n in names if n not in self.columns]
        if missing:
            raise HitError(
                f"the hit table has no column(s) {', '.join(missing)}. "
                f"Present: {', '.join(sorted(self.columns))}"
            )

    def cell_locations(self, con, barcode: Barcode) -> dict[str, list[Path]]:
        """Which shard(s) each cell appears in.

        One scan of the barcode columns per shard, which is a small fraction of
        the run. It buys the invariant the whole design rests on -- that a shard
        holds complete cells, so it can be aggregated alone with nothing to merge
        afterwards -- by measuring it instead of inferring it from the partition
        key. A cell split across shards would otherwise produce two H5 datasets
        for one barcode and two half-counted cellInfo rows.
        """
        where = barcode.defined_sql
        locations: dict[str, list[Path]] = {}
        for shard in self.shards:
            found = con.execute(
                f"SELECT DISTINCT {barcode.sql} AS cell "
                f"FROM read_parquet(?) WHERE {where}",
                [str(shard)],
            ).fetchall()
            for (cell,) in found:
                locations.setdefault(cell, []).append(shard)
        return locations

    def check_cells_are_shard_local(
        self, con, barcode: Barcode, allow_merge: bool = False
    ) -> dict[str, list[Path]]:
        """Refuse, with the reason, if any cell spans shards."""
        locations = self.cell_locations(con, barcode)
        split = {c: fs for c, fs in locations.items() if len(fs) > 1}
        if split and not allow_merge:
            examples = "\n  ".join(
                f"{cell} in {', '.join(f.name for f in files[:3])}"
                f"{' ...' if len(files) > 3 else ''}"
                for cell, files in list(sorted(split.items()))[:5]
            )
            partitions = sorted({p for m in self.manifests for p in m.partition_by})
            how = (
                f"the run was partitioned by {', '.join(partitions)}"
                if partitions
                else "the run was not partitioned"
            )
            raise HitError(
                f"{len(split)} cell(s) appear in more than one shard, so no shard "
                f"holds complete cells:\n  {examples}\n"
                f"{how}, which does not keep a cell together. Write the hits with "
                f"`--partition-by` on the barcode tag, for example "
                f"`--partition-by {barcode.columns[0]}:Z`, so each cell lands in "
                f"exactly one shard. Aggregating as-is needs a merge across "
                f"shards, which costs the memory this design exists to avoid."
            )
        return locations
