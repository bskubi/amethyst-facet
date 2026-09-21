"""Per-shard aggregation: hit rows in, per-position and per-cell tables out.

One shard at a time, each with its own memory-capped DuckDB connection. That is
the whole memory strategy: a shard holds complete cells (checked, not assumed, in
`dataset.py`), so its results are final and nothing has to be merged across
shards afterwards. Peak memory is set by the largest shard rather than by the
run, and a shard can be split further into passes over disjoint cells when even
one shard is too large.

The pipeline, as CTEs:

    hit      one row per (unit, context, position, call), contexts unpivoted
    call     mates collapsed: one call per (unit, context, position)
    unit     per-unit counts, one m/u column pair per context
    judged   the read-filter ladders applied, three-valued
    site     per-cell, per-position counts from passing units only

Everything downstream reads `site` and `judged`; the H5 writer and the cellInfo
writer are two views of the same aggregation, so they cannot disagree.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from .hits import Barcode, HitDataset, HitError
from .recipe import Recipe

# A unit is the thing a read filter judges and the thing whose mates are
# collapsed: a fragment (both mates together) or a single alignment record.
UNIT_FRAGMENT = "fragment"
UNIT_READ = "read"


@dataclass
class ShardResult:
    """What one shard contributed. The tables live in the connection."""

    shard: Path
    cells: int
    units: int
    passed: int
    rejected: int
    unclassified: int
    discordant_positions: int
    unassigned_rows: int
    tiers: dict[str, list[tuple[str, int, int, int]]] = field(default_factory=dict)

    @property
    def summary(self) -> str:
        parts = [
            f"{self.shard.name}: {self.cells:,} cells, {self.units:,} units",
            f"{self.passed:,} passed",
            f"{self.rejected:,} rejected",
        ]
        if self.unclassified:
            parts.append(f"{self.unclassified:,} unclassified")
        if self.discordant_positions:
            parts.append(f"{self.discordant_positions:,} discordant positions dropped")
        if self.unassigned_rows:
            parts.append(f"{self.unassigned_rows:,} rows with no barcode")
        return ", ".join(parts)


class ShardAggregator:
    """Aggregates one shard at a time into temp tables on a DuckDB connection."""

    def __init__(
        self,
        con,
        dataset: HitDataset,
        recipe: Recipe,
        barcode: Barcode,
        unit: str = UNIT_FRAGMENT,
    ):
        if unit not in (UNIT_FRAGMENT, UNIT_READ):
            raise ValueError(f"unit must be {UNIT_FRAGMENT!r} or {UNIT_READ!r}")
        self.con = con
        self.dataset = dataset
        self.recipe = recipe
        self.barcode = barcode
        self.unit = unit

        needed = ["name", "refr_pos", "ref_name", "record_id", *barcode.columns]
        if unit == UNIT_FRAGMENT:
            needed.append("qname")
        try:
            dataset.require_columns(needed)
        except HitError as exc:
            if unit == UNIT_FRAGMENT and "qname" in str(exc):
                raise HitError(
                    f"{exc}\n\nFragment-level aggregation groups a fragment's mates "
                    f"by QNAME, so the hit table has to carry it: write the hits "
                    f"with `-F qname`. For single-end data, aggregate by read "
                    f"instead (unit = \"read\"), where each alignment record stands "
                    f"alone."
                ) from None
            raise

    # -- SQL ---------------------------------------------------------------

    @property
    def _unit_key(self) -> str:
        # QNAME for a fragment, so the two mates meet; the record for a read.
        # The cell is part of the key either way: two cells sharing a QNAME would
        # otherwise be merged into one unit, and nothing guarantees they do not.
        return '"qname"' if self.unit == UNIT_FRAGMENT else '"record_id"'

    def sql(self, shard: Path, cell_predicate: str | None = None) -> str:
        """The whole aggregation for one shard, as one statement.

        Written out rather than assembled with a query builder so that `explain`
        can print something a person can read, paste into DuckDB and check.
        """
        contexts = list(self.recipe.contexts.values())
        offset = self.dataset.to_one_based
        h5 = set(self.recipe.h5_contexts)

        # 1. Rows that belong to at least one context, unpivoted so a hit counted
        #    by two contexts (a CG that is also a plain C) appears under both.
        arms = []
        for ctx in contexts:
            arms.append(
                f"    SELECT {self.barcode.sql} AS cell, {self._unit_key} AS unit,\n"
                f"           \"record_id\" AS rec, \"ref_name\" AS chr,\n"
                f"           \"refr_pos\" AS pos, '{ctx.name}' AS ctx,\n"
                f"           {ctx.c} AS is_m\n"
                f"    FROM src\n"
                f"    WHERE {ctx.rows}"
            )
        hit_cte = "\n    UNION ALL\n".join(arms)

        # 2. One call per (unit, context, position). A position seen by both
        #    mates counts once; if they disagree it is dropped, because keeping
        #    either would be a coin flip, and the disagreement is counted.
        # 3. Per-unit counts, pivoted to one column pair per context, because the
        #    ladders are written over `CH_m`-style names.
        pivot = ",\n".join(
            f"           coalesce(sum(m) FILTER (WHERE ctx = '{c.name}'), 0) "
            f"AS {c.col('m')},\n"
            f"           coalesce(sum(u) FILTER (WHERE ctx = '{c.name}'), 0) "
            f"AS {c.col('u')}"
            for c in contexts
        )

        # 4. The ladders. Their conjunction is three-valued on purpose: FALSE
        #    anywhere rejects, NULL with no FALSE leaves the unit unclassified.
        verdicts, tiers = [], []
        for name, rf in self.recipe.read_filters.items():
            verdicts.append(f"({rf.verdict_sql(self.recipe.contexts)})")
            tiers.append(f"         {rf.tier_sql(self.recipe.contexts)} AS tier_{name}")
        keep = " AND ".join(verdicts) if verdicts else "TRUE"
        tier_cols = (",\n" + ",\n".join(tiers)) if tiers else ""

        where_cell = f"\n      AND ({cell_predicate})" if cell_predicate else ""
        h5_filter = (
            "    WHERE ctx IN (" + ", ".join(f"'{n}'" for n in sorted(h5)) + ")"
            if h5
            else "    WHERE FALSE"
        )

        return f"""
WITH src AS (
    SELECT * FROM read_parquet('{shard}')
    WHERE "refr_pos" IS NOT NULL
      AND "ref_name" IS NOT NULL
      AND ({self.barcode.defined_sql}){where_cell}
),
hit AS (
{hit_cte}
),
call AS (
    SELECT cell, unit, ctx, chr, pos,
           bool_or(is_m)     AS any_m,
           bool_or(NOT is_m) AS any_u
    FROM hit
    GROUP BY ALL
),
resolved AS (
    SELECT cell, unit, ctx, chr, pos,
           any_m AND NOT any_u AS m,
           any_u AND NOT any_m AS u,
           any_m AND any_u     AS discordant
    FROM call
),
-- How many alignment records the unit has, counted over the unit and not over
-- one position: mates that never overlap each cover their own positions once,
-- so a per-position count would call every such fragment single-ended.
unit_records AS (
    SELECT cell, unit, count(DISTINCT rec) AS records
    FROM hit
    GROUP BY cell, unit
),
-- Left join, so a unit whose every position was discordant still appears, with
-- zero counts, instead of vanishing from the run's totals.
unit AS (
    SELECT r.cell, r.unit, r.records,
{pivot}
    FROM unit_records r
    LEFT JOIN (
        SELECT cell, unit, ctx,
               count(*) FILTER (WHERE m) AS m,
               count(*) FILTER (WHERE u) AS u
        FROM resolved
        WHERE NOT discordant
        GROUP BY ALL
    ) c USING (cell, unit)
    GROUP BY r.cell, r.unit, r.records
),
judged AS (
    SELECT *, ({keep}) AS keep{tier_cols}
    FROM unit
),
site AS (
    SELECT r.ctx, r.cell, r.chr, r.pos + {offset} AS pos,
           count(*) FILTER (WHERE r.m) AS c,
           count(*) FILTER (WHERE r.u) AS t
    FROM resolved r
    JOIN judged j USING (cell, unit)
    WHERE NOT r.discordant AND j.keep
    GROUP BY ALL
)
SELECT * FROM site
{h5_filter}
"""

    # -- execution ----------------------------------------------------------

    def run(self, shard: Path, cell_predicate: str | None = None) -> ShardResult:
        """Aggregate one shard, leaving `site`, `judged` and `cell_ctx` behind."""
        con = self.con
        offset = self.dataset.to_one_based
        base = self.sql(shard, cell_predicate)

        # The CTE chain is materialised once, in pieces, rather than re-run per
        # output: `site` feeds the H5, `cell_ctx` feeds cellInfo, and both must
        # come from the same rows or the two files would disagree.
        body = base[: base.index("\nSELECT * FROM site")]
        con.execute("DROP TABLE IF EXISTS resolved_t")
        con.execute("DROP TABLE IF EXISTS judged_t")
        con.execute("DROP TABLE IF EXISTS site_t")
        con.execute("DROP TABLE IF EXISTS cell_ctx")
        con.execute("DROP TABLE IF EXISTS cell_unit")

        con.execute(f"CREATE TEMP TABLE resolved_t AS {body}\nSELECT * FROM resolved")
        con.execute(f"CREATE TEMP TABLE judged_t AS {body}\nSELECT * FROM judged")

        # Every position of a passing unit, for every context: cellInfo counts
        # contexts that are never written to the H5.
        con.execute(
            f"""
            CREATE TEMP TABLE site_t AS
            SELECT r.ctx, r.cell, r.chr, r.pos + {offset} AS pos,
                   count(*) FILTER (WHERE r.m) AS c,
                   count(*) FILTER (WHERE r.u) AS t
            FROM resolved_t r JOIN judged_t j USING (cell, unit)
            WHERE NOT r.discordant AND j.keep
            GROUP BY ALL
            """
        )
        con.execute(
            """
            CREATE TEMP TABLE cell_ctx AS
            SELECT cell, ctx,
                   sum(c + t) AS obs,     -- calls, what premethyst's `cov` sums
                   sum(c)     AS met,
                   count(*)   AS sites    -- distinct positions covered
            FROM site_t GROUP BY cell, ctx
            """
        )
        # Unit counts are pre-filter on purpose: premethyst's cellInfo counts
        # fragments before the methylation filter, and this file is read
        # positionally by Amethyst, so column 7 has to mean what it means there.
        con.execute(
            """
            CREATE TEMP TABLE cell_unit AS
            SELECT cell,
                   count(*)                             AS n_frag,
                   count(*) FILTER (WHERE records > 1)   AS n_pair,
                   count(*) FILTER (WHERE records = 1)   AS n_single,
                   count(*) FILTER (WHERE keep)          AS n_pass,
                   count(*) FILTER (WHERE NOT keep)      AS n_reject,
                   count(*) FILTER (WHERE keep IS NULL)  AS n_unclassified
            FROM judged_t GROUP BY cell
            """
        )

        totals = con.execute(
            """
            SELECT count(DISTINCT cell), count(*),
                   count(*) FILTER (WHERE keep),
                   count(*) FILTER (WHERE NOT keep),
                   count(*) FILTER (WHERE keep IS NULL)
            FROM judged_t
            """
        ).fetchone()
        discordant = con.execute(
            "SELECT count(*) FROM resolved_t WHERE discordant"
        ).fetchone()[0]
        unassigned = con.execute(
            f"SELECT count(*) FROM read_parquet('{shard}') "
            f'WHERE "refr_pos" IS NOT NULL AND NOT ({self.barcode.defined_sql})'
        ).fetchone()[0]

        result = ShardResult(
            shard=shard,
            cells=totals[0],
            units=totals[1],
            passed=totals[2],
            rejected=totals[3],
            unclassified=totals[4],
            discordant_positions=discordant,
            unassigned_rows=unassigned,
        )
        for name in self.recipe.read_filters:
            result.tiers[name] = con.execute(
                f"""
                SELECT tier_{name},
                       count(*),
                       count(*) FILTER (WHERE keep),
                       count(*) FILTER (WHERE NOT keep)
                FROM judged_t GROUP BY 1 ORDER BY min({name}_m + {name}_u)
                """
            ).fetchall()
        return result

    def cells_to_write(self, min_reads: int) -> list[str]:
        """Barcodes with enough passing units to be worth an H5 dataset.

        cellInfo is deliberately not filtered this way: a barcode excluded from
        the H5 still gets its row, so the decision can be revisited without
        re-running, and so the QC plots see the noise barcodes too.
        """
        return [
            row[0]
            for row in self.con.execute(
                "SELECT cell FROM cell_unit WHERE n_pass >= ? ORDER BY cell",
                [min_reads],
            ).fetchall()
        ]
