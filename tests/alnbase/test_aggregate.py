"""Tests for the per-shard aggregation.

Every expected number here is worked out by hand from the rows the fixture
writes, so a change in the SQL that shifts a count has to be justified rather
than absorbed. The cases that matter most are the ones a single-end pipeline
never exercises: two mates covering one position, and two mates disagreeing.
"""

import json
import tomllib
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from amethyst_facet.alnbase.aggregate import UNIT_READ, ShardAggregator
from amethyst_facet.alnbase.hits import HitDataset, HitError, compile_barcode
from amethyst_facet.alnbase.recipe import Recipe

RECIPE = """
[context.CG]
c = ["CG"]
t = ["TG"]

[context.CH]
c = ["CHG", "CHH"]
t = ["THG", "THH"]

[cell]
barcode = "{XB}"

[read_filter.CH]
rules = [
  { sites = "1-2", pass = true },
  { sites = "3-5", pass = "m <= 1" },
  { sites = "6+",  pass = "level < 0.4" },
]

[output]
h5_contexts = ["CG"]
min_reads = 0
"""


def recipe(text=RECIPE):
    return Recipe.from_dict(tomllib.loads(text))


def write_hits(tmp_path, rows, stem="calls", extra=None, contigs=None, reference=None):
    """Write hit rows as alnbase would: 0-based `refr_pos`, one row per call.

    `rows` are (qname, record_id, barcode, chr, pos, query_name). `extra` adds
    columns -- `refr_base` and `strand`, for the reference check -- and `contigs`
    replaces the manifest's contig list, which is what a reference is compared
    against.
    """
    table = pa.table(
        {
            "shard": pa.array([0] * len(rows), pa.uint32()),
            "record_id": pa.array([r[1] for r in rows], pa.uint64()),
            "qname": pa.array([r[0] for r in rows]),
            "ref_name": pa.array([r[3] for r in rows]),
            "XB": pa.array([r[2] for r in rows]),
            "name": pa.array([r[5] for r in rows]),
            "refr_pos": pa.array([r[4] for r in rows], pa.int64()),
            **(extra or {}),
        }
    )
    name = f"{stem}_0_0.parquet"
    pq.write_table(table, tmp_path / name)
    (tmp_path / f"{stem}.manifest.json").write_text(
        json.dumps(
            {
                "format_version": "9",
                "coordinate_base": 0,
                "run_id": "t",
                "output": {
                    "files": [name],
                    "partition_by": ["XB"],
                    "fields": ["ref_name", "qname", "XB"],
                    "only_hits": True,
                },
                "contigs": contigs or [{"name": "chr1", "length": 1000}],
                "reference": reference,
                "result": {"rows": [len(rows)]},
            }
        )
    )
    return tmp_path / name


def aggregate(tmp_path, rows, text=RECIPE, unit="fragment"):
    shard = write_hits(tmp_path, rows)
    ds = HitDataset.open(shard.parent / "*.parquet")
    rec = recipe(text)
    con = duckdb.connect()
    agg = ShardAggregator(con, ds, rec, compile_barcode(rec.barcode, ds.columns), unit)
    result = agg.run(shard)
    return con, agg, result


def sites(con, ctx=None):
    where = f"WHERE ctx = '{ctx}'" if ctx else ""
    return con.execute(
        f"SELECT ctx, cell, chr, pos, c, t FROM site_t {where} ORDER BY ctx, cell, pos"
    ).fetchall()


# ---------------------------------------------------------------------------
# coordinates
# ---------------------------------------------------------------------------


def test_positions_are_written_one_based(tmp_path):
    """alnbase hit tables are 0-based; Amethyst and premethyst are 1-based.

    A run that skipped this shift would look self-consistent and be wrong against
    every annotation and every file another tool produced.
    """
    con, _, _ = aggregate(tmp_path, [("r1", 1, "AAA", "chr1", 100, "CG")])
    assert sites(con, "CG") == [("CG", "AAA", "chr1", 101, 1, 0)]


# ---------------------------------------------------------------------------
# mate collapse
# ---------------------------------------------------------------------------


def test_two_mates_covering_one_position_count_once(tmp_path):
    """The whole reason fragments are the unit: premethyst merges mates first."""
    con, _, _ = aggregate(
        tmp_path,
        [
            ("r1", 1, "AAA", "chr1", 100, "CG"),  # mate 1
            ("r1", 2, "AAA", "chr1", 100, "CG"),  # mate 2, same site, same call
        ],
    )
    assert sites(con, "CG") == [("CG", "AAA", "chr1", 101, 1, 0)]


def test_the_same_position_counts_twice_across_fragments(tmp_path):
    """Two fragments are two observations; only mates of one fragment collapse."""
    con, _, _ = aggregate(
        tmp_path,
        [
            ("r1", 1, "AAA", "chr1", 100, "CG"),
            ("r2", 2, "AAA", "chr1", 100, "CG"),
        ],
    )
    assert sites(con, "CG") == [("CG", "AAA", "chr1", 101, 2, 0)]


def test_mates_that_disagree_drop_the_position_and_are_counted(tmp_path):
    con, _, result = aggregate(
        tmp_path,
        [
            ("r1", 1, "AAA", "chr1", 100, "CG"),  # methylated
            ("r1", 2, "AAA", "chr1", 100, "TG"),  # unmethylated: a coin flip
            ("r1", 1, "AAA", "chr1", 200, "CG"),  # untouched by the disagreement
        ],
    )
    assert sites(con, "CG") == [("CG", "AAA", "chr1", 201, 1, 0)]
    assert result.discordant_positions == 1
    assert "1 discordant positions dropped" in result.summary


def test_by_read_keeps_the_mates_apart(tmp_path):
    """`unit = "read"` judges and counts each record on its own."""
    con, _, _ = aggregate(
        tmp_path,
        [
            ("r1", 1, "AAA", "chr1", 100, "CG"),
            ("r1", 2, "AAA", "chr1", 100, "TG"),
        ],
        unit=UNIT_READ,
    )
    assert sites(con, "CG") == [("CG", "AAA", "chr1", 101, 1, 1)]


# ---------------------------------------------------------------------------
# the read filter, at unit level
# ---------------------------------------------------------------------------


def ch_read(qname, cell, m, u, cg=0):
    """A fragment with `m` methylated and `u` unmethylated CH calls."""
    rows = []
    pos = 1000
    for _ in range(m):
        rows.append((qname, 1, cell, "chr1", pos, "CHH"))
        pos += 1
    for _ in range(u):
        rows.append((qname, 1, cell, "chr1", pos, "THH"))
        pos += 1
    for i in range(cg):
        rows.append((qname, 1, cell, "chr1", 500 + i, "CG"))
    return rows


def test_a_read_failing_the_ladder_contributes_no_sites(tmp_path):
    """Six CH sites at 50% methylation: rejected, so its CG calls are dropped."""
    con, _, result = aggregate(tmp_path, ch_read("bad", "AAA", m=3, u=3, cg=2))
    assert sites(con, "CG") == []
    assert (result.passed, result.rejected) == (0, 1)


def test_a_read_passing_the_ladder_contributes_its_sites(tmp_path):
    """Ten CH sites at 20%: under 40%, so it passes and its CG calls count."""
    con, _, result = aggregate(tmp_path, ch_read("ok", "AAA", m=2, u=8, cg=2))
    assert len(sites(con, "CG")) == 2
    assert (result.passed, result.rejected) == (1, 0)


def test_the_low_coverage_rungs_are_permissive(tmp_path):
    """Two CH sites, both methylated: kept, because two sites prove nothing."""
    con, _, result = aggregate(tmp_path, ch_read("shallow", "AAA", m=2, u=0, cg=1))
    assert len(sites(con, "CG")) == 1
    assert result.passed == 1


def test_the_middle_rung_allows_one_methylated_call(tmp_path):
    con, _, one = aggregate(tmp_path, ch_read("a", "AAA", m=1, u=3, cg=1))
    assert one.passed == 1
    con, _, two = aggregate(tmp_path, ch_read("b", "AAA", m=2, u=2, cg=1))
    assert two.rejected == 1


def test_a_read_with_no_ch_is_kept(tmp_path):
    """The implicit zero rung: no CH evidence is not evidence of failure."""
    con, _, result = aggregate(tmp_path, [("r1", 1, "AAA", "chr1", 100, "CG")])
    assert result.passed == 1
    assert len(sites(con, "CG")) == 1


def test_tier_counts_are_reported_per_rung(tmp_path):
    rows = (
        ch_read("shallow", "AAA", m=1, u=1)
        + ch_read("mid_ok", "AAA", m=1, u=3)
        + ch_read("mid_bad", "AAA", m=3, u=1)
        + ch_read("deep_bad", "AAA", m=5, u=5)
    )
    _, _, result = aggregate(tmp_path, rows)
    assert result.tiers["CH"] == [
        ("1-2", 1, 1, 0),  # tier, total, passed, rejected
        ("3-5", 2, 1, 1),
        ("6+", 1, 0, 1),
    ]


def test_with_no_read_filter_every_unit_passes(tmp_path):
    text = RECIPE.replace(
        """[read_filter.CH]
rules = [
  { sites = "1-2", pass = true },
  { sites = "3-5", pass = "m <= 1" },
  { sites = "6+",  pass = "level < 0.4" },
]""",
        "",
    )
    _, _, result = aggregate(tmp_path, ch_read("hot", "AAA", m=10, u=0, cg=1), text)
    assert (result.passed, result.rejected) == (1, 0)


# ---------------------------------------------------------------------------
# contexts
# ---------------------------------------------------------------------------


def test_only_h5_contexts_reach_the_site_table_for_writing(tmp_path):
    """CH is counted for cellInfo but not written: it is ~20x the size of CG."""
    con, _, _ = aggregate(tmp_path, ch_read("r1", "AAA", m=1, u=1, cg=1))
    written = {row[0] for row in sites(con)}
    assert written == {"CG", "CH"}  # site_t holds both ...
    counted = con.execute("SELECT ctx FROM cell_ctx ORDER BY ctx").fetchall()
    assert counted == [("CG",), ("CH",)]  # ... and cellInfo counts both


def test_a_hit_counted_by_two_contexts_appears_under_both(tmp_path):
    """Contexts may overlap: a CG is also a C, if the user declares both."""
    text = """
    [context.CG]
    c = ["CG"]
    t = ["TG"]
    [context.anyC]
    c = ["CG", "CHH"]
    t = ["TG", "THH"]
    [cell]
    barcode = "{XB}"
    [output]
    h5_contexts = ["CG", "anyC"]
    """
    con, _, _ = aggregate(
        tmp_path,
        [("r1", 1, "AAA", "chr1", 100, "CG"), ("r1", 1, "AAA", "chr1", 200, "CHH")],
        text,
    )
    assert sites(con, "CG") == [("CG", "AAA", "chr1", 101, 1, 0)]
    assert sites(con, "anyC") == [
        ("anyC", "AAA", "chr1", 101, 1, 0),
        ("anyC", "AAA", "chr1", 201, 1, 0),
    ]


def test_rows_of_no_declared_context_are_ignored(tmp_path):
    con, _, result = aggregate(
        tmp_path,
        [("r1", 1, "AAA", "chr1", 100, "CG"), ("r1", 1, "AAA", "chr1", 300, "GCH_C")],
    )
    assert len(sites(con, "CG")) == 1
    assert result.units == 1


# ---------------------------------------------------------------------------
# per-cell counts
# ---------------------------------------------------------------------------


def test_pairs_and_singles_are_counted_by_records_per_fragment(tmp_path):
    """A pair is a unit with two records, even when the mates do not overlap."""
    con, _, _ = aggregate(
        tmp_path,
        [
            ("pair", 1, "AAA", "chr1", 100, "CG"),
            ("pair", 2, "AAA", "chr1", 900, "CG"),  # far from its mate
            ("solo", 3, "AAA", "chr1", 100, "CG"),
        ],
    )
    got = con.execute(
        "SELECT n_frag, n_pair, n_single FROM cell_unit WHERE cell = 'AAA'"
    ).fetchone()
    assert got == (2, 1, 1)


def test_cell_counts_are_per_cell(tmp_path):
    con, _, result = aggregate(
        tmp_path,
        [
            ("r1", 1, "AAA", "chr1", 100, "CG"),
            ("r2", 2, "BBB", "chr1", 100, "CG"),
            ("r3", 3, "BBB", "chr1", 200, "TG"),
        ],
    )
    assert result.cells == 2
    got = con.execute(
        "SELECT cell, n_frag FROM cell_unit ORDER BY cell"
    ).fetchall()
    assert got == [("AAA", 1), ("BBB", 2)]


def test_n_frag_counts_fragments_before_the_filter(tmp_path):
    """premethyst's column 7 is pre-filter, and Amethyst reads it positionally."""
    rows = ch_read("kept", "AAA", m=0, u=8, cg=1) + ch_read(
        "dropped", "AAA", m=5, u=5, cg=1
    )
    con, _, _ = aggregate(tmp_path, rows)
    got = con.execute(
        "SELECT n_frag, n_pass, n_reject FROM cell_unit WHERE cell = 'AAA'"
    ).fetchone()
    assert got == (2, 1, 1)


def test_cell_context_counts_distinguish_calls_from_sites(tmp_path):
    """`obs` counts calls, `sites` counts distinct positions; premethyst needs both."""
    con, _, _ = aggregate(
        tmp_path,
        [
            ("r1", 1, "AAA", "chr1", 100, "CG"),
            ("r2", 2, "AAA", "chr1", 100, "CG"),  # same site, second fragment
            ("r3", 3, "AAA", "chr1", 200, "TG"),
        ],
    )
    got = con.execute(
        "SELECT obs, met, sites FROM cell_ctx WHERE cell = 'AAA' AND ctx = 'CG'"
    ).fetchone()
    assert got == (3, 2, 2)


def test_min_reads_selects_cells_for_the_h5_only(tmp_path):
    rows = [("r1", 1, "AAA", "chr1", 100, "CG")]
    for i in range(3):
        rows.append((f"b{i}", 10 + i, "BBB", "chr1", 100 + i, "CG"))
    con, agg, _ = aggregate(tmp_path, rows)
    assert agg.cells_to_write(min_reads=3) == ["BBB"]
    assert agg.cells_to_write(min_reads=0) == ["AAA", "BBB"]
    # Every barcode is still present for cellInfo, filtered or not.
    assert con.execute("SELECT count(*) FROM cell_unit").fetchone()[0] == 2


# ---------------------------------------------------------------------------
# rows with no cell
# ---------------------------------------------------------------------------


def test_rows_with_no_barcode_are_skipped_and_counted(tmp_path):
    con, _, result = aggregate(
        tmp_path,
        [
            ("r1", 1, "AAA", "chr1", 100, "CG"),
            ("r2", 2, None, "chr1", 100, "CG"),
        ],
    )
    assert result.cells == 1
    assert result.unassigned_rows == 1
    assert "1 rows with no barcode" in result.summary


# ---------------------------------------------------------------------------
# requirements
# ---------------------------------------------------------------------------


def test_fragment_mode_without_qname_explains_the_fix(tmp_path):
    rows = [("r1", 1, "AAA", "chr1", 100, "CG")]
    shard = write_hits(tmp_path, rows)
    table = pq.read_table(shard).drop(["qname"])
    pq.write_table(table, shard)
    ds = HitDataset.open(shard.parent / "*.parquet")
    rec = recipe()
    with pytest.raises(HitError, match="write the hits with `-F qname`"):
        ShardAggregator(
            duckdb.connect(), ds, rec, compile_barcode(rec.barcode, ds.columns)
        )


def test_read_mode_needs_no_qname(tmp_path):
    rows = [("r1", 1, "AAA", "chr1", 100, "CG")]
    shard = write_hits(tmp_path, rows)
    pq.write_table(pq.read_table(shard).drop(["qname"]), shard)
    ds = HitDataset.open(shard.parent / "*.parquet")
    rec = recipe()
    agg = ShardAggregator(
        duckdb.connect(), ds, rec, compile_barcode(rec.barcode, ds.columns), UNIT_READ
    )
    assert agg.run(shard).units == 1


def test_the_generated_sql_is_readable_and_runs(tmp_path):
    """`explain` prints this, so it has to be something a person can check."""
    shard = write_hits(tmp_path, [("r1", 1, "AAA", "chr1", 100, "CG")])
    ds = HitDataset.open(shard.parent / "*.parquet")
    rec = recipe()
    con = duckdb.connect()
    agg = ShardAggregator(con, ds, rec, compile_barcode(rec.barcode, ds.columns))
    sql = agg.sql(shard)
    assert "mates collapsed" not in sql  # comments live in the module, not the SQL
    assert "CH_m" in sql
    assert con.execute(sql).fetchall() == [("CG", "AAA", "chr1", 101, 1, 0)]
