"""Tests for the Amethyst H5 and cellInfo output of `facet alnbase2h5`.

The counts here are worked out by hand from the hit rows each test writes, so a
change in the SQL or the writers that shifts a number has to be justified rather
than absorbed.
"""

import json
from pathlib import Path

import h5py
import pytest

from amethyst_facet.alnbase import write
from amethyst_facet.alnbase.recipe import Recipe, RecipeError
from amethyst_facet.cli.commands.facet import facet
import amethyst_facet as fct

from .test_aggregate import RECIPE, aggregate, recipe, write_hits
from click.testing import CliRunner


# Positions are 0-based here, as alnbase writes them; every assertion below is
# on the 1-based positions that reach the file.
ROWS = [
    # AAA: one CG call methylated at 0-based 100, one unmethylated at 200
    ("r1", 1, "AAA", "chr1", 100, "CG"),
    ("r2", 2, "AAA", "chr1", 200, "TG"),
    # AAA also has a methylated CH call, which this recipe counts for cellInfo
    # but does not write to the H5 (h5_contexts is CG only)
    ("r3", 3, "AAA", "chr1", 300, "CHH"),
    # BBB: a single CG call, so it can be excluded by min_reads
    ("r4", 4, "BBB", "chr1", 100, "CG"),
]


def run_cli(*args):
    result = CliRunner().invoke(facet, [str(a) for a in args])
    if result.exception and not isinstance(result.exception, SystemExit):
        raise result.exception
    return result


def written(tmp_path, rows=ROWS, text=RECIPE, min_reads=0):
    """Aggregate `rows` and write the H5, returning (path, connection, cells)."""
    con, agg, _ = aggregate(tmp_path, rows, text=text)
    cells = agg.cells_to_write(min_reads)
    path = tmp_path / "shard.h5"
    write.write_h5(
        con, path, cells, recipe(text).h5_contexts,
        write.Provenance(recipe="test.toml", run_ids=("t",)),
    )
    return path, con, cells


# --- the H5 -------------------------------------------------------------------

def test_cells_are_written_under_context_and_barcode(tmp_path):
    path, _, _ = written(tmp_path)

    with h5py.File(path) as f:
        assert sorted(set(f.keys()) - {"metadata"}) == ["CG"]
        assert sorted(f["CG"].keys()) == ["AAA", "BBB"]
        assert f["/CG/AAA/1"].dtype.names == ("chr", "pos", "c", "t")


def test_positions_reach_the_file_one_based(tmp_path):
    """The shift comes from the manifest's coordinate_base, not a hardcoded +1."""
    path, _, _ = written(tmp_path)

    with h5py.File(path) as f:
        rows = [(r["chr"].decode(), int(r["pos"]), int(r["c"]), int(r["t"])) for r in f["/CG/AAA/1"][:]]
    assert rows == [("chr1", 101, 1, 0), ("chr1", 201, 0, 1)]


def test_contexts_outside_h5_contexts_are_not_written(tmp_path):
    """The CH call in the fixture is counted for cellInfo but not written."""
    path, _, _ = written(tmp_path)

    with h5py.File(path) as f:
        assert "CH" not in f


def test_rows_are_ordered_for_amethysts_per_chromosome_index(tmp_path):
    """Amethyst stores only the first index and count per chromosome, so all rows
    of a chromosome must be contiguous and in position order."""
    rows = [
        ("r1", 1, "AAA", "chr10", 50, "CG"),
        ("r2", 2, "AAA", "chr2", 900, "CG"),
        ("r3", 3, "AAA", "chr10", 10, "CG"),
        ("r4", 4, "AAA", "chr2", 100, "CG"),
    ]
    path, _, _ = written(tmp_path, rows=rows)

    with h5py.File(path) as f:
        got = [(r["chr"].decode(), int(r["pos"])) for r in f["/CG/AAA/1"][:]]
    # Lexicographic by chromosome, then numeric by position: "chr10" < "chr2".
    assert got == [("chr10", 11), ("chr10", 51), ("chr2", 101), ("chr2", 901)]


def test_long_contig_names_are_not_truncated(tmp_path):
    rows = [("r1", 1, "AAA", "chr1_KI270706v1_random", 100, "CG")]
    path, _, _ = written(tmp_path, rows=rows)

    with h5py.File(path) as f:
        assert f["/CG/AAA/1"][0]["chr"].decode() == "chr1_KI270706v1_random"


def test_metadata_records_the_format_and_the_coordinate_base(tmp_path):
    path, _, _ = written(tmp_path)

    with h5py.File(path) as f:
        assert f["/metadata/version"][()].decode() == fct.h5.version
        assert int(f["/metadata/coordinate_base"][()]) == 1
        assert f["/metadata/alnbase_run_ids"][()].decode() == "t"
        assert f["/metadata/recipe"][()].decode() == "test.toml"


def test_min_reads_excludes_a_cell_from_the_h5(tmp_path):
    path, _, cells = written(tmp_path, min_reads=2)

    assert cells == ["AAA"]
    with h5py.File(path) as f:
        assert list(f["CG"].keys()) == ["AAA"]


def test_an_empty_shard_still_gets_a_file(tmp_path):
    """A missing output is indistinguishable from a crash; an empty one is a result."""
    path, _, _ = written(tmp_path, min_reads=100)

    with h5py.File(path) as f:
        assert set(f.keys()) == {"metadata"}
        assert int(f["/metadata/coordinate_base"][()]) == 1


# --- the coordinate base marker ----------------------------------------------

def test_a_missing_coordinate_base_only_warns(tmp_path):
    """premethyst, ScaleMethyl and older facet files carry no such marker, so its
    absence means unknown, not wrong."""
    path = tmp_path / "unmarked.h5"
    with h5py.File(path, "w") as f:
        f.create_dataset("/metadata/version", data=fct.h5.version)

    assert write.read_coordinate_base(path) is None
    write.check_coordinate_base(path)  # must not raise


def test_a_disagreeing_coordinate_base_is_read_back(tmp_path):
    path = tmp_path / "zero_based.h5"
    with h5py.File(path, "w") as f:
        f.create_dataset("/metadata/coordinate_base", data=0)

    assert write.read_coordinate_base(path) == 0
    write.check_coordinate_base(path)  # warns, does not raise


def test_reading_the_coordinate_base_does_not_create_a_file(tmp_path):
    ghost = tmp_path / "ghost.h5"
    assert write.read_coordinate_base(ghost) is None
    assert not ghost.exists()


# --- cellInfo -----------------------------------------------------------------

def test_cellinfo_has_premethysts_ten_columns(tmp_path):
    """Amethyst's addCellInfo names the columns positionally and only names the
    first N when the count is unexpected, so ten is part of the format."""
    _, con, _ = written(tmp_path)
    rows = write.cellinfo_rows(con, "CG", "CH")
    path = tmp_path / "x.cellInfo.txt"
    write.write_cellinfo(path, rows)

    lines = path.read_text().splitlines()
    assert len(lines) == 2, "one row per barcode, no header"
    assert all(len(line.split("\t")) == 10 for line in lines)


def test_cellinfo_counts_calls_and_sites_the_way_premethyst_does(tmp_path):
    _, con, _ = written(tmp_path)
    rows = {row[0]: row for row in write.cellinfo_rows(con, "CG", "CH")}

    cell, cov, cg_cov, mcg_pct, ch_cov, mch_pct, n_frag, n_pair, n_single, xpct_m = rows["AAA"]
    # AAA: 2 CG calls at 2 positions, one of them methylated (the CG row, against
    # the TG row); and 1 CH call at 1 position, methylated (CHH is in CH.c).
    assert (cov, cg_cov, ch_cov) == (3, 2, 1)
    assert mcg_pct == pytest.approx(50.0)
    assert mch_pct == pytest.approx(100.0)
    assert (n_frag, n_pair, n_single) == (3, 0, 3)


def test_cellinfo_lists_every_barcode_including_those_left_out_of_the_h5(tmp_path):
    _, con, cells = written(tmp_path, min_reads=2)
    rows = write.cellinfo_rows(con, "CG", "CH")

    assert cells == ["AAA"]
    assert sorted(row[0] for row in rows) == ["AAA", "BBB"]


def test_cellinfo_contexts_can_be_named_in_the_recipe(tmp_path):
    """Contexts are user-declared, but cellInfo's columns are positional, so the
    mapping has to be stated rather than guessed."""
    text = RECIPE.replace('[output]', '[output]\ncellinfo_cg = "CH"\ncellinfo_ch = "CG"')
    _, con, _ = written(tmp_path, text=text)
    rec = recipe(text)
    rows = {row[0]: row for row in write.cellinfo_rows(con, rec.cellinfo_cg, rec.cellinfo_ch)}

    # The columns are swapped relative to the previous test, by request.
    assert rows["AAA"][2] == 1, "cg_cov now holds the CH site count"
    assert rows["AAA"][4] == 2, "ch_cov now holds the CG site count"


def test_an_unknown_cellinfo_context_is_rejected():
    text = RECIPE.replace('[output]', '[output]\ncellinfo_cg = "GCH"')
    with pytest.raises(RecipeError, match="cellinfo_cg"):
        recipe(text)


def test_the_qc_table_has_a_header_and_names_its_shard(tmp_path):
    _, con, _ = written(tmp_path)
    rows = write.cellinfo_rows(con, "CG", "CH")
    path = tmp_path / "x.qc.tsv"
    write.write_qc(path, rows, "calls_0_0.parquet")

    lines = path.read_text().splitlines()
    assert lines[0].split("\t") == list(write.CELLINFO_COLUMNS) + ["shard"]
    assert all(line.endswith("calls_0_0.parquet") for line in lines[1:])


# --- the command --------------------------------------------------------------

def test_alnbase2h5_writes_one_set_of_outputs_per_shard(tmp_path):
    write_hits(tmp_path, ROWS)
    (tmp_path / "recipe.toml").write_text(RECIPE)
    out = tmp_path / "out"

    run_cli("alnbase2h5", "--recipe", tmp_path / "recipe.toml",
            "--hits", tmp_path / "*.parquet", "-o", out)

    assert (out / "calls_0_0.h5").exists()
    assert (out / "calls_0_0.cellInfo.txt").exists()
    assert (out / "calls_0_0.qc.tsv").exists()
    with h5py.File(out / "calls_0_0.h5") as f:
        assert sorted(f["CG"].keys()) == ["AAA", "BBB"]
        assert int(f["/metadata/coordinate_base"][()]) == 1


def test_alnbase2h5_explain_describes_the_recipe_without_running(tmp_path):
    write_hits(tmp_path, ROWS)
    (tmp_path / "recipe.toml").write_text(RECIPE)
    out = tmp_path / "out"

    result = run_cli("alnbase2h5", "--recipe", tmp_path / "recipe.toml", "-o", out, "--explain")

    assert "CG" in result.output
    assert not out.exists(), "--explain must not write anything"


def test_alnbase2h5_needs_hit_tables_to_be_named(tmp_path):
    (tmp_path / "recipe.toml").write_text(RECIPE)

    result = run_cli("alnbase2h5", "--recipe", tmp_path / "recipe.toml", "-o", tmp_path / "out")

    assert result.exit_code != 0
    assert "--hits" in result.output


def test_memory_budget_is_divided_across_workers():
    from amethyst_facet.cli.commands.alnbase2h5 import _divide_memory

    assert _divide_memory("32GB", 4) == "8GB"
    assert _divide_memory("32gb", 1) == "32GB"
    assert _divide_memory("512MB", 2) == "256MB"
    assert _divide_memory("2GB", 4) == "512MB"
