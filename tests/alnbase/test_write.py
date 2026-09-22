"""Tests for the Amethyst format details the writers use.

What the writers do with a product is tested in `test_writers.py`, against a real
alnbase_agg aggregation. What is left here is the two pieces that are about the
format rather than the rows: the coordinate-base marker an Amethyst file carries,
and premethyst's cellInfo text layout.
"""

import h5py
import pytest

import amethyst_facet as fct
from amethyst_facet.alnbase import write
from amethyst_facet.cli.commands.facet import facet
from click.testing import CliRunner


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

def test_cellinfo_writes_ten_tab_separated_columns_with_no_header(tmp_path):
    """Amethyst's addCellInfo names the columns positionally and only names the
    first N when the count is unexpected, so ten is part of the format."""
    path = tmp_path / "x.cellInfo.txt"
    rows = [
        ("AAA", 3, 2, 50.0, 1, 100.0, 3, 0, 3, 0),
        ("BBB", 1, 1, 0.0, 0, 0.0, 1, 0, 1, 2),
    ]

    assert write.write_cellinfo(path, rows) == 2

    lines = path.read_text().splitlines()
    assert len(lines) == 2, "one row per barcode, no header"
    assert all(len(line.split("\t")) == 10 for line in lines)
    assert lines[0].split("\t") == ["AAA", "3", "2", "50.00", "1", "100.00", "3", "0", "3", "0"]


def test_the_column_names_are_recorded_even_though_they_are_not_written(tmp_path):
    """The names exist for people reading the code and for a headed companion
    table; the file itself has no header, because Amethyst reads it by position."""
    assert len(write.CELLINFO_COLUMNS) == 10
    assert write.CELLINFO_COLUMNS[0] == "cell_id"


# --- the command that moved ---------------------------------------------------

def test_alnbase2h5_says_where_aggregation_went(tmp_path):
    """The name is kept for one major version because a removed command answers
    `No such command`, which teaches nothing."""
    result = CliRunner().invoke(
        facet,
        ["alnbase2h5", "--recipe", str(tmp_path / "old.toml"), "-o", str(tmp_path)],
    )

    assert result.exit_code != 0, "it must not look like it did the work"
    assert "alnbase-agg" in result.output
    assert "amethyst-h5" in result.output, "and say that facet still writes the format"


def test_facet_no_longer_carries_a_recipe_grammar():
    """The point of the whole change: one implementation, in alnbase-agg."""
    import amethyst_facet.alnbase as alnbase

    for gone in ("Recipe", "RecipeError", "ReadFilter", "CountRange"):
        assert not hasattr(alnbase, gone), f"{gone} should live only in alnbase_agg"

    with pytest.raises(ImportError):
        import amethyst_facet.alnbase.aggregate  # noqa: F401
