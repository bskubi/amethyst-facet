"""The seam: an alnbase_agg product written as Amethyst H5 and premethyst cellInfo.

alnbase_agg compiles the recipe and does the counting; these tests are about what
facet does with the result, so every assertion is on the file: which datasets
exist, what dtype and order the rows have, and what /metadata says.

The counts are worked out by hand from the rows below, so a change in the
aggregation that shifts a number has to be justified rather than absorbed.
"""

import json
import textwrap

import h5py
import numpy as np
import pytest

duckdb = pytest.importorskip("duckdb")
pytest.importorskip("alnbase_agg")

from alnbase_agg import Aggregation, Recipe  # noqa: E402
from alnbase_agg import writers as agg_writers  # noqa: E402

import amethyst_facet as fct  # noqa: E402
import amethyst_facet.alnbase.writers  # noqa: E402,F401  -- registers the writers


# (qname, record_id, cell, chr, refr_pos, query). Positions are 0-based, as
# alnbase writes them; every assertion below is on the 1-based positions that
# reach the file.
#
#   AAA  a methylated CG covered by both mates, so it collapses to one call,
#        an unmethylated CG on another contig, and a third on a long contig name
#   BBB  one methylated CH and nothing else: the read filter rejects it, so BBB
#        gets no dataset but still gets a cellInfo row
#   CCC  one CG and one unmethylated CH, so it has a dataset in both contexts
ROWS = [
    ("r1", 1, "AAA", "chr2", 100, "CG"),
    ("r1", 2, "AAA", "chr2", 100, "CG"),
    ("r1", 1, "AAA", "chr10", 50, "TG"),
    ("r2", 3, "AAA", "chr1_KI270706v1_random", 900, "CG"),
    ("r3", 4, "BBB", "chr2", 100, "CHH"),
    ("r4", 5, "CCC", "chr2", 300, "CG"),
    ("r4", 5, "CCC", "chr2", 400, "THH"),
]

CONTIGS = ["chr2", "chr10", "chr1_KI270706v1_random"]

RECIPE = textwrap.dedent("""
    [context.CG]
    c = ["CG"]
    t = ["TG"]

    [context.CH]
    c = ["CHG", "CHH"]
    t = ["THG", "THH"]

    [cell]
    barcode = "{XB}"

    [read_filter.CH]
    rules = [{ sites = "1+", pass = "level < 0.5" }]

    [output.sites]
    by = ["cell", "site"]

    [output.cells]
    by = ["cell"]
    units = true
    positions = true
""")


def write_hits(tmp_path, con, rows=ROWS):
    """Write the rows as alnbase does: a parquet with the manifest in its footer."""
    doc = {
        "alnbase_version": "0.1.25",
        "format_version": "9",
        "coordinate_base": 0,
        "run_id": "seam-test",
        "output": {
            "partition_by": ["qname"],
            "fields": ["qname", "record_id", "XB", "ref_name", "refr_pos", "name"],
            "only_hits": True,
            "files": ["calls_0_0.parquet"],
        },
        "query_files": [
            {
                "path": "queries.toml",
                "text": "".join(
                    f"[query.{name}]\npat = \"x\"\n"
                    for name in ("CG", "TG", "CHG", "CHH", "THG", "THH")
                ),
            }
        ],
        "contigs": [{"name": name, "length": 1000} for name in CONTIGS],
    }
    values = ",\n".join(
        "('{}', {}, '{}', '{}', {}, '{}')".format(*row) for row in rows
    )
    select = (
        f"SELECT * FROM (VALUES\n{values}\n) AS t("
        f"qname, record_id, XB, ref_name, refr_pos, name)"
    )
    path = tmp_path / "calls_0_0.parquet"
    metadata = json.dumps(doc).replace("'", "''")
    con.execute(
        f"COPY ({select}) TO '{path}' "
        f"(FORMAT PARQUET, KV_METADATA {{alnbase_manifest: '{metadata}'}})"
    )
    (tmp_path / "calls.manifest.json").write_text(json.dumps(doc))
    return str(path)


@pytest.fixture
def written(tmp_path):
    """Aggregate the rows and write both formats, returning the two paths."""
    con = duckdb.connect()
    hits = write_hits(tmp_path, con)
    recipe_path = tmp_path / "recipe.toml"
    h5 = tmp_path / "sample.h5"
    cellinfo = tmp_path / "sample.cellInfo.txt"
    recipe_path.write_text(
        RECIPE
        + f'\n[output.sites.amethyst-h5]\npath = "{h5}"\n'
        + f'\n[output.cells.premethyst-cellinfo]\npath = "{cellinfo}"\n'
    )
    recipe = Recipe.load(recipe_path)
    agg = Aggregation.open(recipe, hits=hits, con=con)
    for name in ("sites", "cells"):
        product = recipe.products[name]
        agg_writers.write(
            agg.relation(name),
            product.writers[0],
            agg_writers.WriteContext(product, recipe, agg.manifest, agg.con),
        )
    yield h5, cellinfo
    con.close()


# ---------------------------------------------------------------------------
# the H5
# ---------------------------------------------------------------------------


def test_a_dataset_is_written_per_cell_and_context(written):
    h5, _ = written
    with h5py.File(h5, "r") as file:
        assert "/CG/AAA/1" in file
        assert "/CG/CCC/1" in file
        assert "/CH/CCC/1" in file
        # AAA observed no CH, and BBB's one read was rejected, so neither gets a
        # dataset: premethyst-derived files read the same way.
        assert "/CH/AAA" not in file
        assert "/CG/BBB" not in file


def test_positions_reach_the_file_one_based(written):
    """The 0-based 100 in the hit table is the 101 Amethyst expects.

    This is the one error in the pipeline that nothing downstream can catch, and
    the shift comes from the manifest's declared base rather than a literal +1.
    """
    h5, _ = written
    with h5py.File(h5, "r") as file:
        rows = file["/CG/AAA/1"][:]
    assert set(rows["pos"]) == {51, 901, 101}


def test_the_rows_are_ordered_by_contig_then_position(written):
    """Amethyst reads one contiguous block per contig, so order is part of the format.

    Bytewise contig order puts chr10 before chr1_KI270706v1_random ('0' < '_')
    and both before chr2, which is DuckDB's VARCHAR order and numpy's order for
    the fixed-width byte strings the file holds.
    """
    h5, _ = written
    with h5py.File(h5, "r") as file:
        rows = file["/CG/AAA/1"][:]
    assert [chrom.decode() for chrom in rows["chr"]] == [
        "chr10",
        "chr1_KI270706v1_random",
        "chr2",
    ]
    assert list(rows["pos"]) == [51, 901, 101]


def test_a_long_contig_name_is_not_truncated(written):
    """A hardcoded S10 would silently merge every chr1_* contig into one."""
    h5, _ = written
    with h5py.File(h5, "r") as file:
        rows = file["/CG/AAA/1"][:]
    assert b"chr1_KI270706v1_random" in set(rows["chr"])


def test_the_dtype_is_amethyst_v2_observations(written):
    h5, _ = written
    with h5py.File(h5, "r") as file:
        dtype = file["/CG/CCC/1"].dtype
    assert [name for name in dtype.names] == ["chr", "pos", "c", "t"]
    assert dtype["pos"] == np.dtype("<i8")


def test_mates_covering_one_position_are_one_call(written):
    """AAA's chr2:101 is covered by both mates and appears once, methylated once."""
    h5, _ = written
    with h5py.File(h5, "r") as file:
        rows = file["/CG/AAA/1"][:]
    at_101 = [row for row in rows if row["pos"] == 101]
    assert len(at_101) == 1
    assert (at_101[0]["c"], at_101[0]["t"]) == (1, 0)


def test_a_position_no_read_covered_in_a_context_is_not_a_zero_row(written):
    """CCC's CG dataset holds its one CG and not its CH position.

    A position with no observation in a context is not an observation of zero
    methylation, and Amethyst counts rows.
    """
    h5, _ = written
    with h5py.File(h5, "r") as file:
        assert list(file["/CG/CCC/1"]["pos"]) == [301]
        assert list(file["/CH/CCC/1"]["pos"]) == [401]


def test_the_file_records_what_wrote_it(written):
    h5, _ = written
    with h5py.File(h5, "r") as file:
        assert file["/metadata/version"][()].decode() == fct.h5.version
        assert int(file["/metadata/coordinate_base"][()]) == 1
        assert file["/metadata/alnbase_run_ids"][()].decode() == "seam-test"
        assert "facet" in file["/metadata/written_by"][()].decode()
        assert file["/metadata/recipe"][()].decode() == "recipe.toml"


def test_an_unverified_file_does_not_claim_to_have_been_verified(written):
    """The fixture passes no reference, so there is no result to record."""
    h5, _ = written
    with h5py.File(h5, "r") as file:
        assert "reference_check" not in file["/metadata"]


def test_the_reference_check_is_recorded_when_there_was_one(tmp_path):
    """alnbase-agg checks the coordinates; the H5 is where the evidence lands.

    Passed through `WriteContext`, so the writer records what the check found
    without knowing how it was done -- the check reads hit rows and a FASTA and
    has nothing to do with HDF5.
    """
    con = duckdb.connect()
    hits = write_hits(tmp_path, con)
    recipe_path = tmp_path / "recipe.toml"
    h5 = tmp_path / "checked.h5"
    recipe_path.write_text(RECIPE + f'\n[output.sites.amethyst-h5]\npath = "{h5}"\n')
    recipe = Recipe.load(recipe_path)
    agg = Aggregation.open(recipe, hits=hits, con=con)
    product = recipe.products["sites"]

    agg_writers.write(
        agg.relation("sites"),
        product.writers[0],
        agg_writers.WriteContext(
            product, recipe, agg.manifest, agg.con,
            reference_check="ref.fa: 2,000/2,000 sampled positions hold the expected base",
        ),
    )

    with h5py.File(h5, "r") as file:
        assert "2,000/2,000" in file["/metadata/reference_check"][()].decode()
    con.close()


def test_a_product_with_no_rows_still_gets_a_file(tmp_path):
    """An empty result is a result; a missing file is indistinguishable from a crash."""
    con = duckdb.connect()
    hits = write_hits(tmp_path, con, rows=[("r1", 1, "AAA", "chr2", 100, "CHH")])
    h5 = tmp_path / "empty.h5"
    recipe_path = tmp_path / "recipe.toml"
    recipe_path.write_text(RECIPE + f'\n[output.sites.amethyst-h5]\npath = "{h5}"\n')
    recipe = Recipe.load(recipe_path)
    agg = Aggregation.open(recipe, hits=hits, con=con)
    product = recipe.products["sites"]
    agg_writers.write(
        agg.relation("sites"),
        product.writers[0],
        agg_writers.WriteContext(product, recipe, agg.manifest, agg.con),
    )
    with h5py.File(h5, "r") as file:
        assert list(file.keys()) == ["metadata"]
    con.close()


# ---------------------------------------------------------------------------
# cellInfo
# ---------------------------------------------------------------------------


def test_cellinfo_has_premethysts_ten_positional_columns(written):
    _, cellinfo = written
    lines = cellinfo.read_text().splitlines()
    assert all(len(line.split("\t")) == 10 for line in lines)
    # No header: Amethyst's addCellInfo names the columns by position.
    assert lines[0].split("\t")[0] == "AAA"


def test_cellinfo_counts_calls_for_cov_and_positions_for_cg_cov(written):
    """AAA made three CG calls at three positions, two of them methylated."""
    _, cellinfo = written
    row = dict(
        zip(
            ("cell", "cov", "cg_cov", "mcg", "ch_cov", "mch", "frag", "pair", "single", "rej"),
            cellinfo.read_text().splitlines()[0].split("\t"),
        )
    )
    assert row == {
        "cell": "AAA", "cov": "3", "cg_cov": "3", "mcg": "66.67",
        "ch_cov": "0", "mch": "0.00", "frag": "2", "pair": "1", "single": "1",
        "rej": "0",
    }


def test_every_cell_gets_a_row_including_one_with_no_datasets(written):
    """BBB's only read was rejected, so a threshold can be revisited without re-running."""
    _, cellinfo = written
    rows = {line.split("\t")[0]: line.split("\t") for line in cellinfo.read_text().splitlines()}
    assert set(rows) == {"AAA", "BBB", "CCC"}
    assert rows["BBB"][1] == "0"   # no coverage
    assert rows["BBB"][9] == "1"   # one read rejected by the filter


# ---------------------------------------------------------------------------
# what the writers refuse
# ---------------------------------------------------------------------------


def _write_only(tmp_path, extra, product_name):
    con = duckdb.connect()
    hits = write_hits(tmp_path, con)
    recipe_path = tmp_path / "recipe.toml"
    recipe_path.write_text(RECIPE + extra)
    recipe = Recipe.load(recipe_path)
    agg = Aggregation.open(recipe, hits=hits, con=con)
    product = recipe.products[product_name]
    try:
        agg_writers.write(
            agg.relation(product_name),
            product.writers[0],
            agg_writers.WriteContext(product, recipe, agg.manifest, agg.con),
        )
    finally:
        con.close()


def test_an_h5_over_a_window_product_points_at_facet_agg(tmp_path):
    extra = textwrap.dedent(f"""
        [output.windows]
        by = ["cell", "window"]
        window = 500

        [output.windows.amethyst-h5]
        path = "{tmp_path / 'w.h5'}"
    """)
    with pytest.raises(agg_writers.WriterError, match="facet agg"):
        _write_only(tmp_path, extra, "windows")


def test_a_cellinfo_over_a_product_without_read_counts_names_the_key(tmp_path):
    extra = textwrap.dedent(f"""
        [output.plain]
        by = ["cell"]

        [output.plain.premethyst-cellinfo]
        path = "{tmp_path / 'c.txt'}"
    """)
    with pytest.raises(agg_writers.WriterError, match="units and positions = true"):
        _write_only(tmp_path, extra, "plain")


def test_a_cellinfo_naming_a_context_the_product_lacks_is_refused(tmp_path):
    extra = textwrap.dedent(f"""
        [output.cg_only]
        by = ["cell"]
        contexts = ["CG"]
        units = true
        positions = true

        [output.cg_only.premethyst-cellinfo]
        path = "{tmp_path / 'c.txt'}"
        ch = "CH"
    """)
    with pytest.raises(agg_writers.WriterError, match="does not count"):
        _write_only(tmp_path, extra, "cg_only")


# ---------------------------------------------------------------------------
# discovery
# ---------------------------------------------------------------------------


def test_the_formats_are_found_without_importing_facet_by_hand():
    """The entry point is what makes `alnbase-agg run` write an Amethyst file.

    Without it a recipe naming amethyst-h5 fails at its last step with "nothing
    here writes it", which would be true only because nobody imported facet. This
    runs in a subprocess on purpose: importing facet in this one has already
    registered the writers, so in-process the check would pass either way.
    """
    import subprocess
    import sys

    result = subprocess.run(
        [sys.executable, "-c",
         "import alnbase_agg.writers as w; print(' '.join(w.load_plugins()))"],
        capture_output=True, text=True, check=True,
    )
    assert "amethyst-h5" in result.stdout.split()
    assert "premethyst-cellinfo" in result.stdout.split()
