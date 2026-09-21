"""Tests for the input side: manifests, shard completeness, the cell key.

The fixtures write real parquet files and real manifests, because the point of
this module is to catch input that looks plausible and is not: a run that never
finished, a stale shard from a wider earlier run, a glob narrower than the run.
Each of those silently loses or double-counts cells, so each gets a test.
"""

import json
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from amethyst_facet.alnbase.hits import (
    Barcode,
    HitDataset,
    HitError,
    Manifest,
    compile_barcode,
    manifest_for,
)
from amethyst_facet.alnbase.recipe import RecipeError

REAL_MANIFEST = (
    Path(__file__).resolve().parents[2]
    / "docs/reference/examples/02-query-language/09-pads-and-the-widest-query"
    / "out/hits.manifest.json"
)


def write_run(
    tmp_path,
    stem="calls",
    shards=(("AAA", "BBB"), ("CCC",)),
    fields=("ref_name", "strand", "XB"),
    partition_by=("XB",),
    coordinate_base=0,
    contigs=("chr1", "chr2"),
    write_manifest=True,
    omit_files=(),
):
    """Write a run: one parquet per shard, plus its manifest.

    `shards` gives the barcodes in each shard, which is how a test says whether
    cells are shard-local.
    """
    names = []
    for i, barcodes in enumerate(shards):
        name = f"{stem}_0_{i}.parquet"
        names.append(name)
        if name in omit_files:
            continue
        n = len(barcodes)
        table = pa.table(
            {
                "shard": pa.array([i] * n, pa.uint32()),
                "record_id": pa.array(range(n), pa.uint64()),
                "ref_name": pa.array(["chr1"] * n),
                "strand": pa.array(["+"] * n),
                "XB": pa.array(list(barcodes)),
                "name": pa.array(["CG"] * n),
                "refr_pos": pa.array([100 + j for j in range(n)], pa.int64()),
                "read_base": pa.array(["C"] * n),
            }
        )
        pq.write_table(table, tmp_path / name)
    if write_manifest:
        (tmp_path / f"{stem}.manifest.json").write_text(
            json.dumps(
                {
                    "alnbase_version": "0.1.25",
                    "format_version": "9",
                    "coordinate_base": coordinate_base,
                    "run_id": f"run-{stem}",
                    "output": {
                        "files": names,
                        "partition_by": list(partition_by),
                        "fields": list(fields),
                        "only_hits": True,
                    },
                    "contigs": [{"name": c, "length": 1000} for c in contigs],
                    "result": {"rows": [len(b) for b in shards]},
                }
            )
        )
    return tmp_path


# ---------------------------------------------------------------------------
# manifests
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not REAL_MANIFEST.exists(), reason="example output not present")
def test_a_real_alnbase_manifest_loads():
    """Read against output alnbase actually wrote, not only our fixtures."""
    man = Manifest.load(REAL_MANIFEST)
    assert man.coordinate_base == 0
    assert man.partition_by == ("qname",)
    assert man.fields == ("ref_name", "strand")
    assert [f.name for f in man.files] == ["hits_0_0.parquet"]
    assert man.contigs == ("chr1",)
    assert man.stem == "hits"


def test_a_tag_type_code_is_not_part_of_the_column_name(tmp_path):
    """`--partition-by CB:Z` partitions by the column `CB`."""
    write_run(tmp_path, partition_by=("CB:Z",))
    man = Manifest.load(tmp_path / "calls.manifest.json")
    assert man.partition_by == ("CB",)


def test_manifest_name_is_derived_from_the_shard_name():
    assert manifest_for(Path("/d/calls_3_1.parquet")).name == "calls.manifest.json"
    assert manifest_for(Path("/d/one_0_0")).name == "one.manifest.json"
    with pytest.raises(HitError, match="not named like an alnbase hit table"):
        manifest_for(Path("/d/random.parquet"))


def test_a_non_manifest_json_is_reported_as_such(tmp_path):
    (tmp_path / "x.manifest.json").write_text('{"hello": 1}')
    with pytest.raises(HitError, match="does not look like an alnbase run manifest"):
        Manifest.load(tmp_path / "x.manifest.json")


# ---------------------------------------------------------------------------
# completeness
# ---------------------------------------------------------------------------


def test_a_complete_run_opens(tmp_path):
    write_run(tmp_path)
    ds = HitDataset.open(tmp_path / "*.parquet")
    assert len(ds.shards) == 2
    assert ds.coordinate_base == 0
    assert ds.contigs == ("chr1", "chr2")
    assert "XB" in ds.columns


def test_a_directory_or_a_list_works_too(tmp_path):
    write_run(tmp_path)
    assert len(HitDataset.open(tmp_path).shards) == 2
    both = [tmp_path / "calls_0_0.parquet", tmp_path / "calls_0_1.parquet"]
    assert len(HitDataset.open(both).shards) == 2


def test_the_same_shard_named_twice_is_counted_once(tmp_path):
    write_run(tmp_path)
    ds = HitDataset.open([tmp_path / "*.parquet", tmp_path / "calls_0_0.parquet"])
    assert len(ds.shards) == 2


def test_output_without_a_manifest_is_refused(tmp_path):
    """An unfinished or failed run: alnbase writes the manifest last."""
    write_run(tmp_path, write_manifest=False)
    with pytest.raises(HitError, match="no run manifest"):
        HitDataset.open(tmp_path / "*.parquet")


def test_a_manifest_listing_an_absent_shard_is_refused(tmp_path):
    write_run(tmp_path, omit_files=("calls_0_1.parquet",))
    with pytest.raises(HitError, match="absent: calls_0_1.parquet"):
        HitDataset.open(tmp_path / "*.parquet")


def test_a_stale_shard_from_an_earlier_wider_run_is_refused(tmp_path):
    """The hazard alnbase itself warns about: a glob spanning two runs."""
    write_run(tmp_path, shards=(("AAA",),))
    # What a previous -@ 2 run left behind, same naming, not in this manifest.
    pq.write_table(
        pa.table({"shard": pa.array([1], pa.uint32())}), tmp_path / "calls_1_0.parquet"
    )
    with pytest.raises(HitError, match="belong to no manifest"):
        HitDataset.open(tmp_path / "*.parquet")


def test_a_pattern_narrower_than_the_run_is_refused(tmp_path):
    """Aggregating half a run would drop whole cells with nothing to show it."""
    write_run(tmp_path)
    with pytest.raises(HitError, match="fewer shards than the run wrote"):
        HitDataset.open(tmp_path / "calls_0_0.parquet")


def test_two_runs_combine_when_they_agree(tmp_path):
    write_run(tmp_path, stem="a", shards=(("AAA",),))
    write_run(tmp_path, stem="b", shards=(("BBB",),))
    ds = HitDataset.open(tmp_path / "*.parquet")
    assert len(ds.shards) == 2
    assert len(ds.manifests) == 2


def test_runs_that_disagree_on_the_coordinate_base_are_refused(tmp_path):
    write_run(tmp_path, stem="a", shards=(("AAA",),), coordinate_base=0)
    write_run(tmp_path, stem="b", shards=(("BBB",),), coordinate_base=1)
    with pytest.raises(HitError, match="disagree about their coordinate base"):
        HitDataset.open(tmp_path / "*.parquet")


def test_runs_that_selected_different_fields_are_refused(tmp_path):
    write_run(tmp_path, stem="a", shards=(("AAA",),), fields=("ref_name", "XB"))
    write_run(tmp_path, stem="b", shards=(("BBB",),), fields=("ref_name", "strand", "XB"))
    with pytest.raises(HitError, match="do not share a schema"):
        HitDataset.open(tmp_path / "*.parquet")


def test_no_match_at_all_is_refused(tmp_path):
    with pytest.raises(HitError, match="no parquet shards matched"):
        HitDataset.open(tmp_path / "*.parquet")
    with pytest.raises(HitError, match="no such file"):
        HitDataset.open(tmp_path / "nope.parquet")


# ---------------------------------------------------------------------------
# coordinates
# ---------------------------------------------------------------------------


def test_hit_coordinates_are_converted_to_one_based(tmp_path):
    """alnbase hit tables are 0-based; every downstream reader here is 1-based."""
    write_run(tmp_path, coordinate_base=0)
    assert HitDataset.open(tmp_path / "*.parquet").to_one_based == 1


def test_a_run_already_one_based_needs_no_shift(tmp_path):
    write_run(tmp_path, coordinate_base=1)
    assert HitDataset.open(tmp_path / "*.parquet").to_one_based == 0


# ---------------------------------------------------------------------------
# the cell key
# ---------------------------------------------------------------------------


COLS = {"XB": "VARCHAR", "CB": "VARCHAR", "RG": "VARCHAR", "n": "BIGINT"}


def test_a_single_column_barcode():
    bc = compile_barcode("{XB}", COLS)
    assert bc.sql == 'CAST("XB" AS VARCHAR)'
    assert bc.columns == ("XB",)
    assert bc.defined_sql == '"XB" IS NOT NULL'


def test_literal_text_between_placeholders_is_kept():
    bc = compile_barcode("{RG}.{CB}", COLS)
    assert bc.sql == 'concat(CAST("RG" AS VARCHAR), \'.\', CAST("CB" AS VARCHAR))'
    assert bc.columns == ("RG", "CB")
    assert bc.defined_sql == '"RG" IS NOT NULL AND "CB" IS NOT NULL'


def test_leading_and_trailing_literals_are_kept():
    bc = compile_barcode("sample1_{CB}-x", COLS)
    assert bc.sql.startswith("concat('sample1_', ")
    assert bc.sql.endswith("'-x')")


def test_a_quote_in_the_literal_is_escaped():
    bc = compile_barcode("it's{CB}", COLS)
    duckdb.connect().execute(f"SELECT {bc.sql} FROM (SELECT 'z' AS \"CB\")")


def test_a_numeric_column_is_cast_rather_than_refused():
    bc = compile_barcode("{n}", COLS)
    got = duckdb.connect().execute(
        f'SELECT {bc.sql} FROM (SELECT 42::BIGINT AS "n")'
    ).fetchone()[0]
    assert got == "42"


def test_a_repeated_column_is_listed_once():
    bc = compile_barcode("{CB}-{CB}", COLS)
    assert bc.columns == ("CB",)


def test_an_unknown_column_says_how_to_carry_the_tag():
    with pytest.raises(RecipeError, match=r"alnbase query -F ZZ:Z"):
        compile_barcode("{ZZ}", COLS)


def test_an_empty_placeholder_is_refused():
    with pytest.raises(RecipeError, match="empty"):
        compile_barcode("{}", COLS)


def test_a_barcode_naming_no_column_is_refused():
    with pytest.raises(RecipeError, match="every read would land in one cell"):
        compile_barcode("onecell", COLS)


def test_the_compiled_barcode_runs():
    bc = compile_barcode("{RG}.{CB}", COLS)
    got = duckdb.connect().execute(
        f"SELECT {bc.sql} FROM (SELECT 'L1' AS \"RG\", 'AAA' AS \"CB\")"
    ).fetchone()[0]
    assert got == "L1.AAA"


def test_a_null_column_makes_the_barcode_undefined_not_shorter():
    """DuckDB's concat skips NULLs, so undefined barcodes are excluded by hand."""
    bc = compile_barcode("{RG}.{CB}", COLS)
    con = duckdb.connect()
    row = con.execute(
        f"SELECT {bc.sql}, {bc.defined_sql} "
        f"FROM (SELECT NULL::VARCHAR AS \"RG\", 'AAA' AS \"CB\")"
    ).fetchone()
    assert row[0] == ".AAA"  # what concat does on its own
    assert row[1] is False  # and why the row is not counted as a cell


# ---------------------------------------------------------------------------
# the sharding invariant
# ---------------------------------------------------------------------------


def test_cells_confined_to_one_shard_are_accepted(tmp_path):
    write_run(tmp_path, shards=(("AAA", "BBB"), ("CCC",)))
    ds = HitDataset.open(tmp_path / "*.parquet")
    con = duckdb.connect()
    locations = ds.check_cells_are_shard_local(con, compile_barcode("{XB}", ds.columns))
    assert {c: len(f) for c, f in locations.items()} == {"AAA": 1, "BBB": 1, "CCC": 1}


def test_a_cell_spanning_shards_is_refused_with_the_fix(tmp_path):
    """Measured, not inferred: this is the invariant per-shard output rests on."""
    write_run(tmp_path, shards=(("AAA", "BBB"), ("BBB", "CCC")), partition_by=("qname",))
    ds = HitDataset.open(tmp_path / "*.parquet")
    con = duckdb.connect()
    with pytest.raises(HitError) as exc:
        ds.check_cells_are_shard_local(con, compile_barcode("{XB}", ds.columns))
    message = str(exc.value)
    assert "1 cell(s) appear in more than one shard" in message
    assert "BBB in calls_0_0.parquet, calls_0_1.parquet" in message
    assert "partitioned by qname" in message
    assert "--partition-by XB:Z" in message


def test_a_split_cell_can_be_allowed_explicitly(tmp_path):
    write_run(tmp_path, shards=(("AAA",), ("AAA",)))
    ds = HitDataset.open(tmp_path / "*.parquet")
    con = duckdb.connect()
    locations = ds.check_cells_are_shard_local(
        con, compile_barcode("{XB}", ds.columns), allow_merge=True
    )
    assert len(locations["AAA"]) == 2


def test_a_refined_barcode_is_still_shard_local(tmp_path):
    """Partitioning by CB keeps `{RG}.{CB}` cells together: a refinement of it."""
    tmp = write_run(tmp_path, shards=(("AAA",), ("BBB",)))
    con = duckdb.connect()
    for i in range(2):
        path = tmp / f"calls_0_{i}.parquet"
        table = pq.read_table(path)
        table = table.append_column("RG", pa.array(["L1"] * table.num_rows))
        pq.write_table(table, path)
    ds = HitDataset.open(tmp / "*.parquet")
    locations = ds.check_cells_are_shard_local(con, compile_barcode("{RG}.{XB}", ds.columns))
    assert set(locations) == {"L1.AAA", "L1.BBB"}


def test_rows_with_no_barcode_are_not_counted_as_a_cell(tmp_path):
    tmp = write_run(tmp_path, shards=(("AAA", None),))
    ds = HitDataset.open(tmp / "*.parquet")
    con = duckdb.connect()
    locations = ds.cell_locations(con, compile_barcode("{XB}", ds.columns))
    assert set(locations) == {"AAA"}


def test_require_columns_names_what_is_missing(tmp_path):
    write_run(tmp_path)
    ds = HitDataset.open(tmp_path / "*.parquet")
    ds.require_columns(["XB", "name"])
    with pytest.raises(HitError, match="no column\\(s\\) qname"):
        ds.require_columns(["XB", "qname"])
