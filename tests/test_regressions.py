"""Regression tests for defects fixed in 1.3.0.

Each test names the behaviour that was wrong, so that a reintroduction of the
same defect fails here rather than silently changing someone's results.
"""

from pathlib import Path
import os
import stat

from click.testing import CliRunner
import h5py
import numpy as np
import polars as pl
import pytest

from amethyst_facet.cli.commands.facet import facet
from amethyst_facet.cli.parse.cli_options_parser import CLIOptionsParser, MissingBarcodeFile
import amethyst_facet as fct
from .util import cleanup_temp, TEMP_DIR


TEMP = Path(TEMP_DIR)

# Two contigs whose names agree in their first ten characters. A fixed S10
# chromosome dtype truncated both to b"chr1_KI270" and merged them.
LONG_CONTIGS = ["chr1_KI270706v1_random", "chr1_KI270707v1_random"]


def run(*args):
    """Invoke the facet CLI, raising whatever it raised."""
    result = CliRunner().invoke(facet, [str(a) for a in args])
    if result.exception and not isinstance(result.exception, SystemExit):
        raise result.exception
    return result


def observations(chroms=("chr1", "chr1"), positions=(10, 20), c=(1, 0), t=(0, 3)):
    return pl.DataFrame({"chr": list(chroms), "pos": list(positions), "c": list(c), "t": list(t)}).cast(
        {"chr": pl.String, "pos": pl.Int64, "c": pl.Int64, "t": pl.Int64}
    )


def write_v2(path, context="CG", barcode="bc1", name="1", data=None):
    fct.h5.Dataset(context, barcode, name, observations() if data is None else data, path).writev2()


def write_cov(path, rows):
    """premethyst .cov: chr, 1-based pos, percent methylated, t, c."""
    path.write_text("".join(f"{chrom}\t{pos}\t{pct:.2f}\t{t}\t{c}\n" for chrom, pos, pct, t, c in rows))


# --- chromosome name width ----------------------------------------------------

def test_long_contig_names_survive_cov_ingest(cleanup_temp):
    cov = TEMP / "cell.CG.cov"
    write_cov(cov, [(LONG_CONTIGS[0], 10, 100.0, 0, 1), (LONG_CONTIGS[1], 20, 0.0, 3, 0)])
    out = TEMP / "long.h5"

    run("calls2h5", "--barcode", "bc1", "--context", "CG", out, cov)

    with h5py.File(out) as f:
        names = [row["chr"].decode() for row in f["/CG/bc1/1"][:]]
    assert names == LONG_CONTIGS


def test_long_contig_names_survive_aggregation(cleanup_temp):
    path = TEMP / "long_agg.h5"
    write_v2(path, data=observations(chroms=LONG_CONTIGS, positions=(5, 5), c=(1, 3), t=(0, 0)))

    run("agg", "-u", "100", path)

    with h5py.File(path) as f:
        windows = f["/CG/bc1/100:100+1"][:]
    # One window per contig, each holding its own counts, not one merged window.
    assert [row["chr"].decode() for row in windows] == LONG_CONTIGS
    assert [int(row["c"]) for row in windows] == [1, 3]


def test_chr_width_is_sized_to_the_data():
    from amethyst_facet.h5.dataset import chr_width, observations_v2_dtype, sized_dtype

    assert chr_width([b"chr1"]) == 10, "a short name still gets at least the historical width"
    assert chr_width(["chr1_KI270706v1_random"]) == 22
    assert dict(sized_dtype(observations_v2_dtype, ["chrUn_KI270742v1"]))["chr"] == "S16"


# --- field order --------------------------------------------------------------

def test_both_writers_agree_on_field_order(cleanup_temp):
    """calls2h5 wrote (chr, pos, t, c) while agg and convert wrote (chr, pos, c, t)."""
    cov = TEMP / "order.CG.cov"
    write_cov(cov, [("chr1", 10, 100.0, 0, 1)])
    ingested, aggregated = TEMP / "ingested.h5", TEMP / "aggregated.h5"

    run("calls2h5", "--barcode", "bc1", "--context", "CG", ingested, cov)
    write_v2(aggregated)

    expected = ("chr", "pos", "c", "t")
    with h5py.File(ingested) as f:
        assert f["/CG/bc1/1"].dtype.names == expected
    with h5py.File(aggregated) as f:
        assert f["/CG/bc1/1"].dtype.names == expected


def test_cov_counts_land_in_the_right_fields(cleanup_temp):
    cov = TEMP / "counts.CG.cov"
    write_cov(cov, [("chr1", 10, 100.0, 0, 7)])  # t=0 unmethylated, c=7 methylated
    out = TEMP / "counts.h5"

    run("calls2h5", "--barcode", "bc1", "--context", "CG", out, cov)

    with h5py.File(out) as f:
        row = f["/CG/bc1/1"][0]
    assert (int(row["c"]), int(row["t"])) == (7, 0)


# --- calls2h5 -----------------------------------------------------------------

def test_scalemethyl_parquet_yields_one_dataset_per_context(cleanup_temp):
    """partition_by(as_dict=True) keys groups by tuple, which failed validation."""
    parquet = TEMP / "cell.parquet"
    pl.DataFrame({
        "chr": ["chr1", "chr1", "chr1"],
        "pos": [10, 20, 30],
        "methylated": [1, 0, 2],
        "unmethylated": [0, 3, 1],
        "context": ["CG", "CH", "CG"],
    }).write_parquet(parquet)
    out = TEMP / "scale.h5"

    run("calls2h5", "--barcode", "bc1", out, parquet)

    with h5py.File(out) as f:
        assert sorted(set(f.keys()) - {"metadata"}) == ["CG", "CH"]
        assert len(f["/CG/bc1/1"]) == 2
        assert len(f["/CH/bc1/1"]) == 1


def test_overwrite_can_replace_an_existing_target(cleanup_temp):
    """The collision check ran against a target that mode='w' was about to discard."""
    cov = TEMP / "again.CG.cov"
    write_cov(cov, [("chr1", 10, 100.0, 0, 1)])
    out = TEMP / "again.h5"

    run("calls2h5", "--barcode", "bc1", "--context", "CG", out, cov)
    run("calls2h5", "--barcode", "bc1", "--context", "CG", out, cov)

    with h5py.File(out) as f:
        assert len(f["/CG/bc1/1"]) == 1


def test_dry_run_does_not_create_the_target(cleanup_temp):
    cov = TEMP / "dry.CG.cov"
    write_cov(cov, [("chr1", 10, 100.0, 0, 1)])
    out = TEMP / "dry.h5"

    run("calls2h5", "--dry-run", "--barcode", "bc1", "--context", "CG", out, cov)

    assert not out.exists()


def test_two_parse_formats_that_both_match(cleanup_temp):
    """A walrus-precedence slip made the conflict check raise UnboundLocalError."""
    cov = TEMP / "ACTG.CG.cov"
    write_cov(cov, [("chr1", 10, 100.0, 0, 1)])
    out = TEMP / "parsed.h5"

    # parse placeholders match across "/", so anchor the formats on the
    # directory rather than letting {ignore} swallow part of the barcode.
    run("calls2h5", "--parse", f"{TEMP}/{{barcode}}.{{context}}.cov",
        "--parse", f"{TEMP}/{{barcode}}.{{context}}.{{ext}}", out, cov)

    with h5py.File(out) as f:
        assert "/CG/ACTG/1" in f


def test_conflicting_parse_formats_are_reported(cleanup_temp):
    cov = TEMP / "CELL.CG.cov"
    write_cov(cov, [("chr1", 10, 100.0, 0, 1)])
    out = TEMP / "conflict.h5"

    # Both formats match, but the second takes "CG.cov" as the context.
    with pytest.raises(ValueError, match="non-conflicting"):
        run("calls2h5", "--parse", f"{TEMP}/{{barcode}}.{{context}}.cov",
            "--parse", f"{TEMP}/{{barcode}}.{{context}}", out, cov)


# --- exceptions ---------------------------------------------------------------

def test_dataset_exception_carries_its_message():
    """super().__init__(self) put the exception in its own args, so str() recursed."""
    dataset = fct.h5.Dataset("CG", "bc1", "1", observations())
    with pytest.raises(fct.h5.dataset.InvalidWindowsDtype) as excinfo:
        dataset.windows
    assert "Attempted invalid conversion" in str(excinfo.value)
    assert "barcode='bc1'" in str(excinfo.value)


def test_blank_variable_window_name_is_reported():
    from amethyst_facet.cli.parse.variable_windows_parser import InvalidName, VariableWindowsParser

    with pytest.raises(InvalidName):
        VariableWindowsParser().parse("  =windows.tsv")


# --- barcode subsetting -------------------------------------------------------

def test_only_barcodes_restricts_and_skip_barcodes_skips(cleanup_temp):
    """agg passed the filename through as if it were a set of barcodes."""
    path = TEMP / "subset.h5"
    for barcode in ("bcA", "bcB", "bcC"):
        write_v2(path, barcode=barcode)

    only_file = TEMP / "only.txt"
    only_file.write_text("bcA\n")
    skip_file = TEMP / "skip.txt"
    skip_file.write_text("bcA\n")

    only_out, skip_out = TEMP / "only_out.h5", TEMP / "skip_out.h5"
    run("agg", "-u", "500", "--only-barcodes", only_file, "-o", only_out, path)
    run("agg", "-u", "500", "--skip-barcodes", skip_file, "-o", skip_out, path)

    with h5py.File(only_out) as f:
        assert list(f["/CG"].keys()) == ["bcA"]
    with h5py.File(skip_out) as f:
        assert sorted(f["/CG"].keys()) == ["bcB", "bcC"]


def test_a_missing_barcode_file_is_named_as_missing():
    """`if not Path(f).exists:` tested the bound method, which is always truthy."""
    with pytest.raises(MissingBarcodeFile):
        CLIOptionsParser().read_barcode_file("does_not_exist.txt")


# --- convert ------------------------------------------------------------------

def test_convert_honours_the_dataset_names_it_is_given(cleanup_temp):
    v1 = TEMP / "v1.h5"
    fct.h5.Dataset("CG", "bc1", "1", observations(), v1).writev1()
    out = TEMP / "converted.h5"

    run("convert", "-n", "obs", out, v1)

    with h5py.File(out) as f:
        assert "/CG/bc1/obs" in f
        assert "/CG/bc1/1" not in f, "the -n name was ignored and '1' used regardless"


def test_convert_refuses_a_v2_file(cleanup_temp):
    """ReaderV1 bypassed the format check, so this silently did nothing."""
    v2 = TEMP / "already_v2.h5"
    write_v2(v2)
    out = TEMP / "reconverted.h5"

    with pytest.raises(fct.h5.reader.ReaderFileMismatch):
        run("convert", out, v2)


# --- inputs -------------------------------------------------------------------

def test_a_missing_input_is_an_error_not_a_new_file(cleanup_temp):
    missing = TEMP / "typo.h5"

    with pytest.raises(fct.h5.reader.ReaderMissingFile):
        run("agg", "-u", "500", "-o", TEMP / "out.h5", missing)

    assert not missing.exists(), "a mistyped input path was created as an empty file"


def test_a_read_only_input_can_be_aggregated_to_a_new_file(cleanup_temp):
    path = TEMP / "readonly.h5"
    write_v2(path)
    os.chmod(path, stat.S_IRUSR)
    out = TEMP / "readonly_out.h5"
    try:
        run("agg", "-u", "500", "-o", out, path)
    finally:
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)

    with h5py.File(out) as f:
        assert "/CG/bc1/500:500+1" in f


def test_reading_a_version_does_not_create_the_file(cleanup_temp):
    ghost = TEMP / "ghost.h5"

    assert fct.h5.read_version(ghost) is None
    assert not ghost.exists()


# --- window output ------------------------------------------------------------

def test_stepped_windows_do_not_start_before_the_first_coordinate(cleanup_temp):
    path = TEMP / "stepped.h5"
    write_v2(path, data=observations(chroms=("chr1",), positions=(100,), c=(1,), t=(1,)))

    run("agg", "-u", "1000:500", path)

    with h5py.File(path) as f:
        starts = [int(row["start"]) for row in f["/CG/bc1/1000:500+1"][:]]
    assert starts == [1], f"expected only the window anchored at the offset, got starts {starts}"


def test_several_observations_datasets_do_not_collide(cleanup_temp):
    path = TEMP / "two_obs.h5"
    write_v2(path, name="1")
    write_v2(path, name="obs_b")

    run("agg", "-u", "500", path)

    with h5py.File(path) as f:
        assert "/CG/bc1/500:500+1" in f, "the conventional '1' keeps the plain window name"
        assert "/CG/bc1/obs_b.500:500+1" in f, "a second observations dataset is qualified, not collided"


def test_rerunning_agg_needs_overwrite(cleanup_temp):
    path = TEMP / "rerun.h5"
    write_v2(path)

    run("agg", "-u", "500", path)
    with pytest.raises(fct.h5.dataset.DatasetAlreadyExists):
        run("agg", "-u", "500", path)
    run("agg", "-u", "500", "--overwrite", path)

    with h5py.File(path) as f:
        assert "/CG/bc1/500:500+1" in f


# --- delete -------------------------------------------------------------------

def test_delete_refuses_to_remove_the_version_marker(cleanup_temp):
    path = TEMP / "metadata.h5"
    write_v2(path)

    result = run("delete", "context", "metadata", path)

    assert result.exit_code != 0
    with h5py.File(path) as f:
        assert "/metadata/version" in f


def test_delete_reports_a_v1_file_clearly(cleanup_temp):
    v1 = TEMP / "delete_v1.h5"
    fct.h5.Dataset("CG", "bc1", "1", observations(), v1).writev1()

    result = run("delete", "dataset", "1", v1)

    assert result.exit_code != 0
    assert "facet convert" in result.output


def test_delete_validates_every_file_before_changing_any(cleanup_temp):
    good = TEMP / "good.h5"
    write_v2(good)
    missing = TEMP / "absent.h5"

    result = run("delete", "dataset", "1", good, missing)

    assert result.exit_code != 0
    with h5py.File(good) as f:
        assert "/CG/bc1/1" in f, "an unusable file in the list must not leave earlier files edited"


# --- parallel workers ---------------------------------------------------------

def test_variable_windows_aggregate_in_parallel_workers(cleanup_temp):
    """DuckDB deadlocked in forked workers, so the pool uses spawn."""
    paths = [TEMP / "par1.h5", TEMP / "par2.h5"]
    for path in paths:
        write_v2(path)
    windows = TEMP / "windows.tsv"
    windows.write_text("chr\tstart\tend\nchr1\t1\t100\n")

    run("agg", "-v", f"w={windows}", "-p", 2, *paths)

    for path in paths:
        with h5py.File(path) as f:
            assert "/CG/bc1/w" in f


def test_uniform_windows_aggregate_in_parallel_workers(cleanup_temp):
    paths = [TEMP / "upar1.h5", TEMP / "upar2.h5"]
    for path in paths:
        write_v2(path)

    run("agg", "-u", "500", "-p", 2, *paths)

    for path in paths:
        with h5py.File(path) as f:
            assert "/CG/bc1/500:500+1" in f


def test_a_worker_failure_is_reported_once(cleanup_temp):
    """Pickling a custom exception back from a worker nested its message in itself."""
    good = TEMP / "good_par.h5"
    write_v2(good)
    missing = TEMP / "missing_par.h5"

    with pytest.raises(RuntimeError) as excinfo:
        run("agg", "-u", "500", "-p", 2, good, missing)

    message = str(excinfo.value)
    assert message.count("does not exist") <= 1, f"message repeats itself: {message}"


def test_delete_runs_in_parallel_and_counts_what_it_removed(cleanup_temp):
    paths = [TEMP / "del1.h5", TEMP / "del2.h5"]
    for path in paths:
        write_v2(path)
        write_v2(path, name="500")

    result = run("delete", "-p", 2, "dataset", "500", *paths)

    assert result.exit_code == 0
    for path in paths:
        with h5py.File(path) as f:
            assert "/CG/bc1/500" not in f
            assert "/CG/bc1/1" in f


# --- the handle cache ---------------------------------------------------------

def handles_module():
    """The handles *module*.

    `amethyst_facet.h5.handles` is the cache dictionary, which the package's
    star-import binds over the submodule of the same name, so the module has to
    be reached through sys.modules.
    """
    from importlib import import_module

    return import_module("amethyst_facet.h5.handles")


#
# Cached handles are keyed by path, and a path is not an identity. These two
# cases produced work that appeared to succeed and left nothing on disk.

def test_a_deleted_file_is_not_served_from_the_handle_cache(cleanup_temp):
    """HDF5 keeps writing to an unlinked inode, so a handle cached for a path
    that has since been deleted accepted every write and created no file."""
    handles = handles_module()

    path = TEMP / "unlinked.h5"
    abandoned = handles.open(path, mode="w")
    abandoned.__enter__()  # never released, as an unfinished reader leaves it
    assert path.exists()
    path.unlink()

    with handles.open(path, mode="a") as file:
        file.create_dataset("/metadata/version", data=fct.h5.version)

    assert path.exists(), "the write went to a handle whose file was gone"
    with h5py.File(path, "r") as file:
        assert "/metadata/version" in file


def test_a_replaced_file_is_not_served_from_the_handle_cache(cleanup_temp):
    """Same path, different file: the cached handle still pointed at the old one,
    so a reader saw contents that were no longer there."""
    handles = handles_module()

    path = TEMP / "replaced.h5"
    abandoned = handles.open(path, mode="w")
    abandoned.__enter__()
    with h5py.File(TEMP / "other.h5", "w") as file:
        file.create_dataset("/marker", data=1)
    os.replace(TEMP / "other.h5", path)

    with handles.open(path, mode="r") as file:
        assert "/marker" in file, "served the handle for the file that was replaced"


def test_a_stale_handles_cleanup_cannot_close_the_file_that_replaced_it(cleanup_temp):
    """The abandoned caller decrements its own handle, not whatever now sits at
    that path, so its late cleanup cannot close a file someone else is using."""
    handles = handles_module()

    path = TEMP / "succession.h5"
    abandoned = handles.open(path, mode="w")
    abandoned.__enter__()
    path.unlink()

    with handles.open(path, mode="a") as live:
        abandoned.__exit__(None, None, None)  # the late cleanup
        assert live, "the live handle was closed by the abandoned one's cleanup"
        live.create_dataset("/metadata/version", data=fct.h5.version)

    assert path.exists()
