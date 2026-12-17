"""Regressions for the bugs found in the December 2026 review."""

import h5py
import numpy as np
import pytest
from click.testing import CliRunner

from amethyst_facet.cli.commands.facet import facet

OBS = [("chr", "S10"), ("pos", "<i8"), ("c", "<i8"), ("t", "<i8")]


def v2(path, cells, context="CG", extra_metadata=False):
    with h5py.File(path, "w") as f:
        f.create_dataset("metadata/version", data="amethyst2.0.0")
        if extra_metadata:
            f.create_dataset("metadata/coordinate_base", data=1)
        for name, rows in cells.items():
            f[f"{context}/{name}/1"] = np.array(rows, dtype=OBS)
    return path


def test_observations_below_the_offset_are_warned_about(tmp_path):
    from loguru import logger
    h5 = v2(tmp_path / "a.h5", {"AAA": [(b"chr1", 0, 5, 0), (b"chr1", 1, 1, 0), (b"chr1", 499, 0, 7)]})
    messages = []
    sink = logger.add(lambda m: messages.append(str(m)), level="WARNING")
    try:
        result = CliRunner().invoke(facet, ["agg", "-u", "1000", "-u", "zero=1000+0", str(h5)])
    finally:
        logger.remove(sink)
    assert result.exit_code == 0, result.output
    assert any("1 observation(s)" in m and "below position 1" in m for m in messages)
    assert not any("zero" in m for m in messages)
    with h5py.File(h5) as f:
        assert f["CG/AAA/1000:1000+1"][()]["c"].tolist() == [1]      # position 0 is in no window, as warned
        assert f["CG/AAA/zero"][()]["c"].tolist() == [6]


def test_an_empty_only_barcodes_file_is_an_error_not_every_barcode(tmp_path):
    h5 = v2(tmp_path / "a.h5", {"AAA": [(b"chr1", 5, 1, 0)], "CCC": [(b"chr1", 5, 1, 0)]})
    empty = tmp_path / "empty.txt"
    empty.write_text("\n")
    result = CliRunner().invoke(facet, ["agg", "-u", "100", "--only-barcodes", str(empty), str(h5)])
    assert result.exit_code != 0
    with h5py.File(h5) as f:
        assert list(f["CG/AAA"]) == ["1"] and list(f["CG/CCC"]) == ["1"]
    # an empty list of barcodes to skip is still fine
    assert CliRunner().invoke(facet, ["agg", "-u", "100", "--skip-barcodes", str(empty), str(h5)]).exit_code == 0


def test_the_same_file_twice_is_one_input_with_workers(tmp_path):
    a = v2(tmp_path / "p0.h5", {"AAA": [(b"chr1", 5, 1, 0)]})
    b = v2(tmp_path / "p1.h5", {"AAA": [(b"chr1", 5, 1, 0)]})
    result = CliRunner().invoke(facet, ["agg", "-u", "w=100", "-p", "2", str(a), str(a), "-g", str(tmp_path / "p[01].h5")])
    assert result.exit_code == 0, result.output
    for path in (a, b):
        with h5py.File(path) as f:
            assert len(f["CG/AAA/w"]) == 1


def test_no_window_dataset_is_written_for_a_cell_without_observations(tmp_path):
    h5 = v2(tmp_path / "a.h5", {"EMPTY": [], "AAA": [(b"chr1", 5, 1, 0)]})
    assert CliRunner().invoke(facet, ["agg", "-u", "w=100", str(h5)]).exit_code == 0
    with h5py.File(h5) as f:
        assert "w" in f["CG/AAA"] and "w" not in f["CG/EMPTY"]


def cov(folder, name, rows):
    folder.mkdir(parents=True, exist_ok=True)
    (folder / name).write_text("".join(f"{c}\t{p}\t{pct}\t{t}\t{m}\n" for c, p, pct, t, m in rows))


def test_calls2h5_glob_is_expanded_and_ignore_means_any_directories(tmp_path):
    deep = tmp_path / "one" / "two" / "cov"
    cov(deep, "AAA.CG.cov", [("chr1", 10, 100.0, 0, 2)])
    cov(deep, "CCC.CG.cov", [("chr1", 20, 0.0, 3, 0)])
    out = tmp_path / "out.h5"
    result = CliRunner().invoke(
        facet, ["calls2h5", "--parse", "{ignore}/{barcode}.{context}.cov", "--glob", str(deep / "*.cov"), str(out)]
    )
    assert result.exit_code == 0, result.output
    with h5py.File(out) as f:
        assert sorted(f["CG"]) == ["AAA", "CCC"]                    # not /CG/<directories>/AAA
        assert f["CG/AAA/1"][()]["pos"].tolist() == [10]


def test_calls2h5_refuses_a_barcode_holding_a_directory(tmp_path):
    deep = tmp_path / "one" / "two"
    cov(deep, "AAA.CG.cov", [("chr1", 10, 100.0, 0, 2)])
    out = tmp_path / "out.h5"
    result = CliRunner().invoke(
        facet, ["calls2h5", "--parse", str(tmp_path) + "/{barcode}.{context}.cov", str(out), str(deep / "AAA.CG.cov")]
    )
    assert result.exit_code != 0
    if out.exists():
        with h5py.File(out) as f:
            assert "CG" not in f or all(isinstance(f["CG"][b], h5py.Group) and "1" in f["CG"][b] for b in f["CG"])


def test_calls2h5_reads_and_appends_to_files_with_more_metadata(tmp_path):
    source = v2(tmp_path / "src.h5", {"AAA": [(b"chr1", 5, 1, 0)]}, extra_metadata=True)
    target = v2(tmp_path / "target.h5", {"CCC": [(b"chr1", 7, 1, 0)]}, extra_metadata=True)
    result = CliRunner().invoke(facet, ["calls2h5", "--append", str(target), str(source)])
    assert result.exit_code == 0, result.output
    with h5py.File(target) as f:
        assert sorted(f["CG"]) == ["AAA", "CCC"]


def test_convert_refuses_windows_it_cannot_convert_before_writing(tmp_path):
    v1 = tmp_path / "v1.h5"
    with h5py.File(v1, "w") as f:
        f["CG/AAA"] = np.array([(b"chr1", 5, 100.0, 1, 0)], dtype=[("chr", "S10"), ("pos", "<i8"), ("pct", "<f8"), ("c", "<i8"), ("t", "<i8")])
        f["CG500/AAA"] = np.array([(b"chr1", 1, 501, 1, 0)], dtype=[("chr", "S10"), ("start", "<i8"), ("end", "<i8"), ("c", "<i8"), ("t", "<i8")])
    out = tmp_path / "v2.h5"
    result = CliRunner().invoke(facet, ["convert", str(out), str(v1)])
    assert result.exit_code != 0 and "c_nz" in result.output
    assert not out.exists()
    # the advice in the message works
    result = CliRunner().invoke(facet, ["convert", "--only-contexts", "CG", str(out), str(v1)])
    assert result.exit_code == 0, result.output
    with h5py.File(out) as f:
        assert f["CG/AAA/1"][()]["pos"].tolist() == [5]
    # and an existing output is refused with advice that applies to convert
    result = CliRunner().invoke(facet, ["convert", "--only-contexts", "CG", str(out), str(v1)])
    assert result.exit_code != 0 and "already exists" in result.output
