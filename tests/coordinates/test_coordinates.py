"""facet check-index and facet reindex.

The fixture is a random genome and calls placed on its real contexts, written
with a known coordinate base. Nothing is taken on trust from the code under
test: the sites are found here by a plain string scan.
"""

import gzip
import re
import shlex

import h5py
import numpy as np
import pytest
from click.testing import CliRunner

from amethyst_facet import coordinates as coords
from amethyst_facet.cli.commands.facet import facet

OBS = [("chr", "S10"), ("pos", "<i8"), ("c", "<i8"), ("t", "<i8")]
WIN = [("chr", "S10"), ("start", "<i8"), ("end", "<i8"), ("c", "<i8"), ("t", "<i8"), ("c_nz", "<i8"), ("t_nz", "<i8")]


def make_genome(tmp_path, seed=0, lower=False):
    rng = np.random.default_rng(seed)
    genome = {name: "".join(rng.choice(list("ACGT"), size)) for name, size in [("chr1", 5000), ("chr2", 3001)]}
    genome["chr2"] = "NN" + genome["chr2"][2:]
    fasta = tmp_path / "genome.fa"
    with open(fasta, "w") as out:
        for name, seq in genome.items():
            out.write(f">{name} some description\n")
            text = seq.lower() if lower else seq
            for i in range(0, len(text), 60):
                out.write(text[i:i + 60] + "\n")
    return fasta, genome


def sites(seq, context):
    """0-based positions of every call of `context` on either strand, by string scan."""
    found = []
    for i in range(len(seq)):
        nxt = seq[i + 1] if i + 1 < len(seq) else ""
        prev = seq[i - 1] if i > 0 else ""
        if context == "CG":
            if (seq[i] == "C" and nxt == "G") or (seq[i] == "G" and prev == "C"):
                found.append(i)
        elif context == "CH":
            if (seq[i] == "C" and nxt in ("A", "C", "T")) or (seq[i] == "G" and prev in ("A", "G", "T")):
                found.append(i)
    return np.array(found)


def write_h5(path, genome, base, cells=3, contexts=("CG", "CH"), seed=1, noise=0.0, extra_chr=False):
    rng = np.random.default_rng(seed)
    with h5py.File(path, "w") as f:
        f.create_dataset("metadata/version", data="amethyst2.0.0")
        for context in contexts:
            for cell in range(cells):
                rows = []
                for name, seq in genome.items():
                    s = sites(seq, context)
                    s = np.sort(rng.choice(s, len(s) // 2, replace=False))
                    if noise:
                        swap = rng.random(len(s)) < noise
                        s = np.where(swap, rng.integers(0, len(seq), len(s)), s)
                        s = np.unique(s)
                    rows += [(name.encode(), p + base, 1, 0) for p in s]
                if extra_chr:
                    rows += [(b"chrUn", 5 + base, 1, 0)]
                f[f"{context}/cell{cell}/1"] = np.array(rows, dtype=OBS)
                f[f"{context}/cell{cell}/win"] = np.array([(b"chr1", base, base + 100, 3, 1, 3, 1)], dtype=WIN)
    return path


@pytest.mark.parametrize("base", [0, 1])
def test_right_base_is_a_perfect_match_and_the_wrong_one_is_not(tmp_path, base):
    fasta, genome = make_genome(tmp_path)
    h5 = write_h5(tmp_path / "cells.h5", genome, base)
    report = coords.check_file(h5, coords.Reference.open(fasta))
    assert report.call == base and report.perfect
    assert report.fraction(base) == 1.0
    assert report.fraction(1 - base) < 0.9
    assert {t.context for t in report.tallies} == {"CG", "CH"}
    assert all(t.cells == 3 and t.cells_disagreeing == 0 for t in report.tallies)
    text = "\n".join(coords.describe(report))
    assert f"CALL: {base}-based. All" in text and "(100%)" in text


def test_fai_no_fai_gzip_and_lower_case_agree(tmp_path):
    fasta, genome = make_genome(tmp_path, lower=True)
    h5 = write_h5(tmp_path / "cells.h5", genome, 1)
    plain = coords.check_file(h5, coords.Reference.open(fasta))
    # a .fai as samtools writes it: name, length, offset, linebases, linewidth
    offset, lines = 0, []
    for name, seq in genome.items():
        offset += len(f">{name} some description\n")
        lines.append(f"{name}\t{len(seq)}\t{offset}\t60\t61\n")
        offset += len(seq) + (len(seq) + 59) // 60
    (tmp_path / "genome.fa.fai").write_text("".join(lines))
    indexed = coords.check_file(h5, coords.Reference.open(fasta))
    gz = tmp_path / "genome.fa.gz"
    gz.write_bytes(gzip.compress(fasta.read_bytes()))
    zipped = coords.check_file(h5, coords.Reference.open(gz))
    for other in (indexed, zipped):
        assert other.sites == plain.sites and other.matches(0) == plain.matches(0) and other.matches(1) == plain.matches(1)
    assert plain.call == 1 and plain.perfect


def test_noise_is_reported_as_a_statistic_not_as_perfect(tmp_path):
    fasta, genome = make_genome(tmp_path)
    h5 = write_h5(tmp_path / "cells.h5", genome, 0, noise=0.05)
    report = coords.check_file(h5, coords.Reference.open(fasta))
    assert report.call == 0 and not report.perfect and not report.poor_fit
    text = "\n".join(coords.describe(report))
    assert "not a perfect match" in text and "100%" not in text.split("CALL")[1]


def test_wrong_reference_is_flagged(tmp_path):
    fasta, genome = make_genome(tmp_path)
    (tmp_path / "other").mkdir()
    other_fasta, _ = make_genome(tmp_path / "other", seed=99)
    h5 = write_h5(tmp_path / "cells.h5", genome, 1)
    report = coords.check_file(h5, coords.Reference.open(other_fasta))
    assert report.poor_fit or report.call is None
    assert coords.amethyst_warning([report]) == []        # no reindex advice from an unreliable call


def test_chromosomes_missing_from_the_reference_are_left_out_and_counted(tmp_path):
    fasta, genome = make_genome(tmp_path)
    h5 = write_h5(tmp_path / "cells.h5", genome, 1, extra_chr=True)
    report = coords.check_file(h5, coords.Reference.open(fasta))
    assert report.missing_chromosomes == {"chrUn"}
    assert sum(t.unplaced for t in report.tallies) == 6 and report.perfect


def test_max_cells_and_unknown_contexts(tmp_path):
    fasta, genome = make_genome(tmp_path)
    h5 = write_h5(tmp_path / "cells.h5", genome, 1)
    with h5py.File(h5, "a") as f:
        f["GCH/cell0/1"] = f["CG/cell0/1"][()]
    report = coords.check_file(h5, coords.Reference.open(fasta), max_cells=1)
    assert report.skipped_contexts == ["GCH"]
    assert all(t.cells == 1 for t in report.tallies) and report.cells_checked == 1 and report.cells_total == 3


def test_cli_round_trip_follows_its_own_recommendation(tmp_path):
    fasta, genome = make_genome(tmp_path)
    h5 = write_h5(tmp_path / "my cells.h5", genome, 0)       # a space, to test the quoting
    with h5py.File(h5, "r") as f:
        before = f["CG/cell0/1"][()]
        win_before = f["CG/cell0/win"][()]
    runner = CliRunner()
    result = runner.invoke(facet, ["check-index", "-r", str(fasta), "--tsv", str(tmp_path / "out.tsv"), str(h5)])
    assert result.exit_code == 1, result.output
    assert "Amethyst expects 1-based" in result.output
    command = [line.strip() for line in result.output.splitlines() if line.strip().startswith("facet reindex")]
    assert len(command) == 1
    assert (tmp_path / "out.tsv").read_text().count("\n") == 3

    result = runner.invoke(facet, shlex.split(command[0])[1:])
    assert result.exit_code == 0, result.output
    with h5py.File(h5, "r") as f:
        after = f["CG/cell0/1"][()]
        win_after = f["CG/cell0/win"][()]
        assert int(f["metadata/coordinate_base"][()]) == 1
        assert coords.REINDEX_MARKER not in f["metadata"].attrs
        assert list(f["metadata"].attrs["reindex_history"]) == [1]
    assert (after["pos"] == before["pos"] + 1).all()
    assert (win_after["start"] == win_before["start"] + 1).all() and (win_after["end"] == win_before["end"] + 1).all()
    for field in ("chr", "c", "t"):
        assert (after[field] == before[field]).all()
    for field in ("c", "t", "c_nz", "t_nz"):
        assert (win_after[field] == win_before[field]).all()

    result = runner.invoke(facet, ["check-index", "-r", str(fasta), str(h5)])
    assert result.exit_code == 0, result.output
    assert "CALL: 1-based. All" in result.output and "facet reindex" not in result.output


def test_declared_base_is_confirmed_or_contradicted_by_the_data(tmp_path):
    fasta, genome = make_genome(tmp_path)
    reference = coords.Reference.open(fasta)
    runner = CliRunner()

    none = write_h5(tmp_path / "none.h5", genome, 1)
    assert "declares no /metadata/coordinate_base" in "\n".join(coords.describe(coords.check_file(none, reference)))

    right = write_h5(tmp_path / "right.h5", genome, 1)
    with h5py.File(right, "a") as f:
        f["metadata/coordinate_base"] = 1
    result = runner.invoke(facet, ["check-index", "-r", str(fasta), str(right)])
    assert result.exit_code == 0 and "coordinate_base=1, and the data confirm it" in result.output

    # 1-based data declared 0-based: positions are right, the label is wrong
    wrong = write_h5(tmp_path / "wrong.h5", genome, 1)
    with h5py.File(wrong, "a") as f:
        f["metadata/coordinate_base"] = 0
        before = f["CG/cell0/1"][()]
    result = runner.invoke(facet, ["check-index", "-r", str(fasta), str(wrong)])
    assert result.exit_code == 1
    assert "declares /metadata/coordinate_base=0, but its positions are 1-based" in result.output
    command = [line.strip() for line in result.output.splitlines() if line.strip().startswith("facet reindex")]
    assert command == [f"facet reindex --shift 0 --declare-base 1 {wrong}"]
    assert runner.invoke(facet, shlex.split(command[0])[1:]).exit_code == 0
    with h5py.File(wrong, "r") as f:
        assert (f["CG/cell0/1"][()] == before).all() and int(f["metadata/coordinate_base"][()]) == 1
        assert "reindex_history" not in f["metadata"].attrs
    assert runner.invoke(facet, ["check-index", "-r", str(fasta), str(wrong)]).exit_code == 0

    # 0-based data declared 1-based: one command fixes positions and label
    both = write_h5(tmp_path / "both.h5", genome, 0)
    with h5py.File(both, "a") as f:
        f["metadata/coordinate_base"] = 1
    result = runner.invoke(facet, ["check-index", "-r", str(fasta), str(both)])
    assert result.exit_code == 1 and "but its positions are 0-based" in result.output
    command = [line.strip() for line in result.output.splitlines() if line.strip().startswith("facet reindex")]
    assert command == [f"facet reindex --shift 1 --declare-base 1 {both}"]

    # a declared base moves with the shift when no --declare-base is given
    moved = write_h5(tmp_path / "moved.h5", genome, 0)
    with h5py.File(moved, "a") as f:
        f["metadata/coordinate_base"] = 0
    assert runner.invoke(facet, ["reindex", "--shift", "1", str(moved)]).exit_code == 0
    assert coords.check_file(moved, reference).declared_base == 1


def test_reindex_refuses_negative_positions_before_changing_anything(tmp_path):
    fasta, genome = make_genome(tmp_path)
    a = write_h5(tmp_path / "a.h5", genome, 1)
    b = write_h5(tmp_path / "b.h5", genome, 0)              # has windows starting at 0
    before = a.read_bytes()
    result = CliRunner().invoke(facet, ["reindex", "--shift", "-1", str(a), str(b)])
    assert result.exit_code != 0 and "negative" in result.output
    assert a.read_bytes() == before


def test_a_half_reindexed_file_is_refused_and_reported(tmp_path):
    fasta, genome = make_genome(tmp_path)
    h5 = write_h5(tmp_path / "cells.h5", genome, 0)
    with h5py.File(h5, "a") as f:
        f["metadata"].attrs[coords.REINDEX_MARKER] = 1
    with pytest.raises(coords.ReindexError, match="did not finish"):
        coords.reindex_file(h5, 1)
    result = CliRunner().invoke(facet, ["check-index", "-r", str(fasta), str(h5)])
    assert result.exit_code == 1 and "did not finish" in result.output and "facet reindex --shift" not in result.output


def test_out_dir_leaves_the_input_alone(tmp_path):
    fasta, genome = make_genome(tmp_path)
    h5 = write_h5(tmp_path / "cells.h5", genome, 0)
    before = h5.read_bytes()
    result = CliRunner().invoke(facet, ["reindex", "--shift", "1", "-o", str(tmp_path / "shifted"), str(h5)])
    assert result.exit_code == 0, result.output
    assert h5.read_bytes() == before
    report = coords.check_file(tmp_path / "shifted" / "cells.h5", coords.Reference.open(fasta))
    assert report.call == 1 and report.perfect and report.declared_base is None


def test_reindex_refuses_a_dataset_it_cannot_shift(tmp_path):
    fasta, genome = make_genome(tmp_path)
    h5 = write_h5(tmp_path / "cells.h5", genome, 0)
    with h5py.File(h5, "a") as f:
        f["CG/cell0/odd"] = np.arange(3)
    with pytest.raises(coords.ReindexError, match="not known how to shift"):
        coords.check_reindexable(h5, 1)


def test_windows_of_a_reindexed_file_equal_windows_made_after_reindexing(tmp_path):
    """agg at offset 0 then reindex +1 gives what reindex +1 then agg at offset 1 gives."""
    fasta, genome = make_genome(tmp_path)
    first = write_h5(tmp_path / "first.h5", genome, 0, contexts=("CG",))
    second = write_h5(tmp_path / "second.h5", genome, 0, contexts=("CG",))
    for path in (first, second):
        with h5py.File(path, "a") as f:
            for cell in f["CG"]:
                del f[f"CG/{cell}/win"]
    runner = CliRunner()
    assert runner.invoke(facet, ["agg", "-u", "w=300:100+0", str(first)]).exit_code == 0
    assert runner.invoke(facet, ["reindex", "--shift", "1", str(first)]).exit_code == 0
    assert runner.invoke(facet, ["reindex", "--shift", "1", str(second)]).exit_code == 0
    assert runner.invoke(facet, ["agg", "-u", "w=300:100+1", str(second)]).exit_code == 0
    with h5py.File(first, "r") as a, h5py.File(second, "r") as b:
        for cell in a["CG"]:
            x, y = a[f"CG/{cell}/w"][()], b[f"CG/{cell}/w"][()]
            assert len(x) > 10 and (x == y).all()
