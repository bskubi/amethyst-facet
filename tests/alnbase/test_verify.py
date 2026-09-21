"""Tests for the reference check.

The point of the check is to catch a shift of one base, so most of what is
tested here is a deliberately shifted or mis-oriented input that must *fail*. A
verifier that cannot be made to fail verifies nothing, so every case below either
takes a correct table and breaks one thing about it, or takes a broken one and
fixes it.

Expected bases are computed from the fixture sequence rather than written out, so
a change to the sequence cannot leave a stale letter behind that passes for the
wrong reason.
"""

import json
from pathlib import Path

import duckdb
import h5py
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from amethyst_facet.alnbase import verify
from amethyst_facet.alnbase.hits import HitDataset, compile_barcode
from amethyst_facet.cli.commands.facet import facet
from click.testing import CliRunner

from .test_aggregate import RECIPE, recipe, write_hits

# 80 bases with CG, CH and CHH contexts in it. Lowercase at the end stands for a
# soft-masked repeat, which a naive comparison would read as a mismatch.
CHR1 = "ACGTTGCAGGCCATTACGATCGATCGGATCCAAGGTTCCAAGGATCTAGCTAGGCTTACGaacgttggccaacgttaac"
CHR2 = "CCGGTTAACCGGTTAACCGG"
COMPLEMENT = str.maketrans("ACGTacgt", "TGCAtgca")


def write_fasta(tmp_path, chr1=CHR1, chr2=CHR2, name="ref.fa"):
    path = tmp_path / name
    path.write_text(f">chr1 a test contig\n{chr1}\n>chr2\n{chr2}\n")
    return path


def base_at(pos_0based, seq=CHR1):
    """The reference base at an alnbase (0-based) position, as the walk saw it."""
    return seq[pos_0based].upper()


def contigs(chr1_len=len(CHR1), chr2_len=len(CHR2)):
    return [{"name": "chr1", "length": chr1_len}, {"name": "chr2", "length": chr2_len}]


def hit_rows(positions, strand="+", shift=0, seq=CHR1):
    """Hit rows whose `refr_base` is the reference base at their position.

    `shift` moves the recorded *position* away from the base, which is exactly
    the bug the check exists to find: everything is internally consistent and
    every row is one base off the genome.
    """
    rows, bases, strands = [], [], []
    for i, pos in enumerate(positions):
        rows.append((f"r{i}", i, "AAA", "chr1", pos + shift, "CG"))
        base = base_at(pos, seq)
        # The walk reverse complements both sides for a minus-strand read, so a
        # row on that strand records the complement of what the FASTA holds.
        bases.append(base.translate(COMPLEMENT) if strand == "-" else base)
        strands.append(strand)
    return rows, {"refr_base": pa.array(bases), "strand": pa.array(strands)}


def dataset(tmp_path, positions=(1, 5, 9, 17, 21), strand="+", shift=0, **kw):
    rows, extra = hit_rows(positions, strand=strand, shift=shift)
    write_hits(tmp_path, rows, extra=extra, contigs=contigs(), **kw)
    return HitDataset.open(str(tmp_path / "*.parquet"))


@pytest.fixture
def con():
    connection = duckdb.connect()
    yield connection
    connection.close()


# --- the reference itself -----------------------------------------------------

def test_contig_lengths_come_from_the_manifest(tmp_path):
    ds = dataset(tmp_path)
    assert ds.manifests[0].contig_lengths == {"chr1": len(CHR1), "chr2": len(CHR2)}


def test_a_matching_reference_passes_the_contig_check(tmp_path):
    ds = dataset(tmp_path)
    report = verify.check_contigs(ds, verify.Reference(write_fasta(tmp_path)))

    assert report.ok
    assert report.compared == 2


def test_a_contig_the_reference_lacks_is_named(tmp_path):
    """Ensembl's `1` against UCSC's `chr1` is this case, and it is total."""
    ds = dataset(tmp_path)
    path = tmp_path / "ensembl.fa"
    path.write_text(f">1\n{CHR1}\n>2\n{CHR2}\n")

    report = verify.check_contigs(ds, verify.Reference(path))

    assert not report.ok
    assert report.absent == ["chr1", "chr2"]
    assert "naming" in report.advice()


def test_a_contig_of_a_different_length_is_a_different_assembly(tmp_path):
    ds = dataset(tmp_path)
    report = verify.check_contigs(ds, verify.Reference(write_fasta(tmp_path, chr1=CHR1[:-10])))

    assert not report.ok
    assert report.wrong_length == [("chr1", len(CHR1), len(CHR1) - 10)]
    assert "assembly" in report.advice()


def test_the_run_s_own_reference_is_reported_when_it_differs(tmp_path):
    ds = dataset(tmp_path, reference="/refs/mm10.aref")
    report = verify.check_contigs(ds, verify.Reference(write_fasta(tmp_path, chr1="ACGT")))

    assert "/refs/mm10.aref" in report.advice()


def test_a_missing_reference_is_reported_not_raised_as_an_os_error(tmp_path):
    with pytest.raises(verify.VerifyError, match="no reference FASTA"):
        verify.Reference(tmp_path / "absent.fa")


def test_lookups_are_one_based_and_bounded(tmp_path):
    ref = verify.Reference(write_fasta(tmp_path))

    assert ref.base("chr1", 1) == CHR1[0]
    assert ref.base("chr1", len(CHR1)) == CHR1[-1].upper()
    assert ref.base("chr1", len(CHR1) + 1) is None
    assert ref.base("chr1", 0) is None, "position 0 must not wrap to the end"
    assert ref.base("chrZ", 1) is None


def test_a_soft_masked_base_is_not_a_mismatch(tmp_path, con):
    """Lowercase in a FASTA marks a repeat; it is the same base."""
    masked = CHR1.index("aacgtt")
    ds = dataset(tmp_path, positions=(masked, masked + 2, masked + 3))
    report = verify.sample_bases(
        con, ds.shards, verify.Reference(write_fasta(tmp_path)),
        ds.to_one_based, ds.columns,
    )

    assert report.checked == 3
    assert report.matched[0] == 3


# --- the sampled positions ----------------------------------------------------

def sample(tmp_path, con, **kw):
    ds = dataset(tmp_path, **kw)
    return ds, verify.sample_bases(
        con, ds.shards, verify.Reference(write_fasta(tmp_path)),
        ds.to_one_based, ds.columns,
    )


def test_correct_positions_match_as_written(tmp_path, con):
    _, report = sample(tmp_path, con)

    assert report.checked == 5
    assert report.matched[0] == 5
    assert report.ok()
    assert report.oriented, "the fixture has a strand column, so the check is strict"


def test_a_one_base_shift_is_caught_and_named(tmp_path, con):
    """The whole reason this check exists: output like this looks perfect."""
    _, report = sample(tmp_path, con, shift=1)

    assert not report.ok()
    assert report.matched[0] == 0
    # The position was recorded one base to the right of the base itself, so the
    # base is one to the left of where the position now points.
    assert report.best_shift == -1
    assert report.matched[-1] == 5
    assert "1 base(s) to the left" in report.advice()


def test_the_other_direction_is_caught_too(tmp_path, con):
    _, report = sample(tmp_path, con, shift=-1)

    assert report.best_shift == 1
    assert "1 base(s) to the right" in report.advice()


def test_a_minus_strand_row_expects_the_complemented_base(tmp_path, con):
    """The walk runs backwards along the reference for a minus-strand read, with
    both sides reverse complemented, so `refr_base` is the complement there."""
    _, report = sample(tmp_path, con, strand="-")

    assert report.matched[0] == 5
    assert report.minus_rows == 5


def test_getting_the_orientation_backwards_is_caught(tmp_path, con):
    """The same complemented bases labelled `+`. If the check ignored the strand
    column, or complemented the wrong rows, this would pass.

    The positions are chosen so that no base within two of them is the
    complement of the base itself. On CG sites that is not true -- a C's
    complement is the G beside it -- so a mis-orientation there reads as a
    one-base shift instead, which `advice` says out loud.
    """
    rows, extra = hit_rows((31, 32, 33, 34, 39), strand="-")
    extra["strand"] = pa.array(["+"] * 5)
    write_hits(tmp_path, rows, extra=extra, contigs=contigs())
    ds = HitDataset.open(str(tmp_path / "*.parquet"))

    report = verify.sample_bases(
        con, ds.shards, verify.Reference(write_fasta(tmp_path)),
        ds.to_one_based, ds.columns,
    )

    assert not report.ok()
    assert report.matched[0] == 0
    assert "not the reference" in report.advice()


def test_without_a_strand_column_either_orientation_is_accepted(tmp_path, con):
    """A weaker check, and it says so: a CG's C and the G opposite it are
    complements, so a shift inside a CG is invisible this way."""
    rows, extra = hit_rows((1, 5, 9, 17, 21), strand="-")
    del extra["strand"]
    write_hits(tmp_path, rows, extra=extra, contigs=contigs())
    ds = HitDataset.open(str(tmp_path / "*.parquet"))

    report = verify.sample_bases(
        con, ds.shards, verify.Reference(write_fasta(tmp_path)),
        ds.to_one_based, ds.columns,
    )

    assert report.ok(), "complemented bases still match, unstranded"
    assert not report.oriented
    assert "orientation not checked" in report.summary()


def test_the_conversion_strand_column_serves_when_strand_is_absent(tmp_path, con):
    rows, extra = hit_rows((1, 5, 9), strand="-")
    del extra["strand"]
    extra["conv_strand"] = pa.array(["OB", "CTOB", "OB"])
    write_hits(tmp_path, rows, extra=extra, contigs=contigs())
    ds = HitDataset.open(str(tmp_path / "*.parquet"))

    report = verify.sample_bases(
        con, ds.shards, verify.Reference(write_fasta(tmp_path)),
        ds.to_one_based, ds.columns,
    )

    assert report.oriented and report.strand_source == "conv_strand"
    assert report.matched[0] == 3


def test_a_pad_or_gap_column_is_not_compared(tmp_path, con):
    """alnbase spells a pad, a gap or a skipped intron with a character that is
    not a base; those rows carry no reference base to check."""
    rows, extra = hit_rows((1, 5, 9))
    extra["refr_base"] = pa.array(["_", ".", base_at(9)])
    write_hits(tmp_path, rows, extra=extra, contigs=contigs())
    ds = HitDataset.open(str(tmp_path / "*.parquet"))

    report = verify.sample_bases(
        con, ds.shards, verify.Reference(write_fasta(tmp_path)),
        ds.to_one_based, ds.columns,
    )

    assert report.checked == 1 and report.matched[0] == 1


def test_a_position_past_the_end_of_its_contig_is_counted_not_compared(tmp_path, con):
    rows, extra = hit_rows((1, 5))
    rows.append(("rX", 9, "AAA", "chr1", len(CHR1) + 50, "CG"))
    extra["refr_base"] = pa.array(list(extra["refr_base"].to_pylist()) + ["C"])
    extra["strand"] = pa.array(["+", "+", "+"])
    write_hits(tmp_path, rows, extra=extra, contigs=contigs())
    ds = HitDataset.open(str(tmp_path / "*.parquet"))

    report = verify.sample_bases(
        con, ds.shards, verify.Reference(write_fasta(tmp_path)),
        ds.to_one_based, ds.columns,
    )

    assert report.out_of_range == 1
    assert report.checked == 2 and report.ok()


def test_list_captures_are_unnested_and_all_checked(tmp_path, con):
    """A run where any query captures more than its anchor writes every capture
    as a list, with a position per capture."""
    rows = [("r0", 0, "AAA", "chr1", 1, "CG")]
    extra = {
        "capture_refr_pos": pa.array([[1, 2, 3]], pa.list_(pa.int64())),
        "capture_refr": pa.array([[base_at(1), base_at(2), base_at(3)]]),
        "strand": pa.array(["+"]),
    }
    write_hits(tmp_path, rows, extra=extra, contigs=contigs())
    ds = HitDataset.open(str(tmp_path / "*.parquet"))

    report = verify.sample_bases(
        con, ds.shards, verify.Reference(write_fasta(tmp_path)),
        ds.to_one_based, ds.columns, sites=100,
    )

    assert report.checked == 3 and report.matched[0] == 3


def test_a_table_with_no_reference_base_at_all_is_refused(tmp_path, con):
    rows, _ = hit_rows((1, 5))
    write_hits(tmp_path, rows, contigs=contigs())
    ds = HitDataset.open(str(tmp_path / "*.parquet"))

    with pytest.raises(verify.VerifyError, match="no reference base column"):
        verify.sample_bases(
            con, ds.shards, verify.Reference(write_fasta(tmp_path)),
            ds.to_one_based, ds.columns,
        )


def test_sampling_nothing_checks_nothing(tmp_path, con):
    ds = dataset(tmp_path)
    report = verify.sample_bases(
        con, ds.shards, verify.Reference(write_fasta(tmp_path)),
        ds.to_one_based, ds.columns, sites=0,
    )

    assert report.checked == 0 and not report.ok()
    assert "nothing was verified" in report.advice()


# --- the two checks together --------------------------------------------------

def test_verify_reference_returns_a_summary_for_the_file(tmp_path, con):
    ds = dataset(tmp_path)
    summary = verify.verify_reference(con, ds, write_fasta(tmp_path))

    assert "5/5" in summary and "ref.fa" in summary


def test_verify_reference_raises_before_anything_is_written(tmp_path, con):
    ds = dataset(tmp_path, shift=1)
    with pytest.raises(verify.VerifyError, match="to the left"):
        verify.verify_reference(con, ds, write_fasta(tmp_path))


def test_verify_reference_can_be_downgraded_to_a_warning(tmp_path, con):
    ds = dataset(tmp_path, shift=1)
    summary = verify.verify_reference(con, ds, write_fasta(tmp_path), strict=False)

    assert "0/5" in summary


def test_a_wrong_assembly_skips_the_sample_rather_than_reporting_noise(tmp_path, con):
    ds = dataset(tmp_path)
    summary = verify.verify_reference(
        con, ds, write_fasta(tmp_path, chr1=CHR1[:-10]), strict=False
    )

    assert "contigs do not match" in summary


# --- the command --------------------------------------------------------------

def run_cli(*args):
    result = CliRunner().invoke(facet, [str(a) for a in args])
    if result.exception and not isinstance(result.exception, SystemExit):
        raise result.exception
    return result


def cli_case(tmp_path, shift=0):
    rows, extra = hit_rows((1, 5, 9, 17, 21), shift=shift)
    write_hits(tmp_path, rows, extra=extra, contigs=contigs())
    (tmp_path / "recipe.toml").write_text(RECIPE)
    return write_fasta(tmp_path), tmp_path / "out"


def test_the_check_result_is_recorded_in_the_h5(tmp_path):
    fasta, out = cli_case(tmp_path)

    result = run_cli("alnbase2h5", "--recipe", tmp_path / "recipe.toml",
                     "--hits", tmp_path / "*.parquet", "-o", out, "-r", fasta)

    assert result.exit_code == 0
    with h5py.File(out / "calls_0_0.h5") as f:
        assert "5/5" in f["/metadata/reference_check"][()].decode()


def test_a_shifted_run_writes_nothing(tmp_path):
    fasta, out = cli_case(tmp_path, shift=1)

    result = run_cli("alnbase2h5", "--recipe", tmp_path / "recipe.toml",
                     "--hits", tmp_path / "*.parquet", "-o", out, "-r", fasta)

    assert result.exit_code != 0
    assert "reference check failed" in result.output.lower()
    assert not (out / "calls_0_0.h5").exists(), "a refusal must not leave output"


def test_a_shifted_run_can_be_forced(tmp_path):
    fasta, out = cli_case(tmp_path, shift=1)

    result = run_cli("alnbase2h5", "--recipe", tmp_path / "recipe.toml",
                     "--hits", tmp_path / "*.parquet", "-o", out, "-r", fasta,
                     "--allow-reference-mismatch")

    assert result.exit_code == 0
    with h5py.File(out / "calls_0_0.h5") as f:
        assert "0/5" in f["/metadata/reference_check"][()].decode()


def test_the_reference_can_come_from_the_recipe(tmp_path):
    fasta, out = cli_case(tmp_path)
    (tmp_path / "recipe.toml").write_text(
        RECIPE.replace("[context.CG]", f'[input]\nreference = "{fasta}"\n\n[context.CG]')
    )

    result = run_cli("alnbase2h5", "--recipe", tmp_path / "recipe.toml",
                     "--hits", tmp_path / "*.parquet", "-o", out)

    assert result.exit_code == 0
    with h5py.File(out / "calls_0_0.h5") as f:
        assert "reference_check" in f["/metadata"]


def test_without_a_reference_the_file_claims_no_check(tmp_path):
    _, out = cli_case(tmp_path)

    result = run_cli("alnbase2h5", "--recipe", tmp_path / "recipe.toml",
                     "--hits", tmp_path / "*.parquet", "-o", out)

    assert result.exit_code == 0
    with h5py.File(out / "calls_0_0.h5") as f:
        assert "reference_check" not in f["/metadata"], (
            "an unverified file must not carry a marker saying it was verified"
        )


def test_verify_sites_zero_checks_the_contigs_only(tmp_path, con):
    """Documented as contigs-only, so it must not fail for want of a sample."""
    ds = dataset(tmp_path)
    summary = verify.verify_reference(con, ds, write_fasta(tmp_path), sites=0)

    assert "contig(s) match" in summary and "not sampled" in summary


def test_the_suggested_shift_is_the_one_that_would_work(tmp_path, con):
    """`offset + best_shift`, not `offset - best_shift`. Naming the wrong remedy
    in a message about an off-by-one would be a poor joke.
    """
    _, report = sample(tmp_path, con, shift=1)

    # The fixture records each position one base too high, so with the +1 that
    # makes positions 1-based they land two bases out; +0 is what would work.
    assert report.best_shift == -1
    assert "a shift of +0 would put them on the reference" in report.advice()


def test_a_primary_only_reference_still_verifies_what_it_covers(tmp_path, con):
    """A run against a full assembly is often checked against a primary-only
    FASTA. The contigs it does have are worth checking, so a missing alt contig
    warns rather than refusing the run."""
    path = tmp_path / "primary.fa"
    path.write_text(f">chr1\n{CHR1}\n")
    ds = dataset(tmp_path)

    report = verify.check_contigs(ds, verify.Reference(path))
    assert not report.ok and not report.fatal
    assert report.absent == ["chr2"]

    summary = verify.verify_reference(con, ds, path)
    assert "5/5" in summary


def test_no_contig_in_common_is_fatal(tmp_path):
    ds = dataset(tmp_path)
    path = tmp_path / "ensembl.fa"
    path.write_text(f">1\n{CHR1}\n")

    assert verify.check_contigs(ds, verify.Reference(path)).fatal


def test_a_length_disagreement_is_fatal_even_beside_matching_contigs(tmp_path):
    ds = dataset(tmp_path)
    report = verify.check_contigs(
        ds, verify.Reference(write_fasta(tmp_path, chr1=CHR1[:-10]))
    )

    assert report.compared == 2 and report.fatal
