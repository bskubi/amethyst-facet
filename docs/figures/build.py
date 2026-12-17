"""Regenerate the data the documentation figures are drawn from.

The figures in ``docs/`` that show the Amethyst H5 layout, the field widths and
the command surface are not drawn by hand. They are drawn from this script's
output, which comes from actually running ``facet`` on a small fixture and from
reading the click commands. A figure that disagrees with the code is worse than
no figure at all, so the only way to change one is to change the code and
re-run:

    python docs/figures/build.py

It writes ``docs/figures/generated.js``, a single assignment to
``window.FACET_DOCS``. A ``.js`` file rather than ``.json`` because the pages are
meant to open from a ``file://`` path, where ``fetch`` of a sibling file is
blocked but a ``<script src>`` is not.
"""

import json
import subprocess
import sys
import tempfile
from pathlib import Path

import click
import h5py

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))

import amethyst_facet as fct  # noqa: E402
from amethyst_facet.cli.commands.version import get_version  # noqa: E402
from amethyst_facet.cli.commands.facet import facet  # noqa: E402

OUT = Path(__file__).resolve().parent / "generated.js"

# The fixture: per-position counts for two cells, small enough that every number
# in the documentation can be checked by eye against it. Rows are
# (chromosome, 1-based position, unmethylated count, methylated count). One
# contig name is long enough to show why the chr field is not a fixed width.
CALLS = {
    "AAA": [("chr1", 101, 0, 1), ("chr1", 201, 1, 0)],
    "BBB": [("chr1", 101, 0, 1), ("chr1_KI270706v1_random", 41, 0, 1)],
}


def write_fixture(work: Path) -> list[Path]:
    """One .cov file per cell: chr, pos, percent methylated, t, c."""
    folder = work / "calls"
    folder.mkdir()
    paths = []
    for barcode, rows in CALLS.items():
        path = folder / f"{barcode}.CG.cov"
        path.write_text("".join(
            f"{chrom}\t{pos}\t{100 * c / (c + t):.1f}\t{t}\t{c}\n" for chrom, pos, t, c in rows
        ))
        paths.append(path)
    return paths


def run_facet(work: Path, sources: list[Path]) -> Path:
    """Run the real commands, so the figures describe output just produced."""
    out = work / "out"
    out.mkdir()
    sample = out / "sample.h5"

    def run(*args: str) -> None:
        done = subprocess.run([sys.executable, "-m", "amethyst_facet", *args], cwd=REPO, capture_output=True, text=True)
        if done.returncode != 0:
            raise SystemExit(f"facet {' '.join(args)} failed while building the figures.\n{done.stdout}\n{done.stderr}")

    run("calls2h5", "--parse", "{ignore}/{barcode}.{context}.cov", str(sample), *(str(p) for p in sources))
    run("agg", "-u", "windows_500=500", str(sample))
    # Positions in the fixture are 1-based; record that in the file.
    run("reindex", "--shift", "0", "--declare-base", "1", str(sample))
    return out


def describe_h5(path: Path) -> dict:
    """The tree, the compound field layout and the metadata, as they are on disk."""
    tree, metadata = [], {}

    def visit(name, obj):
        if isinstance(obj, h5py.Group):
            tree.append({"path": "/" + name, "kind": "group"})
            return
        entry = {"path": "/" + name, "kind": "dataset", "shape": list(obj.shape)}
        if obj.dtype.names:
            entry["fields"] = [
                {
                    "name": field,
                    "dtype": obj.dtype[field].str,
                    "bytes": obj.dtype[field].itemsize,
                }
                for field in obj.dtype.names
            ]
            entry["row_bytes"] = obj.dtype.itemsize
            entry["rows"] = [
                {
                    field: (value.decode() if isinstance(value, bytes) else int(value))
                    for field, value in zip(obj.dtype.names, row)
                }
                for row in obj[: min(len(obj), 4)]
            ]
        tree.append(entry)

    with h5py.File(path, "r") as file:
        file.visititems(visit)
        for key, value in file["/metadata"].items():
            raw = value[()]
            metadata[key] = raw.decode() if isinstance(raw, bytes) else int(raw)

    return {"tree": sorted(tree, key=lambda e: e["path"]), "metadata": metadata}


def _default(param) -> str | None:
    """A default worth printing, or None.

    click substitutes a sentinel object for a required option's default, which
    would otherwise reach the documentation as the string "Sentinel.UNSET".
    """
    if param.required or param.default is None:
        return None
    text = str(param.default)
    if text.startswith("Sentinel"):
        return None
    # A tab or space default would otherwise render as an empty string.
    return repr(text) if text.strip() != text or not text else text


def describe_commands() -> list:
    """Every command, its one-line summary and its options, read from click."""
    out = []
    for name, command in sorted(facet.commands.items()):
        summary = (command.help or "").strip().split("\n\n")[0].replace("\n", " ")
        options = []
        for param in command.params:
            if not isinstance(param, click.Option) or param.name == "help":
                continue
            options.append(
                {
                    "flags": [o for o in param.opts if o.startswith("-")],
                    "required": bool(param.required),
                    "default": _default(param),
                    "help": " ".join((param.help or "").split()),
                }
            )
        out.append({"name": name, "summary": summary, "options": options})
    return out


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        out = run_facet(work, write_fixture(work))
        h5 = describe_h5(out / "sample.h5")

    data = {
        "facet_version": get_version(),
        "amethyst_version": fct.h5.version,
        "calls": [
            {"barcode": barcode, "chr": chrom, "pos": pos, "t": t, "c": c}
            for barcode, rows in CALLS.items() for chrom, pos, t, c in rows
        ],
        "h5": h5,
        "commands": describe_commands(),
    }

    OUT.write_text(
        "// Generated by docs/figures/build.py -- do not edit by hand.\n"
        "// Every number here came from running facet on the fixture in that script.\n"
        "window.FACET_DOCS = " + json.dumps(data, indent=1) + ";\n"
    )
    print(f"wrote {OUT.relative_to(REPO)} ({OUT.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
