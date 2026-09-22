"""Regenerate the data the documentation figures are drawn from.

The figures in ``docs/`` that show the Amethyst H5 layout, the field widths, the
cellInfo columns and the command surface are not drawn by hand. They are drawn
from this script's output, which comes from actually running ``facet`` on a small
fixture and from reading the click commands. A figure that disagrees with the
code is worse than no figure at all, so the only way to change one is to change
the code and re-run:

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
import pyarrow as pa
import pyarrow.parquet as pq

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))

import amethyst_facet as fct  # noqa: E402
from amethyst_facet.cli.commands.version import get_version  # noqa: E402
from amethyst_facet.alnbase.write import CELLINFO_COLUMNS  # noqa: E402
from amethyst_facet.cli.commands.facet import facet  # noqa: E402

OUT = Path(__file__).resolve().parent / "generated.js"

# A recipe small enough to read whole in a figure, and a hit table small enough
# that every count in the documentation can be checked by eye against it.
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

[output.sites]
by = ["cell", "site"]
contexts = ["CG"]

[output.sites.amethyst-h5]
path = "PLACEHOLDER_H5"

[output.cells]
by = ["cell"]
contexts = ["CG", "CH"]
units = true
positions = true

[output.cells.premethyst-cellinfo]
path = "PLACEHOLDER_CELLINFO"
"""

# The query file the fixture's manifest carries. A recipe naming a query the run
# never declared is refused, so these are the six the contexts above name.
QUERY_FILE = "\n".join(
    f'[query.{name}]\npat = "{pat}"'
    for name, pat in [
        ("CG", "cg"), ("TG", "cg"),
        ("CHG", "chg"), ("THG", "chg"),
        ("CHH", "chh"), ("THH", "chh"),
    ]
)

# (qname, record_id, barcode, contig, 0-based position, query name, reference base)
# Two cells, one methylated and one unmethylated CG call each, one CH call, and
# one contig name long enough to show why the chr field is not a fixed width.
HITS = [
    ("r1", 1, "AAA", "chr1", 100, "CG", "C"),
    ("r2", 2, "AAA", "chr1", 200, "TG", "C"),
    ("r3", 3, "AAA", "chr1", 300, "CHH", "C"),
    ("r4", 4, "BBB", "chr1", 100, "CG", "C"),
    ("r5", 5, "BBB", "chr1_KI270706v1_random", 40, "CG", "C"),
]


def write_fixture(work: Path) -> Path:
    """Write a hit table and manifest shaped exactly as alnbase writes them."""
    table = pa.table(
        {
            "shard": pa.array([0] * len(HITS), pa.uint32()),
            "record_id": pa.array([h[1] for h in HITS], pa.uint64()),
            "qname": pa.array([h[0] for h in HITS]),
            "ref_name": pa.array([h[3] for h in HITS]),
            "XB": pa.array([h[2] for h in HITS]),
            "name": pa.array([h[5] for h in HITS]),
            "refr_pos": pa.array([h[4] for h in HITS], pa.int64()),
            "refr_base": pa.array([h[6] for h in HITS]),
            "strand": pa.array(["+"] * len(HITS)),
        }
    )
    doc = {
        "alnbase_version": "0.1.25",
        "format_version": "9",
        "coordinate_base": 0,
        "run_id": "docs",
        "command": "query",
        "output": {
            "files": ["calls_0_0.parquet"],
            "partition_by": ["XB"],
            "fields": ["ref_name", "qname", "record_id", "XB", "name",
                       "refr_pos", "refr_base", "strand"],
            "only_hits": True,
        },
        "query_files": [{"path": "queries.toml", "text": QUERY_FILE}],
        "contigs": [
            {"name": "chr1", "length": 1000},
            {"name": "chr1_KI270706v1_random", "length": 500},
        ],
        "reference": None,
        "result": {"rows": [len(HITS)]},
    }
    # In the footer as well as beside the file: the footer is what alnbase_agg
    # reads, because it is there even when a run did not finish.
    table = table.replace_schema_metadata({"alnbase_manifest": json.dumps(doc)})
    pq.write_table(table, work / "calls_0_0.parquet")
    (work / "calls.manifest.json").write_text(json.dumps(doc))
    (work / "recipe.toml").write_text(
        RECIPE
        .replace("PLACEHOLDER_H5", str(work / "out" / "sample.h5"))
        .replace("PLACEHOLDER_CELLINFO", str(work / "out" / "sample.cellInfo.txt"))
    )
    return work / "recipe.toml"


def run_facet(work: Path) -> Path:
    """Run the real commands, so the figures describe output just produced.

    `alnbase-agg run` writes the Amethyst file through facet's registered writer,
    which is the arrangement the pages describe -- a figure drawn from anything
    else would be a drawing of a pipeline nobody runs.
    """
    out = work / "out"
    out.mkdir()
    aggregate = subprocess.run(
        [
            sys.executable, "-m", "alnbase_agg.cli", "run", str(work / "recipe.toml"),
            "--hits", str(work / "calls_*_*.parquet"),
        ],
        cwd=REPO, capture_output=True, text=True,
    )
    if aggregate.returncode != 0:
        raise SystemExit(
            "alnbase-agg run failed while building the figures. It ships from the "
            "alnbase repository -- `pip install -e alnbase/python` -- and facet's "
            "writers are what it calls to produce these files.\n"
            f"{aggregate.stdout}\n{aggregate.stderr}"
        )
    subprocess.run(
        [
            sys.executable, "-m", "amethyst_facet", "agg",
            "-u", "windows_500=500", str(out / "sample.h5"),
        ],
        cwd=REPO, check=True, capture_output=True, text=True,
    )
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
        write_fixture(work)
        out = run_facet(work)
        h5 = describe_h5(out / "sample.h5")
        cellinfo = (out / "sample.cellInfo.txt").read_text().splitlines()

    data = {
        "facet_version": get_version(),
        "amethyst_version": fct.h5.version,
        "recipe": RECIPE.strip()
        .replace('path = "PLACEHOLDER_H5"', 'path = "sample.h5"')
        .replace('path = "PLACEHOLDER_CELLINFO"', 'path = "sample.cellInfo.txt"'),
        "hits": [
            dict(zip(("qname", "record_id", "barcode", "chr", "pos", "query", "refr_base"), h))
            for h in HITS
        ],
        "h5": h5,
        "cellinfo_columns": list(CELLINFO_COLUMNS),
        "cellinfo_rows": [line.split("\t") for line in cellinfo],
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
