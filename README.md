**Facet** is an efficient utility for computing window aggregations on Amethyst HDF5 files produced via the [premethyst](https://github.com/adeylab/premethyst) pipeline.

### Documentation

Illustrated documentation lives in [`docs/`](docs/): open `docs/index.html` in a browser, from a
checkout or from GitHub Pages. It covers [the file format](docs/format.html), each command, and
[coordinates and the reference check](docs/coordinates.html).

The figures showing the H5 layout, the field widths and the command surface are generated, not
drawn: `python docs/figures/build.py` runs facet on a small fixture and rewrites
`docs/figures/generated.js` from the result, so a figure cannot quietly disagree with the code.
`tests/test_docs.py` fails if the commands or options it recorded have since changed.


### Create environment

Install `facet` and its dependencies using mamba:
```
mamba create -n facet python=3.12 pip && mamba activate facet && pip install amethyst-facet
```

Python 3.12 or newer is required. Both numpy 1.26+ and numpy 2 are supported.

### Ingest base-pair-resolution .parquet and .cov files

`facet calls2h5` will ingest base-pair-resolution methylation observations in the Scale Bio .parquet format as well as the legacy plaintext .cov format to the HDF5 format used by Amethyst. This can then be used to compute window aggregations using `facet agg`. Context and barcode can be flexibly parsed from the filename. Run `facet calls2h5 --help` for examples.

```
facet calls2h5 --parse '{dir}/{barcode}.{context}.cov' cells.h5 ./calls/*.cov
```

+ `.cov` files are the Adey lab's tab-separated five-column format: `chr`, 1-based `pos`, percent methylated, `t` (unmethylated count), `c` (methylated count). Use `--cov-*-col` to ingest a file whose columns are in a different order. Gzipped `.cov` files are accepted.
+ `.parquet` files are assumed to come from the ScaleMethyl pipeline and carry their own `context` column, so one input file produces one dataset per context in it.
+ `.h5` files are existing Amethyst v2 files, which lets several be combined into one.
+ `--overwrite` (the default) replaces the target file; `--append` adds to it, and `--source-target-dataset-name-conflict-handler` decides what happens when an appended dataset name is already present.
+ `--dry-run` reads the sources and reports what would be written without creating or modifying anything.

Note that placeholders in `--parse` match across `/`, so anchor the format on the directory (as above) rather than relying on a leading `{ignore}` to stop at the last path separator.

### Write Amethyst files from alnbase hit tables

Aggregating [alnbase](https://github.com/bskubi/alnbase) hit-row parquet — one row per aligned base that a query matched — is `alnbase-agg`'s job, not facet's. It compiles a declarative recipe into one DuckDB query: contexts, the read filter, mate collapse, the group key and the counts. facet owns the Amethyst H5 format, so it registers the writers that turn a product of that query into a file, and neither package carries a second copy of the other's work.

```
pip install -e alnbase/python        # alnbase-agg, from the alnbase repository
alnbase-agg run cg_ch.toml --hits 'calls_*_*.parquet' -r hg38.fa
```

The recipe names the format and the path, the same way it would ask for a TSV:

```toml
[output.sites]
by = ["cell", "site"]
contexts = ["CG", "CH"]

[output.sites.amethyst-h5]
path = "sample.h5"

[output.cells]
by = ["cell"]
contexts = ["CG", "CH"]
units = true            # reads per cell, and how the read filter judged them
positions = true        # distinct positions covered, which is not the call count
where = "passed >= 1000"

[output.cells.premethyst-cellinfo]
path = "sample.cellInfo.txt"
```

`alnbase-agg formats` lists `amethyst-h5` and `premethyst-cellinfo` as soon as facet is installed — the registration is an entry point, so nothing has to be imported by hand and no recipe has to know which package supplies a format.

+ **Contexts are declared, not built in.** A context is a name plus the alnbase queries (or a SQL predicate) meaning methylated and unmethylated at a position, so `CG`, `CH`, NOMe's `GCH` and a single `CAC` are all written the same way. The name becomes the H5 group, and `c`/`t` are the Amethyst field names.
+ **A read threshold is a predicate, not an option on the writer.** `units = true` gives an output `units`, `pairs`, `singles`, `passed`, `rejected` and `unclassified`, counted over the cell's reads before the filter chose, so `where = "passed >= 1000"` composes with every other filter and appears in the generated SQL.
+ **cellInfo lists every barcode**, including one whose every read the filter rejected, so a threshold can be revisited without aggregating again and QC plots see the cells that were dropped. It has premethyst's ten positional columns and no header, because Amethyst's `addCellInfo` names them by position. For a headed version of the same rows, add a `csv` writer to the same output.
+ **Row order and field widths are the H5's silent failure modes.** Amethyst records only the first row index and the row count per chromosome and reads that one contiguous block, so datasets are written ordered by chromosome then position; the `chr` field is sized per dataset, or a name like `chr1_KI270706v1_random` is truncated and distinct contigs merge.

Only base-resolution data is written; run `facet agg` afterwards for windows.

`facet alnbase2h5` was the old command for all of this. It still exists, and prints how to get to `alnbase-agg`.

#### Coordinates

alnbase hit tables are 0-based and record that in their manifest; Amethyst is 1-based. The shift is applied once, from the base the manifest declares, rather than from a hardcoded `+1`, and a parquet file with no manifest is refused rather than assumed. The convention of the result is recorded in the file as `/metadata/coordinate_base`, so a later reader need not take it on trust.

Files written by premethyst, ScaleMethyl or facet before 1.3.0 carry no such dataset. Its absence means "not stated", not "wrong", so it is only ever a warning.

A shift of one base is the one error here that produces output nothing downstream can question: every file writes, every count is plausible, every plot has the right shape, and every cytosine is reported one base from where it is. `alnbase-agg run -r genome.fa` checks the coordinates against the reference before anything is written, refusing the run if they disagree, and hands facet the one-line result to record as `/metadata/reference_check`. A file written without a reference has no such dataset — a file that was never checked must not carry a marker saying it was.

### Compute Window Aggregations

`facet agg` will add window aggregations to an existing HDF5 file in version 2.0.0 (see below for information on file format conversion).

Example:
```
facet agg -u 500 -u step_1000=1000:250 -v special_fancy_windows=windows.tsv -p 55 *.h5
```

This computes several types of windows.

+ `-u 500` computes uniform non-overlapping 500bp windows. These are stored in `/[context]/[barcode]/[name]`, where the default name is `[size]:[step]+[offset]` — for this example, `500:500+1`. A custom name can be chosen by prepending `-u [dataset_name]=500`.
+ `-u step_1000=1000:250` computes 1000bp windows with a 250bp step, so intervals are computed at $[1, 1001), [251, 1251), \ldots$ This example uses a custom name of `step_1000`; without one the name would be `1000:250+1`. The step must divide the size.
+ `-v special_fancy_windows=windows.tsv` computes aggregations over custom windows defined in a CSV-like file. The headers `chr`, `start` and `end` are required but the file format is sniffed by DuckDB (csv, tsv etc are allowed). Intervals are left-closed right-open, i.e. $[start, end)$ and may be overlapping and gapped. `-w` is accepted as a synonym for `-v`.

The `-p 55` option aggregates 55 input files at a time in parallel worker processes. Files are independent only when each is aggregated in place, so `-p` has no effect when `--h5-out` is given and every input writes into one output file. All HDF5 files retrieved via `*.h5` will have windows computed in this case. Multiple globs can be specified, i.e. `-g 'path1/*.h5' -g 'path2/*.h5'`; quote them so that facet expands the pattern rather than the shell.

Re-running `agg` with a window name that is already present in the output is an error, so that a second run cannot silently change results already on disk. Pass `--overwrite` to replace them.

Other options are described in `facet agg --help`.

#### Coordinates and window boundaries

Amethyst stores 1-based positions, so window intervals are 1-based and half-open: a window covers `start <= pos < end`. Uniform windows are anchored at `offset`, which defaults to 1, giving $[1, 1+size), [1+size, 1+2\cdot size), \ldots$ Pass `+0` (for example `-u 10000=10000+0`) for windows anchored at 0 instead.

With a step smaller than the window size, the shifted strides would place their first window before the start of the chromosome — `-u 1000:500` would otherwise emit a window at `start=-499`. Windows beginning before `offset` are not written, since a negative or zero start is not a coordinate a downstream consumer can use. Positions below the first whole window of a shifted stride are still covered by the stride anchored at `offset`.

A windows file passed to `-v` is used exactly as given, including its coordinate convention, so make sure it is 1-based if it is to line up with the observations. A BED file is 0-based and half-open, so its intervals are one base to the left of the positions they are meant to select.

### Help

The options for facet can be explored at the command line by appending `--help`.

Example:
```
$ facet --help
Usage: facet [OPTIONS] COMMAND [ARGS]...

Options:
  --help  Show this message and exit.

Commands:
  agg       Compute window sums over methylation observations stored in...
  calls2h5  Ingest ScaleMethyl pipeline parquet files, plaintext .cov...
  convert   Convert an old Amethyst HDF5 file format to v2.0.0 format
  delete    Delete contexts, barcodes, or datasets from an Amethyst 2.0.0...
  alnbase2h5   Moved to `alnbase-agg run` (this prints how to get there).
  version
```

You can also call `--help` on subcommands. Example:

```facet agg --help```

### Logging

Every run writes a log to `amethyst_facet.log` in the working directory. `FACET_LOG_FILE` chooses a different path, or `FACET_LOG_FILE=none` disables the file. `FACET_LOG_LEVEL` sets the verbosity of both the file and the terminal (default `INFO`; `DEBUG` emits a line per dataset and per window stride, which is a great deal of output for a run over thousands of cells).

### Convert old Amethyst HDF5 file format to version 2.0.0

File format conversion is necessary prior to computing window aggregations using `facet` for Amethyst HDF5 files produced using earlier scripts.

The output file comes first, then one or more inputs:
```
facet convert new_format.h5 old_format.h5
```

+ `-n/--observations` names the v2 dataset the bp-resolution observations are written to (default `1`).
+ `-w/--windows` names the v2 dataset any window-shaped v1 datasets are written to (default `windows`). A v1 file has no room for a dataset name, so these names have to be supplied here.

Converting a file that is already v2 is an error rather than a silent no-op.

#### Explanation and schema comparison:

The old Amethyst HDF5 format stored datasets under a cell barcode under a context group:

```
/[context]/[barcode]
```

`context` values are typically CH and CG. The `barcode` values are unique identifiers attributed to single cells. Typically each value of `barcode` is found in both the CH and CG contexts.

The schema of `barcode` was `chr`, `pos`, `pct`, `c`, `t`, with `chr` the chromosome name, `pos` the bp position of the observation, `pct` equal to `c/(c+t)`, and `c` and `t` the methylated and unmethylated count at that position. 

This gave no clear way to store window aggregations alongside the bp-resolution observations. We therefore altered the schema to:

```
/[context]/[barcode]/[dataset]
```

The bp-resolution observations are stored under the dataset `1` by default, with the fields `chr`, `pos`, `c`, `t` in that order. Window aggregations are stored under their context and barcode under other names. The schema for window aggregations is `chr`, `start`, `end`, `c`, `t`, `c_nz`, `t_nz`. The `start` and `end` values denote the interval $[start, end)$. The `c` and `t` values store the sum of `c` and `t` counts for observed positions on that interval. Intervals with no observations are not reported. The `c_nz` and `t_nz` fields store the count of positions where `c >= 1` or `t >= 1` respectively.

A file also holds `/metadata/version`, a string dataset identifying the format, currently `amethyst2.0.0`.

`chr` is a fixed-width byte string, and its width is chosen per dataset to fit the longest chromosome name in that dataset (at least 10 bytes). Names are not truncated, so contigs such as `chr1_KI270706v1_random` and `chr1_KI270707v1_random` stay distinct.

Rows within a dataset are ordered lexicographically by `chr` and then numerically by position, because Amethyst records only the first row index and the row count for each chromosome and reads that one contiguous block.

### Delete datasets

Examples:

```
facet delete context CH *.h5
facet delete barcode AGCGAGCGAGCAHHCAHH *.h5
facet delete dataset 1 *.h5
```

Every file is checked before any of them is modified, because deletion happens in place and file by file. `/metadata` is never deleted, since it holds the format version marker.

HDF5 does not return freed storage to the filesystem, so deleting datasets does not shrink the files. Run `h5repack in.h5 out.h5` afterwards to reclaim the space.
