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

### Ingest alnbase hit tables

`facet alnbase2h5` aggregates [alnbase](https://github.com/bskubi/alnbase) hit-row parquet — one row per aligned base that a query matched — into Amethyst v2 H5 files and a premethyst-style cellInfo table. Unlike `calls2h5`, whose inputs are already per-position counts, this does the aggregation itself: it decides what each read's methylation context is, applies a read filter, collapses overlapping mates, and counts per position and per cell.

```
facet alnbase2h5 --recipe cg_ch.toml --hits 'calls_*_*.parquet' -o h5/ -p 8 --memory-budget 32GB
```

What goes in the recipe rather than on the command line is everything that defines the measurement: the contexts, the cell barcode, the read filter, and which contexts reach the H5. `examples/alnbase_cg_ch.toml` is a commented starting point, and `--explain` describes what a recipe will do without running it.

+ **Contexts are declared, not built in.** A context is a name plus the alnbase queries (or a SQL predicate) that mean methylated and unmethylated at a position, so `CG`, `CH`, NOMe's `GCH` and a single `CAC` are all written the same way. The name becomes the H5 group, and `c`/`t` are the Amethyst field names.
+ **The read filter is a ladder over the observed site count.** How suspicious a given methylation level is depends on how many sites the read covered, so rules are keyed by that count — pass everything with 1-2 CH sites, allow one methylated call out of 3-5, require under 40% above that — and the first matching rung decides. The rungs must tile the whole range with no gap or overlap, which is checked when the recipe is read rather than partway through a run.
+ **One output set per input shard.** Each shard becomes `<shard>.h5`, `<shard>.cellInfo.txt` and `<shard>.qc.tsv`. alnbase can partition its output so that every row for a cell lands in one file (`--partition-by CB:Z`), which makes a shard's cells complete in themselves, so nothing has to be merged afterwards and peak memory is set by the largest shard rather than by the whole experiment. That invariant is measured against the data before any work starts; `--allow-split-cells` proceeds anyway, accepting that the per-shard results are then partial.
+ **`--memory-budget` is a total** for the run, divided across `--processes` workers, so it can be sized against the machine rather than multiplied out by hand.
+ **cellInfo lists every barcode**, including those excluded from the H5 by `min_reads`, so the threshold can be revisited without re-running and QC plots see the barcodes that were dropped. It has premethyst's ten positional columns and no header, because Amethyst's `addCellInfo` names them by position. `<shard>.qc.tsv` carries the same numbers with a header and the shard name, for reading.

Only base-resolution data is written; run `facet agg` afterwards for windows.

#### Coordinates

alnbase hit tables are 0-based and record that in their manifest; Amethyst is 1-based. The shift is applied once, from the base the manifest declares, rather than from a hardcoded `+1`, and a parquet file with no manifest is refused rather than assumed. The convention of the result is then recorded in the file as `/metadata/coordinate_base`, so a later reader need not take it on trust.

Files written by premethyst, ScaleMethyl or facet before 1.3.0 carry no such dataset. Its absence means "not stated", not "wrong", so it is only ever a warning.

#### Verify the coordinates against the reference

A shift of one base is the one error here that produces output nothing downstream can question: every file writes, every count is plausible, every plot has the right shape, and every cytosine is reported one base from where it is. Pass `--reference` and it is checked against the genome before anything is written.

```
facet alnbase2h5 --recipe cg_ch.toml --hits 'calls_*_*.parquet' -o h5/ -r hg38.fa
```

Two things are checked, and they are checked differently because they fail differently.

+ **Is this the reference the run used?** Exactly, and for free. The alnbase manifest records every `@SQ` contig with its length, so comparing that with the FASTA index settles it without reading a base. Nothing in common means a naming difference — `chr1` against Ensembl's `1` — and a shared contig of a different length means a different assembly; both stop the run. A contig simply absent from the FASTA does not: verifying a run against a primary-only FASTA is ordinary, so that warns, and the positions on the shared contigs are still checked.
+ **Do the positions land on the right base?** On a sample. alnbase's hit rows carry `refr_base`, the reference base at the column the row is anchored on, so this needs no assumption about what a context means: take the position as facet would write it, look the base up, and compare. The sample is also scored one and two bases either side, so a failure names the shift — "0 of 2000 match as written, 2000 of 2000 match one base to the left" — instead of leaving the reader to guess between a shift, the wrong genome and a bug.

The result is refused rather than written, because an hour of aggregation that produces shifted files is worse than an error message; `--allow-reference-mismatch` proceeds anyway. Either way the outcome is recorded in each file as `/metadata/reference_check`, so the evidence travels with the data rather than staying in a terminal. A file written without `--reference` has no such dataset, and the run says so as it starts.

`--verify-sites` sets how many positions are sampled (default 2000; `0` checks the contigs only) and `--verify-shards` how many shards they are drawn from (default 4, spread evenly). A shift is systematic, so a few thousand positions settle it; which contigs exist is settled exactly by the other check, so breadth is not this one's job.

One detail decides whether this check works at all. alnbase walks a read 5'→3' along its conversion strand, so on a minus-strand read the walk runs backwards along the reference with both sides reverse complemented, and `refr_base` there is the complement of what the FASTA holds. The comparison complements those rows, identifying them from the hit table's `strand` column — the walk's own direction, not the FLAG's `is_reverse`, which differs from it for exactly one mate of every pair. Write the hits with `-F strand` to get that column. Without it the check accepts either orientation, which is much weaker: a CG's C and the G opposite it are complements, so a one-base shift inside a CG then looks like a correct call. The run warns when it has to fall back that way.

For the same reason, a mis-orientation on CG data and a one-base shift are hard to tell apart — both are reported, and the message says so rather than picking one.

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
  alnbase2h5   Aggregate alnbase hit tables into per-shard Amethyst v2.0.0...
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
