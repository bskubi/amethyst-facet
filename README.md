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

A format that starts with `{ignore}/` matches whatever directories come first: the rest of the format is matched against the last components of the path. Other placeholders match across `/`, and a barcode or context that would contain `/` is refused.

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

### Check whether positions are 0-based or 1-based

Amethyst expects 1-based positions. `facet check-index` tells you which base a file is in, by looking every call up in the reference genome.

```
facet check-index -r mm10.fa --max-cells 20 cells.h5
```

On a small test file with 0-based positions, `facet check-index -r genome.fa cells.h5` prints:

```
cells.h5
  CG: 1,515 sites in 3 cells; on a CG context if 0-based: 1,515 (100%), if 1-based: 802 (52.94%)
  CH: 4,458 sites in 3 cells; on a CH context if 0-based: 4,458 (100%), if 1-based: 1,508 (33.83%)
  CALL: 0-based. All 5,973 sites match their context with 0-based positions (100%).

WARNING: 1 file(s) hold 0-based positions, and Amethyst expects 1-based.
These parts of Amethyst compare a call's position with 1-based coordinates:
  - makeWindows(genes = ...) and makeWindows(promoter = TRUE): gene and promoter coordinates come from a GTF (1-based), matched as start <= pos <= end
  - makeWindows(bed = ...): regions are matched as start <= pos <= end
  - DMR and window coordinates that Amethyst reports (calcSmoothedWindows, testDMR, collapseDMR's gene annotation) are in the positions' own base, so they are one base off against a 1-based annotation
A call on the first or last base of a region is assigned to the wrong side of it, and reported coordinates are one base off. Windows made by 'facet agg' and Amethyst's fixed-size windows are consistent within a file in either base.

To make the positions 1-based (this rewrites the files in place; see 'facet reindex --help'):

  facet reindex --shift 1 --declare-base 1 cells.h5
```

+ Each call is looked up twice, as a 0-based and as a 1-based position. The sequence found there is compared with the context the call is stored under. A call on either strand counts: a C followed by the context, or a G preceded by its complement.
+ With the right base every call lies on its context. With the wrong one a part of them still do, because the neighbouring base is often a C or G of the same site. When the match is not 100%, both percentages are reported and the higher one is called.
+ Contexts checked are `CG`, `CH`, `CHG` and `CHH`. Other contexts are listed as not checked.
+ `--max-cells N` checks the first N cells of each context. The default is every cell.
+ The reference is a FASTA file, plain or gzipped. A `.fai` index beside it is used if present. Memory use grows to about one byte per base of the chromosomes the calls touch.
+ Calls on chromosomes the reference lacks are left out and counted. If fewer than 90% of sites match under either base, the reference is probably not the one the calls were made against, and the call is marked unreliable.
+ If the file declares a base in `/metadata/coordinate_base`, the report says whether the data confirm it. When the positions are right and only the declaration is wrong, the suggested command is `facet reindex --shift 0 --declare-base 1`, which changes the declaration alone.
+ `--tsv counts.tsv` writes the counts per file and context.
+ The exit status is 1 when a file is not in the base given by `--expect` (default 1), or when its declared base contradicts its data.

What a wrong base changes in Amethyst: `makeWindows` with `genes`, `promoter = TRUE` or `bed` matches calls to regions as `start <= pos <= end` in 1-based coordinates, so a call on the first or last base of a region lands on the wrong side of it. Coordinates Amethyst reports for windows and DMRs are one base off against a 1-based annotation. Fixed-size windows are consistent within a file in either base.

### Shift every position by a constant

```
facet reindex --shift 1 --declare-base 1 cells.h5
```

+ `pos` is shifted in single-base datasets, and `start` and `end` in window datasets, so a window still covers the calls it was summed from. Counts do not change. Window datasets keep their names.
+ `--declare-base` records the new base in `/metadata/coordinate_base`.
+ Files are rewritten in place. `--out-dir DIR` writes shifted copies and leaves the inputs alone.
+ Every file is checked before any is changed. A negative shift that would make a position negative is refused.
+ An interrupted run leaves the file it was working on half shifted. That file is marked, and both commands refuse it from then on. Restore it from its source. Keep the originals until `facet check-index` confirms the result.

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

A file may hold `/metadata/coordinate_base`, 0 or 1, stating the base of its positions. Amethyst expects 1. Files from premethyst, ScaleMethyl and older versions of facet carry no such dataset, so its absence means "not stated". `facet reindex --declare-base` writes it, and `facet check-index` compares it with the data.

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
