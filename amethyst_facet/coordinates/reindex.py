"""Add a constant to every position in an Amethyst file.

Single-base datasets have their `pos` shifted; window datasets have `start`
and `end` shifted by the same amount, so a window still covers the calls it was
summed from. Counts are untouched.

The rewrite is in place, dataset by dataset, and cannot be undone part way: a
run that stops in the middle leaves some datasets shifted and others not, and
nothing in the positions themselves says which. So the file is marked before
the first write (the attribute `reindex_in_progress` on /metadata) and the mark
is removed after the last. A file that still carries the mark is refused, here
and by `facet check-index`, and has to be restored from its source.
"""

from __future__ import annotations

from pathlib import Path

import h5py
import numpy as np
from loguru import logger

from .check import REINDEX_MARKER


class ReindexError(Exception):
    pass


def _datasets(file: h5py.File):
    """Every dataset under a context group, at /context/barcode or /context/barcode/name."""
    for context in file:
        if context == "metadata" or not isinstance(file[context], h5py.Group):
            continue
        for item in file[context].values():
            if isinstance(item, h5py.Dataset):
                yield item
            elif isinstance(item, h5py.Group):
                for dataset in item.values():
                    if isinstance(dataset, h5py.Dataset):
                        yield dataset


def position_fields(dataset: h5py.Dataset) -> tuple[str, ...]:
    names = dataset.dtype.names or ()
    if "pos" in names:
        return ("pos",)
    if "start" in names and "end" in names:
        return ("start", "end")
    return ()


def check_reindexable(path: str | Path, shift: int) -> int:
    """Raise unless every dataset of `path` can be shifted by `shift`. Returns the number of datasets.

    Run on every file before any is changed. A negative shift needs the data
    read once, to be sure no position would go below zero.
    """
    path = Path(path)
    if not path.is_file():
        raise ReindexError(f"{path} does not exist.")
    if not h5py.is_hdf5(path):
        raise ReindexError(f"{path} is not an HDF5 file.")
    count = 0
    with h5py.File(path, "r") as file:
        if "metadata" in file and REINDEX_MARKER in file["metadata"].attrs:
            raise ReindexError(
                f"{path}: an earlier 'facet reindex' did not finish, so some of its datasets are shifted "
                f"and some are not. Restore the file from its source before reindexing it."
            )
        for dataset in _datasets(file):
            fields = position_fields(dataset)
            if not fields:
                raise ReindexError(
                    f"{path}: {dataset.name} has neither a 'pos' field nor 'start' and 'end' fields, so it is "
                    f"not known how to shift it. Shifting the rest would leave the file inconsistent."
                )
            if shift < 0 and dataset.shape[0] > 0:
                lowest = int(dataset.fields(fields[0])[()].min())
                if lowest + shift < 0:
                    raise ReindexError(
                        f"{path}: {dataset.name} has a position of {lowest}, which a shift of {shift} "
                        f"would make negative."
                    )
            count += 1
    return count


def reindex_file(path: str | Path, shift: int, declare_base: int | None = None) -> int:
    """Shift every position in `path` by `shift`, in place. Returns the number of datasets rewritten.

    `declare_base` is written to /metadata/coordinate_base. Without it, a base
    the file already declares is moved by `shift`, and a file that declares
    none still declares none.
    """
    path = Path(path)
    count = check_reindexable(path, shift)
    with h5py.File(path, "r+") as file:
        metadata = file.require_group("metadata")
        metadata.attrs[REINDEX_MARKER] = shift
        file.flush()
        # A shift of 0 changes no position: only the declaration below is written.
        for dataset in (_datasets(file) if shift != 0 else ()):
            if dataset.shape[0] == 0:
                continue
            data = dataset[()]
            for name in position_fields(dataset):
                data[name] = data[name] + shift
            dataset[...] = data
        declared = int(metadata["coordinate_base"][()]) if "coordinate_base" in metadata else None
        new_base = declare_base if declare_base is not None else (declared + shift if declared is not None else None)
        if new_base is not None:
            if "coordinate_base" in metadata:
                del metadata["coordinate_base"]
            metadata.create_dataset("coordinate_base", data=new_base)
        # A reference check recorded by the writer described the old positions.
        if shift != 0 and "reference_check" in metadata:
            del metadata["reference_check"]
        if shift != 0:
            history = list(metadata.attrs.get("reindex_history", np.zeros(0, dtype=np.int64)))
            metadata.attrs["reindex_history"] = np.array(history + [shift], dtype=np.int64)
        file.flush()
        del metadata.attrs[REINDEX_MARKER]
    logger.info("Shifted positions by {:+d} in {} datasets of {}", shift, count, path)
    return count
