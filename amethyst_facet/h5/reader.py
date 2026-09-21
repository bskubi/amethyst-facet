import dataclasses as dc
import logging
from pathlib import Path
from typing import *
import warnings

import h5py
from loguru import logger
from numpy.typing import NDArray

from .dataset import Dataset
import amethyst_facet as fct

class ReaderException(Exception):
    def __init__(self, message: str):
        super().__init__(message)

class ReaderFileMismatch(ReaderException):
    def __init__(self, class_type: type, path: str | Path, file_format: str):
        message = (
            f"Mismatch between amethyst_facet.h5.Reader of type {class_type} and file format '{file_format}' of {path}. "
            f"This error may occur by attempting to convert a V2 file with 'facet convert', or by attempting to perform "
            f"other operations such as 'facet agg' on a V1 file. Make sure to convert V1 files using 'facet convert' before "
            f"running other facet operations on them."
        )
        super().__init__(message)

class ReaderMissingFile(ReaderException):
    def __init__(self, path: str | Path):
        message = (
            f"Input Amethyst H5 file {Path(path).absolute()} does not exist. "
            f"Check the path for typos, and check that any --glob pattern matched the files you expected."
        )
        super().__init__(message)


@dc.dataclass
class Reader:
    paths: List[str | Path] = dc.field(default_factory=list)
    skip: Dict[str, Set] = dc.field(default_factory=dict)
    only: Dict[str, Set] = dc.field(default_factory=dict)
    # Read-only by default. Opening an input 'a' creates it when the path is
    # mistyped, so a typo used to look like a file with nothing in it and the
    # run reported success; it also makes read-only inputs unusable.
    mode: str = "r"
    reader_type: str = "Reader"

    def __post_init__(self):
        for k in self.skip:
            if self.skip[k] is None:
                self.skip[k] = set()
        for k in self.only:
            if self.only[k] is None:
                self.only[k] = set()

    def obtain(self, item: h5py.Dataset):
        if isinstance(item, h5py.Dataset):
            return item.file.filename, item.name, item[:]
        else:
            return item
    
    def not_implemented_error(self):
        raise NotImplementedError("Cannot use amethyst_facet.h5.Reader class directly -- use ReaderV1 or ReaderV2")

    def read(
            self, 
            file_or_group: h5py.File | h5py.Group, 
            level: str,
            ignore: Callable = lambda x: False
            ) -> Generator[h5py.Group | h5py.Dataset, None, None]:

        logging.debug(f"Reader.read(file_or_group={file_or_group}, level={level})")
        skip = set(self.skip.get(level, set())) or set()
        only = set(self.only.get(level, set())) or set()
        logging.debug(f"{self.reader_type} reading from {level} {file_or_group}")
        if only:
            only = only.difference(skip)
            logging.debug(f"only={only}\n")
            for only_item in only:
                present = only_item in file_or_group
                
                if present:
                    ignore_it = ignore(file_or_group[only_item])
                else:
                    ignore_it = True
                if present and not ignore_it:
                    logging.debug(f"Yielding {level} {file_or_group.file.filename}::{file_or_group[only_item].name}")
                    yield self.obtain(file_or_group[only_item])
                elif present:
                    logging.debug(f"Skipped {file_or_group.file.filename}::{file_or_group[only_item].name} (present: {present}, ignored: {ignore_it})")
                else:
                    # Asked for by name and not there: warn rather than log at
                    # debug, because the usual cause is a typo or a stale list
                    # and the symptom is otherwise a silently empty result.
                    logger.warning(
                        "{} requested by name is not present in {}, so nothing was read for it.",
                        f"{file_or_group.name.rstrip('/')}/{only_item}",
                        file_or_group.file.filename
                    )
        else:
            for h5_item in file_or_group:
                
                not_skipped = h5_item not in skip
                ignore_it = ignore(file_or_group[h5_item])
                if not_skipped and not ignore_it:
                    logging.debug(f"Yielding {level} {file_or_group.file.filename}::{file_or_group[h5_item].name}")
                    yield self.obtain(file_or_group[h5_item])
                else:
                    logging.debug(f"Skipped {file_or_group.file.filename}::{file_or_group[h5_item].name} (not_skipped: {not_skipped}, ignored: {ignore_it})")

    def is_observations(self, dataset: h5py.Dataset) -> bool:
        return isinstance(dataset, h5py.Dataset) and all(col in dataset.dtype.names for col in ["chr", "pos"])

    def is_windows(self, dataset: h5py.Dataset) -> bool:
        return isinstance(dataset, h5py.Dataset) and all(col in dataset.dtype.names for col in ["chr", "start", "end"])

    def file_contexts(self, file: h5py.File):
        def ignore(it):
            if not isinstance(it, h5py.Group):
                return f"not h5py.Group (type={type(it)})"
            elif it.name == "/metadata":
                return f"name=/metadata"
            return False

        yield from self.read(file, "contexts", ignore)

    def check_format(self, it: h5py.Group | h5py.Dataset):
        """Raise if what sits under a context belongs to the other format version.

        In v1 a barcode is a Dataset; in v2 it is a Group holding one or more
        named datasets. Seeing the wrong one means the reader and the file
        disagree about the format, which is worth an error rather than an
        empty result.
        """
        if isinstance(it, h5py.Dataset) and isinstance(self, fct.h5.ReaderV2):
            logging.debug("Raising V1-file/ReaderV2 mismatch")
            raise ReaderFileMismatch(type(self), it.file.filename, "V1")
        if isinstance(it, h5py.Group) and isinstance(self, fct.h5.ReaderV1):
            logging.debug("Raising V2-file/ReaderV1 mismatch")
            raise ReaderFileMismatch(type(self), it.file.filename, "V2")

    def context_barcodes(self, context: h5py.Group):
        def ignore(it):
            self.check_format(it)
            if not isinstance(it, h5py.Group):
                return f"not h5py.Group (type={type(it)})"
            return False
        yield from self.read(context, "barcodes", ignore)

    def contexts(self) -> Generator[h5py.Group, None, None]:
        for path in set(self.paths):
            if not Path(path).exists():
                raise ReaderMissingFile(path)
            with fct.h5.open(path, mode=self.mode) as file:
                yield from self.file_contexts(file)

    def barcode_observations(self, barcode: h5py.Group):
        self.not_implemented_error()

    def barcode_windows(self, barcode: h5py.Group):
        self.not_implemented_error()

    def barcodes(self) -> Generator[h5py.Group, None, None]:
        self.not_implemented_error()

    def observations(self) -> Generator[Dataset, None, None]:
        self.not_implemented_error()

    def windows(self) -> Generator[Dataset, None, None]:
        self.not_implemented_error()