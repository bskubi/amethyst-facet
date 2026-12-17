import glob
import io
import itertools
import logging
from pathlib import Path
from typing import *
import h5py
from loguru import logger

class InvalidCompressionArgs(ValueError):
    def __init__(self, compression, compression_opts):
        message = f"Invalid h5py compression arguments compression='{compression}' and compression_opts='{compression_opts}'"
        super().__init__(message)

class InvalidGlobs(ValueError):
    def __init__(self, orig_globs, globs):
        message = (
            f"Unable to parse globs:\n"
            f"{orig_globs}\n"
            f"Final result:\n"
            f"{globs}\n"
        )
        super().__init__(message)

class FailedFilenamesGlobsConcat(ValueError):
    def __init__(self, filenames: List[str], globs: List[str]):
        message = (
            f"Unable to concatenate list of filenames and list of globs:\n"
            f"Filenames: {filenames}\n"
            f"Globs: {globs}\n"
        )
        super().__init__(message)

class BarcodeFileProblem(Exception):
    def __init__(self, message: str):
        message = message + (
            "Barcode files should be a file containing a newline-separated list "
            "of barcodes to skip (--skipbc) or require (--requirebc)\n"
        )
        super().__init__(message)

class MissingBarcodeFile(BarcodeFileProblem):
    def __init__(self, filename: str | Path):
        message = f"Could not find barcode file {filename}\n"
        super().__init__(message)

class EmptyBarcodeFile(BarcodeFileProblem):
    def __init__(self, filename: str | Path):
        message = (
            f"{filename} lists no barcodes. A file of barcodes to keep that keeps none "
            f"would select nothing; an empty list used to be read as 'no filter' and selected every barcode.\n"
        )
        super().__init__(message)

class FailedReadBarcodeFile(BarcodeFileProblem):
    def __init__(self, filename: str | Path):
        message = (
            f"{filename} exists but barcodes could not be read from it "
            "-- check read permissions, file format\n"
        )
        super().__init__(message)

class CLIOptionsParser:
    def parse_h5py_compression(self, compression: str, compression_opts: str) -> Tuple[str, Any]:
        """Make CLI compression and compression_opts args h5py-compatible
        """
        compression = compression.strip()

        if compression_opts and not compression:
            raise InvalidCompressionArgs(compression, compression_opts)

        try:
            # Some compressors (i.e. gzip) require compression_opts be an int
            # others don't. So try and convert and use the original version otherwise.
            compression_opts = int(compression_opts)
        except:
            if compression_opts == "":
                compression_opts = None

        if compression == "":
            compression = None

        try:
            bio = io.BytesIO()
            with h5py.File(bio, "w") as f:
                f.create_dataset("test", shape=1, dtype=int, compression=compression, compression_opts=compression_opts)
        except Exception as e:
            raise InvalidCompressionArgs(compression, compression_opts)

        return compression, compression_opts

    def combine_paths_globs(self, paths: List[str | Path], orig_globs: List[str]) -> List[str]:
        paths = list(paths)
        orig_globs = list(orig_globs)
        globs = []
        try:
            matched = {it: glob.glob(it) for it in orig_globs}
            globs = list(itertools.chain.from_iterable(matched.values()))
        except Exception as e:
            raise InvalidGlobs(orig_globs, globs) from e

        # A pattern that matches nothing contributes no files, which otherwise
        # looks exactly like success with fewer cells in the result.
        for pattern, files in matched.items():
            if not files:
                logger.warning("Glob pattern '{}' matched no files, so it contributed no inputs.", pattern)

        try:
            paths = paths + globs
        except Exception as e:
            raise FailedFilenamesGlobsConcat(paths, globs) from e
        # The same file named twice (twice by hand, or once by hand and once by
        # a glob) is one input. Left in, two workers would write the same file.
        unique = {}
        for path in paths:
            unique.setdefault(str(Path(path).resolve()), path)
        return list(unique.values())
    
    def read_barcode_file(self, filename: str, allow_empty: bool = True) -> List[str]:
        """Read barcodes from a file containing a newline-separated list of barcodes

        An empty file is fine for a list of barcodes to skip. For a list of
        barcodes to keep, pass allow_empty=False: downstream an empty list
        means "no filter", so an empty file would select every barcode.
        """
        filename = filename or ""
        result = []
        if filename.strip():
            # exists() has to be called: the bound method itself is always
            # truthy, so the missing-file branch never fired and a typo'd path
            # was reported as an unreadable or malformed file instead.
            if not Path(filename).exists():
                raise MissingBarcodeFile(filename)

            try:
                with open(filename) as file:
                    lines = file.readlines()
                    logging.debug(lines)
                    result = [r.strip() for r in lines if r.strip()]
                    logging.debug(result)
            except Exception as e:
                raise FailedReadBarcodeFile(filename) from e
            if not result and not allow_empty:
                raise EmptyBarcodeFile(filename)
        return result
