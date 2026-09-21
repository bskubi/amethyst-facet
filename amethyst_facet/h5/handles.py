from contextlib import contextmanager
import dataclasses as dc
import logging
from pathlib import Path
from typing import *

import h5py

import amethyst_facet as fct

class InvalidDecrement(Exception):
    def __init__(self, message: str):
        message = (
            f"Attempted to decrement count on H5UserCounter with zero or negative count.\n"
            f"{message}"
        )
        super().__init__(message)

@dc.dataclass
class H5UserCounter:
    file: h5py.File
    count: int = 0

    def __post_init__(self):
        self.increment()

    def increment(self):
        self.count += 1
    
    def decrement(self):
        if self.count <= 0:
            raise InvalidDecrement(f"{self}")
        self.count -= 1

    def closed_unused(self):
        if self.count <= 0:
            self.file.close()
            return True
        return False

class ConflictingMode(Exception):
    def __init__(self, path: str | Path, held: str, wanted: str):
        message = (
            f"Amethyst H5 file {path} is already open in this process in mode '{held}', "
            f"but mode '{wanted}' was requested for it. Writing to a file while it is open "
            f"read-only cannot work, so open it once in a mode that covers both uses."
        )
        super().__init__(message)

# Open HDF5 files, keyed by resolved absolute path. Keying by the caller's own
# str or Path would let "cells.h5" and Path("cells.h5") name two independent
# h5py handles on one file, which HDF5 then either refuses or, worse, allows.
handles: Dict[str, H5UserCounter] = dict()

def handle_key(path: str | Path) -> str:
    return str(Path(path).absolute())

# h5py modes that grant write access.
write_modes = frozenset({"r+", "w", "w-", "x", "a"})

def read_version(path: str | Path):
    """Return the Amethyst format version recorded in a file, or None.

    Opens read-only and never creates the file: this is a probe, and a probe
    that leaves an empty HDF5 file behind destroys the distinction between a
    file that does not exist and one that carries no version.
    """
    if not Path(path).exists():
        return None
    try:
        with open(path, mode="r") as file:
            return file["/metadata/version"][()].decode()
    except Exception as e:
        logging.debug(f"Could not read /metadata/version from {path}: {e}")
        return None

def version_match(path: str | Path):
    return read_version(path) == fct.h5.version

def write_version(path: str | Path):
    with open(path) as file:
        file.create_dataset("/metadata/version", data=fct.h5.version)
        logging.debug(f"Wrote Amethyst /metadata/version='{fct.h5.version}' to {path}")

def close(path: str | Path):
    key = handle_key(path)
    if key in handles:
        handles[key].decrement()
        if handles[key].closed_unused():
            del handles[key]

def close_all():
    """Close every cached handle, whatever its use count.

    A reader is a generator that closes its file when it finishes, so a caller
    that abandons one part-way -- or an exception whose traceback keeps its
    frames alive -- leaves the handle open and cached. That matters because the
    cache is keyed by path: a later open of the same path is served the stale
    handle, even if the file on disk has since been replaced.
    """
    for counter in list(handles.values()):
        try:
            counter.file.close()
        except Exception as e:
            logging.debug(f"Could not close cached handle {counter.file}: {e}")
    handles.clear()


@contextmanager
def open(path: str | Path, mode: str = "a", *args, **kwargs) -> Generator[h5py.File, None, None]:
    key = handle_key(path)
    opened = False
    try:
        if key not in handles:
            file = h5py.File(path, mode=mode, *args, **kwargs)
            handles[key] = H5UserCounter(file)
            opened = True
        else:
            # h5py reports only 'r' or 'r+'. A cached read-only handle cannot
            # serve a request for write access, and silently handing it over
            # produces 'no write intent on file' much later, far from the cause.
            held = handles[key].file.mode
            if mode in write_modes and held == "r":
                # Raised before increment, so this caller never became a user
                # of the handle and must not decrement it on the way out.
                raise ConflictingMode(path, held, mode)
            handles[key].increment()
            opened = True
        yield handles[key].file
    finally:
        if opened:
            close(path)