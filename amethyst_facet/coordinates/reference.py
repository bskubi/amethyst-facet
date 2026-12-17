"""Read chromosomes of a reference FASTA as byte arrays.

Only what the coordinate check needs: one whole chromosome at a time, upper
case, as a numpy uint8 array. A `.fai` index beside the FASTA is used when
present; without one the file is scanned once to build the same index in
memory. Gzipped FASTA cannot be read at an offset, so it is read whole.

Each chromosome is kept once it has been read, so memory grows to the size of
the chromosomes the data touches: about one byte per base.
"""

from __future__ import annotations

import gzip
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
from loguru import logger


class ReferenceError(Exception):
    pass


@dataclass(frozen=True)
class FaiEntry:
    length: int
    offset: int
    linebases: int
    linewidth: int


def _read_fai(path: Path) -> dict[str, FaiEntry]:
    index = {}
    with open(path) as file:
        for line in file:
            parts = line.rstrip("\n").split("\t")
            if len(parts) < 5:
                raise ReferenceError(f"{path} is not a FASTA index: expected 5 tab-separated columns per line.")
            index[parts[0]] = FaiEntry(*(int(x) for x in parts[1:5]))
    return index


def _scan_fasta(path: Path) -> dict[str, FaiEntry]:
    """Build what `samtools faidx` would write, by reading the file once."""
    logger.info("{} has no .fai index; scanning it once. 'samtools faidx' would make later runs faster.", path)
    index: dict[str, FaiEntry] = {}
    name = None
    length = offset = linebases = linewidth = 0
    position = 0
    with open(path, "rb") as file:
        for line in file:
            if line.startswith(b">"):
                if name is not None:
                    index[name] = FaiEntry(length, offset, linebases, linewidth)
                name = line[1:].split()[0].decode()
                length, linebases, linewidth = 0, 0, 0
                offset = position + len(line)
            elif name is not None:
                bases = len(line.rstrip(b"\r\n"))
                if linebases == 0 and bases:
                    linebases, linewidth = bases, len(line)
                length += bases
            position += len(line)
    if name is not None:
        index[name] = FaiEntry(length, offset, linebases, linewidth)
    return index


# Sequences are stored with PAD zero bytes at each end, so that a lookup a few
# bases before the first base or after the last needs no bounds check: a zero
# byte is no base, and matches nothing.
PAD = 8


def _clean(raw: bytes) -> np.ndarray:
    """Sequence bytes without line ends, upper case, padded with PAD zero bytes at each end."""
    array = np.frombuffer(raw, dtype=np.uint8)
    array = array[array >= 65]          # drops \n, \r and anything that is not a letter
    padded = np.zeros(len(array) + 2 * PAD, dtype=np.uint8)
    padded[PAD:PAD + len(array)] = array & 0xDF      # a..z -> A..Z; A..Z unchanged
    return padded


@dataclass
class Reference:
    path: Path
    index: dict[str, FaiEntry] = field(default_factory=dict)
    sequences: dict[str, np.ndarray] = field(default_factory=dict)

    @classmethod
    def open(cls, path: str | Path) -> "Reference":
        path = Path(path)
        if not path.is_file():
            raise ReferenceError(f"Reference FASTA {path} does not exist.")
        reference = cls(path)
        if path.suffix == ".gz":
            reference._read_gzipped()
            return reference
        fai = Path(str(path) + ".fai")
        reference.index = _read_fai(fai) if fai.is_file() else _scan_fasta(path)
        if not reference.index:
            raise ReferenceError(f"No sequences found in {path}.")
        return reference

    def _read_gzipped(self) -> None:
        logger.info("{} is gzipped, so it is read whole into memory.", self.path)
        name, chunks = None, []
        with gzip.open(self.path, "rb") as file:
            for line in file:
                if line.startswith(b">"):
                    if name is not None:
                        self.sequences[name] = _clean(b"".join(chunks))
                    name, chunks = line[1:].split()[0].decode(), []
                elif name is not None:
                    chunks.append(line)
        if name is not None:
            self.sequences[name] = _clean(b"".join(chunks))
        if not self.sequences:
            raise ReferenceError(f"No sequences found in {self.path}.")

    def names(self) -> set[str]:
        return set(self.index) | set(self.sequences)

    def get(self, name: str) -> np.ndarray | None:
        """The chromosome's bases as upper-case bytes with PAD zero bytes at each end, or None
        if the reference has no such name. Base i (0-based) is at index PAD + i."""
        if name in self.sequences:
            return self.sequences[name]
        entry = self.index.get(name)
        if entry is None:
            return None
        if entry.length == 0:
            sequence = np.zeros(2 * PAD, dtype=np.uint8)
        else:
            lines = (entry.length - 1) // entry.linebases
            span = entry.length + lines * (entry.linewidth - entry.linebases)
            with open(self.path, "rb") as file:
                file.seek(entry.offset)
                sequence = _clean(file.read(span))
            if len(sequence) - 2 * PAD != entry.length:
                raise ReferenceError(
                    f"{self.path}: read {len(sequence) - 2 * PAD} bases for {name}, but its index says {entry.length}. "
                    f"The .fai does not belong to this FASTA; remake it with 'samtools faidx'."
                )
        self.sequences[name] = sequence
        return sequence
