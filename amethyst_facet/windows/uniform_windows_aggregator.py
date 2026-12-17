import dataclasses as dc
from .windows_aggregator import WindowsAggregator
import amethyst_facet as fct

import polars as pl
from loguru import logger

class UniformWindowsAggregatorException(Exception):
    def __init__(self, properties: str, message: str):
        message = f"Problem with uniform windows aggregation with {properties}:\n{message}"
        super().__init__(message)

class InvalidSize(UniformWindowsAggregatorException):
    def __init__(self, properties: str):
        message = "Size must be a positive integer."
        super().__init__(properties, message)

class InvalidStep(UniformWindowsAggregatorException):
    def __init__(self, properties: str):
        message = "Step must be a positive integer, and size must be divisible by step."
        super().__init__(properties, message)

@dc.dataclass
class UniformWindowsAggregator(WindowsAggregator):
    size: int
    step: int = None
    offset: int = 1
    # Lower bounds on the windows that are kept. start_min defaults to offset in
    # __post_init__: with a step smaller than the size, the strides are shifted
    # left of the anchor, so the first window of each stride can begin before
    # the start of the chromosome (-u 1000:500 yields start=-499), and a
    # negative genomic coordinate breaks most downstream consumers. Positions
    # below the first whole window of a stride are simply not covered by that
    # stride, which is inherent to stepped tiling; they are still covered by the
    # stride anchored at offset.
    name: str = None
    start_min: int | None = None
    end_min: int | None = None
    # Whether the warning about observations below the offset has been given.
    warned_below_offset: bool = dc.field(default=False, repr=False, compare=False)

    @property
    def properties(self) -> str:
        return f"size: {self.size} step: {self.step} offset: {self.offset} name: {self.name}"

    def __post_init__(self):
        if self.size <= 0:
            raise InvalidSize(self.properties)
        if not self.step:
            self.step = self.size
        if self.step <= 0 or self.size % self.step != 0:
            raise InvalidStep(self.properties)
        if self.name is None or not self.name.strip():
            self.name = f"{self.size}:{self.step}+{self.offset}"
        if self.start_min is None:
            self.start_min = self.offset

    def aggregate(
            self,
            observations: fct.h5.Dataset
        ) -> fct.h5.Dataset:
        # Create empty dataframe to avoid error when concatenating
        windows_schema = {"chr": pl.String, "start": pl.Int64(), "end": pl.Int64, "c": pl.Int64, "t": pl.Int64}
        values_strides = [pl.DataFrame(schema=windows_schema)]
        values = self.clean_values(observations.pl())

        # An observation below the first window start is in no window at all.
        # The usual cause is 0-based positions aggregated with the default
        # offset of 1, which leaves out position 0 of every chromosome.
        if self.start_min is not None and not self.warned_below_offset:
            below = values.filter(pl.col.pos < self.start_min).height
            if below:
                self.warned_below_offset = True
                logger.warning(
                    "{} observation(s) of {} lie below position {}, where the first '{}' window starts, "
                    "and are in no window. If positions are 0-based, use an offset of +0 "
                    "(for example -u {}:{}+0). Further datasets with such observations are not reported.",
                    below, observations.display_path, self.start_min, self.name, self.size, self.step
                )

        # Accumulate uniform windows at offsets determined by step
        for stride in range(0, self.size, self.step):
            offset = self.offset + stride
            windowed = values.with_columns(
                start = (pl.col.pos - offset) // self.size * self.size + offset
            )
            windowed = windowed.with_columns(
                end = pl.col.start + self.size
            )
            windowed = windowed.select("chr", "start", "end", "c", "t")
            values_strides.append(windowed)
        values = pl.concat(values_strides)

        # Compute aggregations
        values = self._group_agg_sort(values)

        # Drop windows that begin before the first coordinate (see start_min)
        if self.start_min is not None and self.end_min is not None:
            values = values.filter((pl.col.start >= self.start_min) & (pl.col.end >= self.end_min))
        elif self.start_min is not None:
            values = values.filter(pl.col.start >= self.start_min)
        elif self.end_min is not None:
            values = values.filter(pl.col.end >= self.end_min)

        result = fct.h5.Dataset(
            observations.context,
            observations.barcode,
            self.name,
            values,
            observations.path
        )

        return result