"""The recipe: contexts, the cell key, tiered read filters, output options.

A recipe is TOML, and it is the whole user-facing declaration of what an
aggregation means. Nothing here is a fixed CG/CH menu: a context is a name plus
two predicates over hit rows, so NOMe (`GCH`), a single-nucleotide context
(`CAC`) or a non-methylation measure all work the same way.

The most intricate piece is the read filter, so it gets the most care. A read
filter is a ladder of rules keyed by how many sites of a context the read
observed, because the sensible verdict depends on how much evidence there is:
one methylated CH out of two observations says almost nothing, while the same
fraction out of two hundred is a failed conversion. A single threshold on the
methylation fraction cannot express that, so the rules are a ladder:

    [read_filter.CH]
    rules = [
      { sites = "1-2", pass = true },
      { sites = "3-5", pass = "m <= 1" },
      { sites = "6+",  pass = "level < 0.4" },
    ]

The ladder compiles to one SQL `CASE`, and it is checked before anything runs:
the ranges must tile the non-negative integers exactly once, with no gap and no
overlap, so no read can fall through to an unwritten default.
"""

from __future__ import annotations

import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

# A context name becomes an HDF5 group name and part of a SQL column name, so
# it has to be safe as both. Rejecting here gives a message naming the context;
# allowing it through produces either an unreadable H5 path or a SQL binder
# error about a column the user never typed.
NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# The per-read quantities a rule's predicate may use.
RULE_FIELDS = ("m", "u", "sites", "level")

# Bare words a predicate may contain that are not column references. Anything
# else unqualified is a typo, and saying so beats letting DuckDB complain about
# a column name that does not appear in the recipe.
SQL_WORDS = frozenset("""
    and or not is null true false between in case when then else end
    coalesce nullif abs least greatest floor ceil ceiling round cast as
    integer bigint double float boolean
""".split())

# Single-quoted strings are skipped when scanning for identifiers, so a literal
# such as 'CG' inside a predicate is not mistaken for a context reference.
_TOKEN_RE = re.compile(
    r"""'(?:[^']|'')*'            # a single-quoted SQL string
      | [A-Za-z_][A-Za-z0-9_]*    # an identifier, possibly qualified below
        (?:\s*\.\s*[A-Za-z_][A-Za-z0-9_]*)?
    """,
    re.VERBOSE,
)


class RecipeError(Exception):
    """A problem in the recipe, phrased for the person who wrote it."""


# ---------------------------------------------------------------------------
# count ranges
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CountRange:
    """An inclusive range of observed site counts; `hi is None` means unbounded.

    Written as `"4"`, `"1-2"`, `"6+"`, `">5"`, `">=6"`, `"<3"` or `"<=2"`. The
    several spellings exist because the natural way to say the top rung of a
    ladder is `"6+"` for some people and `">5"` for others, and both are
    unambiguous.
    """

    lo: int
    hi: int | None

    @classmethod
    def parse(cls, text: object) -> "CountRange":
        if isinstance(text, int) and not isinstance(text, bool):
            # TOML `sites = 0` is friendlier to write than `sites = "0"`.
            if text < 0:
                raise RecipeError(f"site count cannot be negative: {text}")
            return cls(text, text)
        if not isinstance(text, str):
            raise RecipeError(
                f"a rule's `sites` must be a count or a range like \"3-5\" or \"6+\", "
                f"not {text!r}"
            )
        s = text.strip().replace(" ", "")
        try:
            if s.endswith("+"):
                return cls(int(s[:-1]), None)
            if s.startswith(">="):
                return cls(int(s[2:]), None)
            if s.startswith(">"):
                return cls(int(s[1:]) + 1, None)
            if s.startswith("<="):
                return cls(0, int(s[2:]))
            if s.startswith("<"):
                hi = int(s[1:]) - 1
                if hi < 0:
                    raise RecipeError(f"{text!r} matches no site count")
                return cls(0, hi)
            if "-" in s[1:]:  # not a leading minus, which is rejected below
                lo_s, hi_s = s.split("-", 1)
                return cls(int(lo_s), int(hi_s))
            return cls(int(s), int(s))
        except ValueError:
            raise RecipeError(
                f"cannot read {text!r} as a site count or range; write a count "
                f'("4"), a closed range ("1-2") or an open one ("6+", ">5")'
            ) from None

    def __post_init__(self) -> None:
        if self.lo < 0:
            raise RecipeError(f"site count cannot be negative: {self.lo}")
        if self.hi is not None and self.hi < self.lo:
            raise RecipeError(f"range {self.lo}-{self.hi} is empty")

    def contains(self, n: int) -> bool:
        return n >= self.lo and (self.hi is None or n <= self.hi)

    def sql(self, col: str) -> str:
        if self.hi is None:
            return f"{col} >= {self.lo}"
        if self.hi == self.lo:
            return f"{col} = {self.lo}"
        return f"{col} BETWEEN {self.lo} AND {self.hi}"

    def __str__(self) -> str:
        if self.hi is None:
            return f"{self.lo}+"
        if self.hi == self.lo:
            return str(self.lo)
        return f"{self.lo}-{self.hi}"


# ---------------------------------------------------------------------------
# contexts
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Context:
    """A named measure over hit rows: which rows are methylated, which are not.

    `c` and `t` take the Amethyst field names rather than `m`/`u`, because that
    is what they become in the H5: `c` is the methylated count at a position and
    `t` the unmethylated one. Each is either a list of alnbase query names or a
    SQL predicate over hit-row columns, for anything a list cannot say.
    """

    name: str
    c: str  # SQL predicate
    t: str  # SQL predicate
    c_src: object = None  # what the user wrote, for `explain`
    t_src: object = None

    @classmethod
    def from_toml(cls, name: str, table: dict) -> "Context":
        if not NAME_RE.match(name):
            raise RecipeError(
                f"context name {name!r} must be a word usable as an HDF5 group "
                f"and a SQL column: letters, digits and underscore, not starting "
                f"with a digit"
            )
        unknown = set(table) - {"c", "t"}
        if unknown:
            raise RecipeError(
                f"[context.{name}] has no key(s) {', '.join(sorted(unknown))}; "
                f"it takes `c` and `t`"
            )
        for key in ("c", "t"):
            if key not in table:
                raise RecipeError(f"[context.{name}] is missing `{key}`")
        return cls(
            name=name,
            c=cls._predicate(name, "c", table["c"]),
            t=cls._predicate(name, "t", table["t"]),
            c_src=table["c"],
            t_src=table["t"],
        )

    @staticmethod
    def _predicate(ctx: str, key: str, value: object) -> str:
        """A list of query names, or a SQL predicate written out."""
        if isinstance(value, str):
            return f"({value})"
        if isinstance(value, list):
            if not value:
                raise RecipeError(f"[context.{ctx}] `{key}` is an empty list")
            bad = [v for v in value if not isinstance(v, str)]
            if bad:
                raise RecipeError(
                    f"[context.{ctx}] `{key}` must hold query names as strings; "
                    f"found {bad[0]!r}"
                )
            names = ", ".join("'" + v.replace("'", "''") + "'" for v in value)
            return f"(name IN ({names}))"
        raise RecipeError(
            f"[context.{ctx}] `{key}` must be a list of query names or a SQL "
            f"predicate string, not {value!r}"
        )

    @property
    def rows(self) -> str:
        """Hit rows belonging to this context at all, methylated or not."""
        return f"({self.c} OR {self.t})"

    def col(self, field_name: str) -> str:
        return f"{self.name}_{field_name}"


# ---------------------------------------------------------------------------
# read filters
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Rule:
    """One rung of a ladder: a range of site counts and a verdict."""

    sites: CountRange
    verdict: object  # True, False, or a SQL predicate string
    implicit: bool = False  # supplied by us, not written by the user

    @property
    def always(self) -> bool:
        return isinstance(self.verdict, bool)


@dataclass
class ReadFilter:
    """A ladder of rules over one context's per-read site count."""

    context: str
    rules: list[Rule]

    @classmethod
    def from_toml(cls, context: str, table: dict) -> "ReadFilter":
        unknown = set(table) - {"rules"}
        if unknown:
            raise RecipeError(
                f"[read_filter.{context}] has no key(s) "
                f"{', '.join(sorted(unknown))}; it takes `rules`"
            )
        raw = table.get("rules")
        if not isinstance(raw, list) or not raw:
            raise RecipeError(
                f"[read_filter.{context}] needs a non-empty `rules` list, each "
                f'entry like {{ sites = "3-5", pass = "m <= 1" }}'
            )
        rules = []
        for i, entry in enumerate(raw):
            if not isinstance(entry, dict):
                raise RecipeError(
                    f"[read_filter.{context}] rule {i + 1} must be a table like "
                    f'{{ sites = "3-5", pass = "m <= 1" }}'
                )
            unknown = set(entry) - {"sites", "pass"}
            if unknown:
                raise RecipeError(
                    f"[read_filter.{context}] rule {i + 1} has no key(s) "
                    f"{', '.join(sorted(unknown))}; it takes `sites` and `pass`"
                )
            if "sites" not in entry or "pass" not in entry:
                raise RecipeError(
                    f"[read_filter.{context}] rule {i + 1} needs both `sites` "
                    f"and `pass`"
                )
            verdict = entry["pass"]
            if not isinstance(verdict, (bool, str)):
                raise RecipeError(
                    f"[read_filter.{context}] rule {i + 1}: `pass` must be true, "
                    f"false, or a predicate string, not {verdict!r}"
                )
            if isinstance(verdict, str) and not verdict.strip():
                raise RecipeError(
                    f"[read_filter.{context}] rule {i + 1}: `pass` is an empty "
                    f"string; write `true` if every read in this range passes"
                )
            rules.append(Rule(CountRange.parse(entry["sites"]), verdict))
        return cls(context=context, rules=rules)

    # -- validation ---------------------------------------------------------

    def complete(self) -> "ReadFilter":
        """Fill in the zero-site rung if the user left it out, then check the ladder.

        A read with no observations in the filter's context carries no evidence
        either way, so the default is to keep it. That is a real choice, not a
        no-op -- premethyst discards exactly these reads -- so it is made
        explicit as a rule, reported by `explain`, and counted at run time like
        any other rung.
        """
        rules = list(self.rules)
        if not any(r.sites.contains(0) for r in rules):
            rules.insert(0, Rule(CountRange(0, 0), True, implicit=True))
        out = ReadFilter(self.context, rules)
        out._check_tiling()
        return out

    def _check_tiling(self) -> None:
        """Every site count must match exactly one rule.

        Checked rather than papered over with a fallback verdict: a gap means the
        recipe does not say what to do with some reads, and picking for the user
        would hide that. Overlaps are refused for the same reason -- with
        first-match-wins a later overlapping rung is silently dead code.
        """
        ordered = sorted(self.rules, key=lambda r: (r.sites.lo, r.sites.hi is not None))
        if ordered[0].sites.lo != 0:
            raise RecipeError(
                f"[read_filter.{self.context}] no rule covers reads with "
                f"{ordered[0].sites.lo - 1} site(s); the ladder must start at 0"
            )
        reach = -1  # highest count covered so far
        open_ended = None
        for rule in ordered:
            if open_ended is not None:
                raise RecipeError(
                    f"[read_filter.{self.context}] rule `{rule.sites}` comes "
                    f"after the open-ended rule `{open_ended}`, which already "
                    f"covers every count from {open_ended.lo} up"
                )
            if rule.sites.lo <= reach:
                raise RecipeError(
                    f"[read_filter.{self.context}] rule `{rule.sites}` overlaps "
                    f"an earlier rule at {rule.sites.lo} site(s); ranges must not "
                    f"overlap, because the first matching rule is the one that "
                    f"applies and the rest would be dead"
                )
            if rule.sites.lo > reach + 1:
                missing = (
                    f"{reach + 1}"
                    if rule.sites.lo == reach + 2
                    else f"{reach + 1}-{rule.sites.lo - 1}"
                )
                raise RecipeError(
                    f"[read_filter.{self.context}] no rule covers reads with "
                    f"{missing} site(s)"
                )
            if rule.sites.hi is None:
                open_ended = rule.sites
            else:
                reach = rule.sites.hi
        if open_ended is None:
            raise RecipeError(
                f"[read_filter.{self.context}] no rule covers reads with more "
                f'than {reach} site(s); end the ladder with an open range like '
                f'"{reach + 1}+"'
            )
        self.rules = ordered

    # -- compilation --------------------------------------------------------

    def verdict_sql(self, contexts: dict[str, Context]) -> str:
        """The ladder as one CASE over the per-read columns.

        Three-valued on purpose. TRUE keeps the read and FALSE drops it, and a
        predicate that evaluates to NULL leaves the read unclassified rather than
        guessing: unclassified reads are skipped and counted, the same way
        alnbase treats a record its strand rule cannot name, so an incomplete
        declaration shows up as a number instead of a silent decision.
        """
        ctx = contexts[self.context]
        col = _field_sql(ctx, "sites")
        arms = []
        for rule in self.rules:
            if rule.verdict is True:
                then = "TRUE"
            elif rule.verdict is False:
                then = "FALSE"
            else:
                then = rewrite_predicate(rule.verdict, self.context, contexts,
                                         where=f"[read_filter.{self.context}] "
                                               f'rule `{rule.sites}`')
            arms.append(f"    WHEN {rule.sites.sql(col)} THEN {then}")
        # No ELSE: the tiling check guarantees one arm matches every count, and
        # leaving it out means a bug in that check surfaces as a NULL verdict
        # counted as unclassified rather than as a wrong verdict applied quietly.
        return "CASE\n" + "\n".join(arms) + "\n  END"

    def tier_sql(self, contexts: dict[str, Context]) -> str:
        """A label per rung, so run-time counts can be reported per rung."""
        col = _field_sql(contexts[self.context], "sites")
        arms = [
            f"    WHEN {rule.sites.sql(col)} THEN '{rule.sites}'"
            for rule in self.rules
        ]
        return "CASE\n" + "\n".join(arms) + "\n  END"

    def check_level_defined(self, contexts: dict[str, Context]) -> None:
        """Refuse a rung that asks for a methylation level it cannot have.

        `level` is `m / sites`, which is undefined for a read with no sites. A
        rung covering 0 whose predicate uses `level` would leave every such read
        unclassified -- almost certainly not what was meant, and the fix is one
        line, so it is worth saying rather than counting.
        """
        for rule in self.rules:
            if rule.always or not rule.sites.contains(0):
                continue
            used = referenced_fields(str(rule.verdict), self.context, contexts)
            if (self.context, "level") in used:
                raise RecipeError(
                    f"[read_filter.{self.context}] rule `{rule.sites}` covers "
                    f"reads with no {self.context} sites but tests `level`, "
                    f"which is undefined for them. Give zero its own rule, for "
                    f'example {{ sites = "0", pass = true }}'
                )


# ---------------------------------------------------------------------------
# predicate rewriting
# ---------------------------------------------------------------------------


def _scan(text: str):
    """Yield (identifier, qualifier, span) for each identifier outside a string."""
    for match in _TOKEN_RE.finditer(text):
        token = match.group(0)
        if token.startswith("'"):
            continue
        if "." in token:
            qual, name = (p.strip() for p in token.split(".", 1))
            yield name, qual, match.span()
        else:
            yield token, None, match.span()


def referenced_fields(
    predicate: str, default_ctx: str, contexts: dict[str, Context]
) -> set[tuple[str, str]]:
    """The (context, field) pairs a predicate reads."""
    out = set()
    for name, qual, _ in _scan(predicate):
        if qual is None:
            if name in RULE_FIELDS:
                out.add((default_ctx, name))
        elif qual in contexts and name in RULE_FIELDS:
            out.add((qual, name))
    return out


def rewrite_predicate(
    predicate: str,
    default_ctx: str,
    contexts: dict[str, Context],
    where: str = "predicate",
) -> str:
    """Turn `m <= 1` into `(CH_m <= 1)`, and `CG.sites > 0` into `(CG_sites > 0)`.

    Unqualified fields belong to the filter's own context; a qualified name lets
    one context's rule look at another's counts. Every other bare word is
    rejected, because a typo that reaches DuckDB comes back as a complaint about
    a column the user never wrote.
    """
    pieces: list[str] = []
    last = 0
    for name, qual, (start, end) in _scan(predicate):
        lowered = name.lower()
        if qual is None:
            if name in RULE_FIELDS:
                replacement = _field_sql(contexts[default_ctx], name)
            elif lowered in SQL_WORDS:
                continue
            else:
                raise RecipeError(
                    f"{where}: `{name}` is not something a rule can test. "
                    f"Available: {', '.join(RULE_FIELDS)}, or another context's "
                    f"count as `CONTEXT.field` "
                    f"(contexts: {', '.join(sorted(contexts))})"
                )
        else:
            if qual not in contexts:
                raise RecipeError(
                    f"{where}: `{qual}.{name}` names context {qual!r}, which the "
                    f"recipe does not define (has: {', '.join(sorted(contexts))})"
                )
            if name not in RULE_FIELDS:
                raise RecipeError(
                    f"{where}: `{qual}.{name}` -- {name!r} is not a per-read "
                    f"field. Available: {', '.join(RULE_FIELDS)}"
                )
            replacement = _field_sql(contexts[qual], name)
        pieces.append(predicate[last:start])
        pieces.append(replacement)
        last = end
    pieces.append(predicate[last:])
    return "(" + "".join(pieces) + ")"


def _field_sql(ctx: Context, field_name: str) -> str:
    """The SQL for one per-read field.

    Only `m` and `u` are real columns. `sites` and `level` are derived from them
    here and nowhere else, so the ladder's range tests and its predicates cannot
    drift apart -- an earlier version referenced a `<ctx>_sites` column that the
    aggregation never materialises, which DuckDB caught only at run time.
    """
    if field_name == "sites":
        # Sites and calls coincide: mates are collapsed per fragment before
        # counting, so one position contributes one call.
        return f"({ctx.col('m')} + {ctx.col('u')})"
    if field_name == "level":
        # NULL rather than 0 when there is nothing to divide by: a read with no
        # observations has no level, and calling it 0% would assert full
        # conversion on no evidence.
        return f"({ctx.col('m')} * 1.0 / nullif({_field_sql(ctx, 'sites')}, 0))"
    return ctx.col({"m": "m", "u": "u"}[field_name])


# ---------------------------------------------------------------------------
# the recipe
# ---------------------------------------------------------------------------


@dataclass
class Recipe:
    contexts: dict[str, Context]
    barcode: str
    read_filters: dict[str, ReadFilter] = field(default_factory=dict)
    h5_contexts: tuple[str, ...] = ()
    min_reads: int = 0
    hits: str | None = None
    # A reference FASTA to verify the coordinates against. Not part of what the
    # aggregation means, but it belongs beside the hits it describes: the same
    # recipe is usually run again on the same reference.
    reference: str | None = None
    # Which of this recipe's contexts fill premethyst's two fixed context column
    # pairs in cellInfo. Contexts declared here are arbitrary, but cellInfo's
    # columns are positional and Amethyst names them by position, so the mapping
    # cannot be read off the names. Defaults to the contexts literally called CG
    # and CH when they exist; None leaves those columns at zero.
    cellinfo_cg: str | None = None
    cellinfo_ch: str | None = None

    @classmethod
    def load(cls, path: str | Path) -> "Recipe":
        text = Path(path).read_bytes()
        try:
            doc = tomllib.loads(text.decode("utf-8"))
        except tomllib.TOMLDecodeError as exc:
            raise RecipeError(f"{path}: {exc}") from None
        return cls.from_dict(doc, source=str(path))

    @classmethod
    def from_dict(cls, doc: dict, source: str = "recipe") -> "Recipe":
        unknown = set(doc) - {"input", "context", "cell", "read_filter", "output"}
        if unknown:
            raise RecipeError(
                f"{source}: unknown section(s) {', '.join(sorted(unknown))}; "
                f"expected input, context, cell, read_filter, output"
            )
        ctx_tables = doc.get("context") or {}
        if not ctx_tables:
            raise RecipeError(
                f"{source}: no contexts. Declare at least one, for example\n"
                f'  [context.CG]\n  c = ["CG"]\n  t = ["TG"]'
            )
        contexts = {
            name: Context.from_toml(name, table)
            for name, table in ctx_tables.items()
        }

        cell = doc.get("cell") or {}
        unknown = set(cell) - {"barcode"}
        if unknown:
            raise RecipeError(
                f"{source}: [cell] has no key(s) {', '.join(sorted(unknown))}; "
                f"it takes `barcode`"
            )
        barcode = cell.get("barcode")
        if not isinstance(barcode, str) or not barcode.strip():
            raise RecipeError(
                f'{source}: [cell] needs `barcode`, a format string over parquet '
                f'columns such as "{{XB}}" or "{{RG}}.{{CB}}"'
            )

        filters = {}
        for name, table in (doc.get("read_filter") or {}).items():
            if name not in contexts:
                raise RecipeError(
                    f"{source}: [read_filter.{name}] filters on context {name!r}, "
                    f"which is not defined (has: {', '.join(sorted(contexts))})"
                )
            rf = ReadFilter.from_toml(name, table).complete()
            rf.check_level_defined(contexts)
            # Compile now, so a bad predicate is reported by `explain` and before
            # a long run rather than by DuckDB in the middle of one.
            rf.verdict_sql(contexts)
            filters[name] = rf

        out = doc.get("output") or {}
        unknown = set(out) - {"h5_contexts", "min_reads", "cellinfo_cg", "cellinfo_ch"}
        if unknown:
            raise RecipeError(
                f"{source}: [output] has no key(s) {', '.join(sorted(unknown))}; "
                f"it takes h5_contexts, min_reads, cellinfo_cg and cellinfo_ch"
            )
        h5_contexts = out.get("h5_contexts", list(contexts))
        if isinstance(h5_contexts, str):
            h5_contexts = [h5_contexts]
        if not isinstance(h5_contexts, list) or not h5_contexts:
            raise RecipeError(
                f"{source}: [output] h5_contexts must be a non-empty list of "
                f"context names"
            )
        for name in h5_contexts:
            if name not in contexts:
                raise RecipeError(
                    f"{source}: [output] h5_contexts names {name!r}, which is not "
                    f"a defined context (has: {', '.join(sorted(contexts))})"
                )
        min_reads = out.get("min_reads", 0)
        if not isinstance(min_reads, int) or isinstance(min_reads, bool) or min_reads < 0:
            raise RecipeError(
                f"{source}: [output] min_reads must be a non-negative whole "
                f"number, not {min_reads!r}"
            )

        def cellinfo_context(key: str, default: str) -> str | None:
            name = out.get(key, default if default in contexts else None)
            if name is None:
                return None
            if name not in contexts:
                raise RecipeError(
                    f"{source}: [output] {key} names {name!r}, which is not a "
                    f"defined context (has: {', '.join(sorted(contexts))})"
                )
            return name

        cellinfo_cg = cellinfo_context("cellinfo_cg", "CG")
        cellinfo_ch = cellinfo_context("cellinfo_ch", "CH")

        inp = doc.get("input") or {}
        unknown = set(inp) - {"hits", "reference"}
        if unknown:
            raise RecipeError(
                f"{source}: [input] has no key(s) {', '.join(sorted(unknown))}; "
                f"it takes `hits` and `reference`"
            )

        return cls(
            contexts=contexts,
            barcode=barcode,
            read_filters=filters,
            h5_contexts=tuple(h5_contexts),
            min_reads=min_reads,
            hits=inp.get("hits"),
            reference=inp.get("reference"),
            cellinfo_cg=cellinfo_cg,
            cellinfo_ch=cellinfo_ch,
        )

    # -- reporting ----------------------------------------------------------

    def explain(self) -> str:
        """What the recipe means, in the order the run will apply it."""
        lines = ["contexts:"]
        for ctx in self.contexts.values():
            mark = " -> h5" if ctx.name in self.h5_contexts else ""
            lines.append(f"  {ctx.name}{mark}")
            lines.append(f"    methylated (c): {ctx.c}")
            lines.append(f"    converted  (t): {ctx.t}")
        lines.append(f"cell barcode: {self.barcode}")
        if self.read_filters:
            lines.append("read filters (a read must pass every one):")
            for rf in self.read_filters.values():
                lines.append(f"  on {rf.context} sites:")
                for rule in rf.rules:
                    if rule.verdict is True:
                        verdict = "pass"
                    elif rule.verdict is False:
                        verdict = "drop"
                    else:
                        verdict = f"pass if {rule.verdict}"
                    note = "   (implicit: reads with no evidence are kept)" if rule.implicit else ""
                    lines.append(f"    {str(rule.sites):>6} sites: {verdict}{note}")
        else:
            lines.append("read filters: none, every read contributes")
        lines.append(
            f"h5 cell filter: barcodes with at least {self.min_reads} passing "
            f"read(s) are written"
            if self.min_reads
            else "h5 cell filter: none"
        )
        lines.append("cellInfo: every barcode, filtered or not")
        if self.reference:
            lines.append(f"reference for the coordinate check: {self.reference}")
        return "\n".join(lines)
