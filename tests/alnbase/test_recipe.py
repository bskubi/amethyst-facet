"""Tests for the recipe: contexts, tiered read filters, predicate rewriting.

The ladder tests do not stop at the generated SQL string. A `CASE` that reads
correctly can still be wrong, so the ladder is executed in DuckDB against a
table of per-read counts and the verdicts are compared with what the ladder is
supposed to mean.
"""

import duckdb
import pytest

from amethyst_facet.alnbase.recipe import (
    Context,
    CountRange,
    ReadFilter,
    Recipe,
    RecipeError,
    rewrite_predicate,
)

# The ladder from the brief: everything passes on 1-2 CH sites; 3-5 sites allow
# one methylated call; above 5, the methylation fraction has to stay under 40%.
LADDER = """
[context.CG]
c = ["CG"]
t = ["TG"]

[context.CH]
c = ["CHG", "CHH"]
t = ["THG", "THH"]

[cell]
barcode = "{XB}"

[read_filter.CH]
rules = [
  { sites = "1-2", pass = true },
  { sites = "3-5", pass = "m <= 1" },
  { sites = "6+",  pass = "level < 0.4" },
]

[output]
h5_contexts = ["CG"]
min_reads = 100
"""


def load(text):
    import tomllib

    return Recipe.from_dict(tomllib.loads(text))


# ---------------------------------------------------------------------------
# count ranges
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "text,lo,hi",
    [
        ("0", 0, 0),
        (4, 4, 4),
        ("1-2", 1, 2),
        ("3 - 5", 3, 5),
        ("6+", 6, None),
        (">5", 6, None),
        (">=6", 6, None),
        ("<3", 0, 2),
        ("<=2", 0, 2),
    ],
)
def test_range_spellings(text, lo, hi):
    r = CountRange.parse(text)
    assert (r.lo, r.hi) == (lo, hi)


@pytest.mark.parametrize("text", ["", "abc", "1-", "-2", "3-1", "<0", "1.5", None])
def test_bad_ranges_are_refused(text):
    with pytest.raises(RecipeError):
        CountRange.parse(text)


def test_range_sql_forms():
    assert CountRange(4, 4).sql("n") == "n = 4"
    assert CountRange(1, 2).sql("n") == "n BETWEEN 1 AND 2"
    assert CountRange(6, None).sql("n") == "n >= 6"


# ---------------------------------------------------------------------------
# the ladder, executed
# ---------------------------------------------------------------------------


def verdicts(recipe, rows):
    """Run the CH ladder over (m, u) pairs, returning DuckDB's verdicts."""
    rf = recipe.read_filters["CH"]
    sql = rf.verdict_sql(recipe.contexts)
    tier = rf.tier_sql(recipe.contexts)
    con = duckdb.connect()
    con.execute("CREATE TABLE reads(CH_m BIGINT, CH_u BIGINT)")
    con.executemany("INSERT INTO reads VALUES (?, ?)", rows)
    return con.execute(
        f"SELECT CH_m, CH_u, {tier} AS tier, {sql} AS keep FROM reads"
    ).fetchall()


def test_ladder_matches_the_intent():
    recipe = load(LADDER)
    got = verdicts(
        recipe,
        [
            (0, 0),  # no evidence          -> implicit rung, kept
            (0, 1),  # 1 site, unmethylated -> 1-2 rung, kept
            (2, 0),  # 2 sites, both mC     -> 1-2 rung, kept even at 100%
            (1, 2),  # 3 sites, one mC      -> 3-5 rung, kept
            (2, 1),  # 3 sites, two mC      -> 3-5 rung, dropped
            (1, 4),  # 5 sites, one mC      -> 3-5 rung, kept
            (2, 8),  # 10 sites, 20%        -> 6+ rung, kept
            (4, 6),  # 10 sites, 40%        -> 6+ rung, dropped (strictly <0.4)
            (5, 5),  # 10 sites, 50%        -> 6+ rung, dropped
        ],
    )
    assert got == [
        (0, 0, "0", True),
        (0, 1, "1-2", True),
        (2, 0, "1-2", True),
        (1, 2, "3-5", True),
        (2, 1, "3-5", False),
        (1, 4, "3-5", True),
        (2, 8, "6+", True),
        (4, 6, "6+", False),
        (5, 5, "6+", False),
    ]


def test_no_read_is_left_unclassified():
    """Every count from 0 to well past the top rung gets a real verdict.

    A NULL here would mean the ladder has a hole the tiling check missed, and
    such a read would be skipped rather than kept or dropped.
    """
    recipe = load(LADDER)
    rows = [(0, n) for n in range(0, 40)] + [(n, 0) for n in range(0, 40)]
    for m, u, tier, keep in verdicts(recipe, rows):
        assert keep is not None, f"m={m} u={u} fell through the ladder"
        assert tier is not None


def test_level_is_a_fraction_of_sites_not_of_calls():
    """`sites` is m + u, so `level` is the methylated fraction of observations."""
    recipe = load(LADDER)
    sql = rewrite_predicate("level", "CH", recipe.contexts)
    con = duckdb.connect()
    got = con.execute(
        f"SELECT {sql} FROM (SELECT 3::BIGINT AS CH_m, 9::BIGINT AS CH_u)"
    ).fetchone()[0]
    assert got == pytest.approx(0.25)


def test_level_of_a_read_with_no_sites_is_null_not_zero():
    """Undefined, not 0%: calling it fully converted would assert evidence."""
    recipe = load(LADDER)
    sql = rewrite_predicate("level", "CH", recipe.contexts)
    con = duckdb.connect()
    got = con.execute(
        f"SELECT {sql} FROM (SELECT 0::BIGINT AS CH_m, 0::BIGINT AS CH_u)"
    ).fetchone()[0]
    assert got is None


# ---------------------------------------------------------------------------
# ladder validation
# ---------------------------------------------------------------------------


def ladder(rules, context="CH"):
    return ReadFilter.from_toml(context, {"rules": rules}).complete()


def test_zero_rung_is_added_when_absent_and_marked_implicit():
    rf = ladder([{"sites": "1+", "pass": True}])
    assert str(rf.rules[0].sites) == "0"
    assert rf.rules[0].implicit is True
    assert rf.rules[0].verdict is True


def test_an_explicit_zero_rung_wins():
    rf = ladder([{"sites": "0", "pass": False}, {"sites": "1+", "pass": True}])
    assert rf.rules[0].verdict is False
    assert rf.rules[0].implicit is False


def test_a_gap_is_refused_and_named():
    with pytest.raises(RecipeError, match=r"no rule covers reads with 3-5 site"):
        ladder([{"sites": "1-2", "pass": True}, {"sites": "6+", "pass": True}])


def test_a_single_missing_count_is_named_in_the_singular():
    with pytest.raises(RecipeError, match=r"no rule covers reads with 3 site"):
        ladder([{"sites": "1-2", "pass": True}, {"sites": "4+", "pass": True}])


def test_an_overlap_is_refused():
    with pytest.raises(RecipeError, match="overlaps"):
        ladder([{"sites": "1-5", "pass": True}, {"sites": "3+", "pass": True}])


def test_the_ladder_must_be_open_ended():
    with pytest.raises(RecipeError, match=r"more than 5 site"):
        ladder([{"sites": "1-5", "pass": True}])


def test_nothing_may_follow_an_open_rung():
    with pytest.raises(RecipeError, match="after the open-ended rule"):
        ladder([{"sites": "1+", "pass": True}, {"sites": "20-30", "pass": False}])


def test_rules_out_of_order_are_accepted_and_sorted():
    rf = ladder(
        [
            {"sites": "6+", "pass": "level < 0.4"},
            {"sites": "1-2", "pass": True},
            {"sites": "3-5", "pass": "m <= 1"},
        ]
    )
    assert [str(r.sites) for r in rf.rules] == ["0", "1-2", "3-5", "6+"]


def test_level_on_a_rung_that_includes_zero_is_refused():
    text = LADDER.replace(
        '{ sites = "1-2", pass = true },', '{ sites = "0-2", pass = "level < 0.5" },'
    )
    with pytest.raises(RecipeError, match="undefined for them"):
        load(text)


@pytest.mark.parametrize(
    "rules,message",
    [
        ([], "non-empty"),
        (["1-2"], "must be a table"),
        ([{"sites": "1+"}], "needs both"),
        ([{"pass": True}], "needs both"),
        ([{"sites": "1+", "pass": 3}], "must be true, false, or a predicate"),
        ([{"sites": "1+", "pass": "  "}], "empty string"),
        ([{"sites": "1+", "pass": True, "extra": 1}], "no key"),
    ],
)
def test_malformed_rules_are_refused(rules, message):
    with pytest.raises(RecipeError, match=message):
        ReadFilter.from_toml("CH", {"rules": rules})


# ---------------------------------------------------------------------------
# predicate rewriting
# ---------------------------------------------------------------------------


def ctxs():
    return {
        "CG": Context.from_toml("CG", {"c": ["CG"], "t": ["TG"]}),
        "CH": Context.from_toml("CH", {"c": ["CHG"], "t": ["THG"]}),
    }


def test_unqualified_fields_belong_to_the_filters_own_context():
    got = rewrite_predicate("m <= 1 AND u > 0", "CH", ctxs())
    assert got == "(CH_m <= 1 AND CH_u > 0)"


def test_another_context_can_be_referenced_explicitly():
    got = rewrite_predicate("level < 0.4 AND CG.sites > 0", "CH", ctxs())
    assert got == "((CH_m * 1.0 / nullif((CH_m + CH_u), 0)) < 0.4 AND (CG_m + CG_u) > 0)"


def test_a_typo_is_refused_rather_than_handed_to_duckdb():
    with pytest.raises(RecipeError, match="`mCH` is not something a rule can test"):
        rewrite_predicate("mCH <= 1", "CH", ctxs())


def test_an_unknown_context_is_named():
    with pytest.raises(RecipeError, match="which the recipe does not define"):
        rewrite_predicate("GCH.m > 0", "CH", ctxs())


def test_an_unknown_qualified_field_is_named():
    with pytest.raises(RecipeError, match="not a per-read field"):
        rewrite_predicate("CG.depth > 0", "CH", ctxs())


def test_sql_keywords_pass_through():
    got = rewrite_predicate("NOT (m IS NULL) AND m BETWEEN 0 AND 2", "CH", ctxs())
    assert got == "(NOT (CH_m IS NULL) AND CH_m BETWEEN 0 AND 2)"


def test_string_literals_are_not_scanned_for_identifiers():
    """A quoted `m` is data, not a column, and must survive untouched."""
    got = rewrite_predicate("m > 0 AND 'm' <> 'level'", "CH", ctxs())
    assert got == "(CH_m > 0 AND 'm' <> 'level')"


def test_rewritten_predicates_run():
    con = duckdb.connect()
    sql = rewrite_predicate("level >= 0.5 AND CG.m > 0", "CH", ctxs())
    got = con.execute(
        f"SELECT {sql} FROM (SELECT 5::BIGINT AS CH_m, 5::BIGINT AS CH_u, "
        f"2::BIGINT AS CG_m, 0::BIGINT AS CG_u)"
    ).fetchone()[0]
    assert got is True


# ---------------------------------------------------------------------------
# contexts and the rest of the recipe
# ---------------------------------------------------------------------------


def test_a_name_list_becomes_an_in_predicate():
    ctx = Context.from_toml("CH", {"c": ["CHG", "CHH"], "t": ["THG", "THH"]})
    assert ctx.c == "(name IN ('CHG', 'CHH'))"
    assert ctx.rows == "((name IN ('CHG', 'CHH')) OR (name IN ('THG', 'THH')))"


def test_a_sql_predicate_is_accepted_for_anything_a_list_cannot_say():
    ctx = Context.from_toml(
        "CG", {"c": "name = 'CG' AND read_base = 'C'", "t": "name = 'CG' AND read_base = 'T'"}
    )
    assert ctx.c == "(name = 'CG' AND read_base = 'C')"


def test_query_names_with_quotes_are_escaped():
    ctx = Context.from_toml("X", {"c": ["it's"], "t": ["t"]})
    assert ctx.c == "(name IN ('it''s'))"
    duckdb.connect().execute(f"SELECT {ctx.c} FROM (SELECT 'x' AS name)")


@pytest.mark.parametrize("name", ["9CG", "CG/CH", "C H", "", "CG-CH"])
def test_context_names_must_be_safe_as_h5_groups_and_columns(name):
    with pytest.raises(RecipeError, match="must be a word"):
        Context.from_toml(name, {"c": ["a"], "t": ["b"]})


def test_nothing_privileges_cg_and_ch():
    """A NOMe context behaves exactly like CG, including in a read filter."""
    recipe = load(
        """
        [context.GCH]
        c = ["GCH_C"]
        t = ["GCH_T"]
        [cell]
        barcode = "{CB}"
        [read_filter.GCH]
        rules = [{ sites = "1+", pass = "level < 0.9" }]
        [output]
        h5_contexts = ["GCH"]
        """
    )
    assert recipe.h5_contexts == ("GCH",)
    assert "GCH_m" in recipe.read_filters["GCH"].verdict_sql(recipe.contexts)


def test_the_full_ladder_recipe_loads_and_explains():
    recipe = load(LADDER)
    assert recipe.barcode == "{XB}"
    assert recipe.min_reads == 100
    assert recipe.h5_contexts == ("CG",)
    text = recipe.explain()
    assert "3-5 sites: pass if m <= 1" in text
    assert "implicit" in text
    assert "at least 100 passing read(s)" in text
    assert "cellInfo: every barcode" in text


@pytest.mark.parametrize(
    "text,message",
    [
        ('[cell]\nbarcode = "{CB}"', "no contexts"),
        ('[context.CG]\nc = ["CG"]\nt = ["TG"]', "needs `barcode`"),
        ('[context.CG]\nc = ["CG"]\n[cell]\nbarcode = "{CB}"', "missing `t`"),
        ('[context.CG]\nc = ["CG"]\nt = []\n[cell]\nbarcode = "{CB}"', "empty list"),
        ('[context.CG]\nc = ["CG"]\nt = ["TG"]\nd = 1\n[cell]\nbarcode = "{CB}"', "no key"),
        ('[context.CG]\nc = ["CG"]\nt = ["TG"]\n[cell]\nbarcode = "{CB}"\n'
         '[read_filter.CH]\nrules = [{sites="0+", pass=true}]', "not defined"),
        ('[context.CG]\nc = ["CG"]\nt = ["TG"]\n[cell]\nbarcode = "{CB}"\n'
         '[output]\nh5_contexts = ["CH"]', "not a defined context"),
        ('[context.CG]\nc = ["CG"]\nt = ["TG"]\n[cell]\nbarcode = "{CB}"\n'
         "[output]\nmin_reads = -1", "non-negative"),
        ('[context.CG]\nc = ["CG"]\nt = ["TG"]\n[cell]\nbarcode = "{CB}"\n[nope]\nx = 1',
         "unknown section"),
    ],
)
def test_recipe_errors_name_what_is_wrong(text, message):
    with pytest.raises(RecipeError, match=message):
        load(text)


def test_min_reads_defaults_to_writing_every_cell():
    recipe = load('[context.CG]\nc = ["CG"]\nt = ["TG"]\n[cell]\nbarcode = "{CB}"')
    assert recipe.min_reads == 0
    assert recipe.h5_contexts == ("CG",)
    assert "h5 cell filter: none" in recipe.explain()
