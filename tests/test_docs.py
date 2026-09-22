"""The documentation figures are generated; this checks they have not gone stale.

docs/figures/generated.js is produced by docs/figures/build.py and committed, so
the pages work from a file:// path with nothing installed. That convenience is
also the risk: a renamed command or a new option changes the code and leaves the
documentation describing a program that no longer exists. Deleting the command
that used to aggregate alnbase hit tables is exactly the kind of change that
would have done it.

Rather than re-run the whole generator here, compare the command surface it
recorded against the live click commands. If this fails, run:

    python docs/figures/build.py
"""

import json
import re
from pathlib import Path

import click
import pytest

from amethyst_facet.cli.commands.facet import facet

GENERATED = Path(__file__).resolve().parents[1] / "docs" / "figures" / "generated.js"


def generated() -> dict:
    if not GENERATED.is_file():
        pytest.skip(f"{GENERATED} has not been built")
    text = GENERATED.read_text()
    return json.loads(text[text.index("{"): text.rindex(";")])


def live_surface() -> dict:
    surface = {}
    for name, command in facet.commands.items():
        surface[name] = sorted(
            flag
            for param in command.params
            if isinstance(param, click.Option) and param.name != "help"
            for flag in param.opts
            if flag.startswith("-")
        )
    return surface


def test_the_documented_commands_are_the_commands_that_exist():
    documented = {c["name"] for c in generated()["commands"]}
    assert documented == set(live_surface())


def test_the_documented_options_are_the_options_that_exist():
    live = live_surface()
    documented = {
        c["name"]: sorted(flag for option in c["options"] for flag in option["flags"])
        for c in generated()["commands"]
    }
    assert documented == live


def test_every_page_links_only_to_pages_that_exist():
    docs = GENERATED.parent.parent
    pages = {path.name for path in docs.glob("*.html")}
    assert pages, "no documentation pages found"
    for page in docs.glob("*.html"):
        for href in re.findall(r'href="([^"#:]+\.html)"', page.read_text()):
            assert href in pages, f"{page.name} links to missing {href}"
