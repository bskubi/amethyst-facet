from pathlib import Path
import tomllib

import click
from importlib.metadata import version as package_version, PackageNotFoundError
from loguru import logger

def source_version() -> str | None:
    """Version declared in pyproject.toml, when running from a source checkout.

    importlib.metadata reports the version recorded in the .dist-info at install
    time, so an editable install keeps reporting the version it was installed at
    however far the source has moved on, and an uninstalled checkout reports
    nothing at all. facet's version is how a result gets attributed to a build,
    so a stale number is worse than an absent one.
    """
    pyproject = Path(__file__).resolve().parents[3] / "pyproject.toml"
    if not pyproject.is_file():
        return None
    try:
        with pyproject.open("rb") as file:
            return tomllib.load(file).get("tool", {}).get("poetry", {}).get("version")
    except Exception as e:
        logger.debug(f"Could not read a version from {pyproject}: {e}")
        return None

@logger.catch(reraise=True)
def get_version():
    try:
        installed = package_version("amethyst-facet")
    except PackageNotFoundError:
        installed = None
    declared = source_version()

    if installed and declared and installed != declared:
        logger.warning(
            "Installed amethyst-facet reports version {}, but the source tree it runs from "
            "declares {}. Reinstall (pip install -e .) so the reported version matches the code.",
            installed, declared
        )
        return declared
    return installed or declared or "unknown"

@click.command
def version():
    """
    Print version and exit
    """
    print(get_version())
