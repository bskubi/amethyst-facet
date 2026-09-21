import os
import sys
from loguru import logger
from rich.logging import RichHandler
import shlex

# 1. Clear default handler
logger.remove()

# 2. Add the "Cluster File" Sink (Clean, detailed, extensive history)
# The path is configurable, and a sink that cannot be created is skipped with a
# warning rather than aborting: this runs at import time, so an unwritable
# working directory would otherwise stop the CLI before it parsed a command.
# FACET_LOG_LEVEL sets its verbosity; DEBUG emits a line per dataset and per
# window stride, which for a run over thousands of cells is millions of lines.
log_file = os.environ.get("FACET_LOG_FILE", "amethyst_facet.log")
log_level = os.environ.get("FACET_LOG_LEVEL", "INFO").upper()
log_file_failure = None
if log_file.lower() not in ("", "none", "off"):
    try:
        logger.add(
            log_file,
            rotation="100 MB",
            retention=5,
            level=log_level,
            backtrace=True,  # Extend stack up
            diagnose=True,   # Show variables (cautious)
            format="{time} {level} {message}"
        )
    except Exception as e:
        log_file_failure = e

# 3. Add the "User Terminal" Sink (Visual, pretty)
# We only add this if we are in an interactive terminal
if sys.stderr.isatty():
    logger.add(
        RichHandler(rich_tracebacks=True, tracebacks_show_locals=True), 
        format="{message}", 
        level=log_level
    )
else:
    # Fallback for non-interactive stderr (e.g., SLURM .err files)
    logger.add(sys.stderr, format="{time} {level} {message}", level=log_level)

if log_file_failure is not None:
    logger.warning(
        "Could not open log file '{}' ({}), so this run is logged to stderr only. "
        "Set FACET_LOG_FILE to a writable path, or FACET_LOG_FILE=none to disable it.",
        log_file, log_file_failure
    )

full_cmd = [sys.executable] + sys.argv
command_str = shlex.join(full_cmd)
logger.info(f"Command invocation: {command_str}")
logger.info("When raising a Github issue or reporting an error, please include the complete error message and the contents of amethyst_facet.log.")