import logging
import os
import shutil
import sys
import pytest

import amethyst_facet as fct

TEMP_DIR = "tests/assets/temp"

@pytest.fixture
def cleanup_temp():
    # tests/assets/temp is covered by .gitignore's "temp/" rule, so it is never
    # committed and does not exist in a fresh clone. Create it rather than
    # requiring every contributor to mkdir it by hand.
    os.makedirs(TEMP_DIR, exist_ok=True)

    yield

    # Readers close their file when the generator finishes, so a test that
    # abandons one -- including any test whose expected exception is raised
    # mid-iteration, since pytest keeps the traceback and with it the frames --
    # leaves a handle open and cached under its path. The next test would then
    # be served that stale handle for a file it has just recreated.
    fct.h5.close_all()

    # Loop through all the items in the temp directory
    for filename in os.listdir(TEMP_DIR):
        file_path = os.path.join(TEMP_DIR, filename)
        try:
            # If it's a file or a symlink, delete it
            if os.path.isfile(file_path) or os.path.islink(file_path):
                os.unlink(file_path)
            # If it's a directory, delete it and all its contents
            elif os.path.isdir(file_path):
                shutil.rmtree(file_path)
        except Exception as e:
            # Handle potential errors, e.g., permission denied
            print(f'Failed to delete {file_path}. Reason: {e}')

def log(level):
    root = logging.getLogger()
    root.setLevel(level)