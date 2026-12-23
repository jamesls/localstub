"""Run every documentation example so the guide's code can't go stale."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

EXAMPLES_DIR = Path(__file__).parents[2] / "docs" / "examples"
EXAMPLE_FILES = sorted(EXAMPLES_DIR.glob("*.py"))
TIMEOUT_SECONDS = 60


def test_examples_directory_has_examples() -> None:
    # Guards against a moved directory silently parametrizing zero cases.
    assert EXAMPLE_FILES


@pytest.mark.parametrize(
    "example", EXAMPLE_FILES, ids=[path.name for path in EXAMPLE_FILES]
)
def test_example_runs_successfully(example: Path) -> None:
    result = subprocess.run(
        [sys.executable, str(example)],
        capture_output=True,
        text=True,
        timeout=TIMEOUT_SECONDS,
        cwd=example.parent,
        check=False,
    )
    assert result.returncode == 0, (
        f"{example.name} exited with {result.returncode}\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )
