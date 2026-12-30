"""`retention.tombstoneDays`, the tombstone sweep's window (stage AP8,
ADR-1719, ADR-1721).

The R-b class: schema `required`, NO key in `values.yaml`, and the estate
sets it. `chart/ci/values.yaml` states 30, so every offline render in this
repository renders a window.

The Rust half (`tests/chart_retention.rs`) reads the files; this half renders,
because CI's `cargo test` job has no helm and the `precommit` job does.
Assertions name the key, never helm's own sentence, which differs across helm
releases (see `test_values_schema.py`).
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

CHART = Path(__file__).resolve().parents[2] / "chart"
CI_VALUES = CHART / "ci" / "values.yaml"
VARIABLE = "RETENTION_TOMBSTONE_DAYS"


def render(*arguments: str, values: Path = CI_VALUES) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["helm", "template", "agent-prompt-db", str(CHART), "-f", str(values), *arguments],
        capture_output=True,
        text=True,
        check=False,
    )


def rendered_value(manifest: str, variable: str) -> str:
    lines = manifest.splitlines()
    for i, line in enumerate(lines):
        if line.strip() == f"- name: {variable}":
            return lines[i + 1].strip()
    raise AssertionError(f"{variable} is not rendered at all")


def without_retention(tmp_path: Path) -> Path:
    """The CI values with the `retention` block cut off."""
    text = CI_VALUES.read_text()
    path = tmp_path / "values.yaml"
    path.write_text(text[: text.index("\nretention:\n") + 1])
    return path


def test_the_ci_values_render_the_variable() -> None:
    result = render()
    assert result.returncode == 0, result.stderr
    assert rendered_value(result.stdout, VARIABLE) == 'value: "30"'


@pytest.mark.parametrize("days", ["1", "90", "3650"])
def test_a_value_inside_the_bounds_renders(days: str) -> None:
    result = render("--set", f"retention.tombstoneDays={days}")
    assert result.returncode == 0, result.stderr
    assert rendered_value(result.stdout, VARIABLE) == f'value: "{days}"'


@pytest.mark.parametrize("days", ["0", "-1", "3651"])
def test_a_value_outside_the_bounds_is_refused_naming_the_key(days: str) -> None:
    result = render("--set", f"retention.tombstoneDays={days}")
    assert result.returncode != 0
    assert "tombstoneDays" in result.stderr, result.stderr


def test_a_non_integer_is_refused_naming_the_key() -> None:
    result = render("--set-string", "retention.tombstoneDays=thirty")
    assert result.returncode != 0
    assert "tombstoneDays" in result.stderr, result.stderr


def test_a_render_without_the_block_fails_naming_the_key(tmp_path: Path) -> None:
    result = render(values=without_retention(tmp_path))
    assert result.returncode != 0
    assert "retention.tombstoneDays" in result.stderr, result.stderr


def test_a_null_window_is_refused_naming_the_key() -> None:
    result = render("--set", "retention.tombstoneDays=null")
    assert result.returncode != 0
    assert "tombstoneDays" in result.stderr, result.stderr


def test_a_typo_under_retention_is_refused() -> None:
    result = render("--set", "retention.tombstoneDay=30")
    assert result.returncode != 0
    assert "tombstoneDay" in result.stderr, result.stderr
