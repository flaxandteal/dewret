"""Supporting tasks for the non-trivial weather station workflow.

These are kept apart from `non_trivial.py` because tasks that use globals, such as
`MAX_VALID`, must be in an importable module when rendering from the command line.
"""

from pathlib import Path

from attrs import define

from dewret.tasks import task

MAX_VALID: float = 60.0


@define
class Summary:
    """Total and number of readings for a station.

    Field names must not clash with sympy methods, so `size` rather than `count`.
    """

    total: float
    size: int


@task()
def load_readings(path: str) -> list[float]:
    """Read one number per line from a text file."""
    return [float(line) for line in Path(path).read_text().split()]


@task()
def drop_invalid(readings: list[float]) -> list[float]:
    """Discard readings whose magnitude is above MAX_VALID."""
    # Read the global outside the comprehension, or dewret will not detect it.
    limit = MAX_VALID
    return [reading for reading in readings if abs(reading) <= limit]


@task()
def summarise(readings: list[float]) -> Summary:
    """Reduce readings to a total and a size."""
    return Summary(total=sum(readings), size=len(readings))


@task()
def merge(
    left_total: float, left_size: int, right_total: float, right_size: int
) -> Summary:
    """Combine the summaries of two sets of readings."""
    return Summary(total=left_total + right_total, size=left_size + right_size)


@task()
def mean(total: float, size: int) -> float:
    """Calculate the mean from a total and a size."""
    return total / size
