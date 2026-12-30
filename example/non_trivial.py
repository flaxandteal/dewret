"""Non-trivial workflow: summarise readings from several weather stations.

For each station the readings are loaded, cleaned and summarised, and then the
summaries are combined into one overall mean.

It demonstrates:

* a reusable group of steps (`station_summary`), inlined once per station;
* a global (`MAX_VALID`) that becomes an explicit workflow input;
* a step with several named outputs (`Summary`);
* a loop and a branch that are resolved at render time (`AtRender`).

Render it to CWL:

```sh
$ python -m dewret example/non_trivial.py --pretty overall_mean \
    'paths:["north.txt","south.txt"]' clean:true
```

Or, with files of one number per line, run it directly in Python with `--eager`:

```sh
$ python -m dewret example/non_trivial.py --eager overall_mean \
    'paths:["north.txt","south.txt"]' clean:true
```
"""

from dewret.annotations import AtRender
from dewret.tasks import task, workflow
from non_trivial_tasks import (
    Summary,
    drop_invalid,
    load_readings,
    mean,
    merge,
    summarise,
)


@task(nested=True)
def station_summary(path: str, clean: AtRender[bool]) -> Summary:
    """Load and summarise one station, optionally dropping invalid readings.

    `clean` is known at render time, so only the chosen branch is rendered.

    This is `@task(nested=True)`, which inlines its steps into the caller, because
    calling one `@workflow()` several times from another currently renders only one
    of the calls.
    """
    readings = load_readings(path=path)
    if clean:
        readings = drop_invalid(readings=readings)
    return summarise(readings=readings)


@workflow()
def overall_mean(paths: AtRender[list[str]], clean: AtRender[bool]) -> float:
    """Calculate the mean across all stations, weighted by number of readings.

    `paths` is known at render time, so the loop unrolls into one
    set of `station_summary` steps per station.
    """
    combined = station_summary(path=paths[0], clean=clean)
    for path in paths[1:]:
        station = station_summary(path=path, clean=clean)
        combined = merge(
            left_total=combined.total,
            left_size=combined.size,
            right_total=station.total,
            right_size=station.size,
        )
    return mean(total=combined.total, size=combined.size)
