# IVM-DS production calibration

Calibration material for [IVM-DS](../ivm-ds.md): how its reference assumptions compare with 28 complete UTC days of
current production telemetry (2026-11-28 through 2026-12-25). Aggregates only. This is input for deciding how to
recalibrate IVM-DS. It is not an implementation, and it changes no generator, runtime or benchmark behavior.

## Download

| File | Size | SHA-256 |
| --- | ---: | --- |
| [Standalone report, `ivm-ds-production-calibration.html`](ivm-ds-production-calibration.html?raw=true) | 6.6 MB | `f25093521a2d49934d2a62895bea522642ef7ce5b0fe3e00a2b270ee38051886` |
| [Research package, `ivm-ds-production-calibration-research-package.zip`](ivm-ds-production-calibration-research-package.zip?raw=true) | 1.9 MB | `f5923d887b93ce0b0f7618cd92d9bf05f214042e98e1d2cbd4cfff4375a42ffc` |

Save the HTML and open it locally; it is fully offline and makes no network requests. GitHub shows `.html` as source,
so use "Save link as". [`METHODOLOGY.md`](METHODOLOGY.md) is the same file as in the archive, kept here to read on GitHub.

## What is in the ZIP (73 files)

- `ivm-ds-production-calibration.html`: the same standalone report.
- `METHODOLOGY.md`: methods, evidence classes and limitations.
- `calibration.yaml`: presets, refresh basis, measured lag, static statistics and the producer's proposal.
- `reproduce_temporal_skew.py`: standard-library script that recomputes the temporal-skew tables.
- `MANIFEST.csv`: size and SHA-256 of every member.
- `csv/`: 68 aggregate tables, including the full hourly, daily and 5-minute arrival grids.

## Reproduce

Python 3, standard library only, no network:

```bash
unzip ivm-ds-production-calibration-research-package.zip -d ivm-ds-calibration
cd ivm-ds-calibration
python reproduce_temporal_skew.py csv
```

PowerShell: `Expand-Archive ivm-ds-production-calibration-research-package.zip ivm-ds-calibration`.

It recomputes every row of `scenario_batches.csv`, `scenario_batch_series.csv`, `shape_sweep.csv` and
`shape_attribution.csv` from `scenario_inputs.csv` and `arrivals_hourly.csv`, prints the number of differences and exits
0 only when there are none. `python reproduce_temporal_skew.py --describe` prints the definitions it implements.
