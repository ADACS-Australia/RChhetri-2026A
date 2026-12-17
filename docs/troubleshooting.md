# Troubleshooting

## Flow-level logs

When the needle pipeline is run, the flow-level logs are visible on the Prefect web UI. These logs cover high-level operations that the flow is aware of, such as when a task completes. These logs will will attempt to describe errors to the best of its ability, should they occur. All of these logs are recorded both on the server itself, as well as in the run directory in the log file `needle.log`.

## Task-level logs

The pipeline often runs up to 36 beams at a time. For this reason, the individual task logs are not part of the main flow logs.

All needle tasks start with this line:

```python
    with beam_logger(NeedleNames(path=ms).beam_dir, log_level) as logger:
```

This redirects the logging to the dedicated beam log handler, which writes the output to a file in the beam folder - `beamXX.log`.

## CASA logs

STDOUT from CASA operations is generally funnelled into its own logger, which writes output to its own log file. The log files exist in CASA's dedicated directory, which will have been set in your `needle.yaml` [config file](/docs/configuration.md#minimal-configuration) (data.casa_dir).

## Dask logs

Some of the task logs do not make it to the `beamXX.log` file, as they're associated with the setup of the Dask worker - which are essentially Slurm (`.out` and `.err`) logs. The location of these logs will have been set in your `needle_cluster.yaml` [config file](/docs/configuration.md#slurm-cluster) (slurm.log_directory)

## Common Errors

### Job running but never completing

There are two possible causes for this:

1. The job queue is busy. Check if your jobs are on the queue using `squeue -u $USER`. They might just be waiting for a slot to become available.
2. If the job queue is empty, this points strongly to a Dask/Slurm configuration error. If this occurs, the task fails to begin and prefect will not notice, waiting indefinitely. If this occurs, check the Dask worker logs; these will typically reveal the issue.

### Deserialization error

If you encounter an error that looks something like this:

```
Failed to deserialize b'\x80\x05\x95\xd1\x02\x00\x00\x00\x00\x00\x00\x8c\x0fdask._task_spec\x94\x8c\x04Task\x94\x93\x94)\x81\x94(\x89(\x91\x94NNN\x8c\x16needle.modules.convert\x94\x8c\x19ConvertCalibrationContext\x94\x93\x94)\x81\x94}\x94(\x8c\x08__dict__\x94}\x94(\x8c\x07runtime\x94N\x8c\x03cal\x94\x8c\x17needle.config.calibrate\x94\x8c\x11AskapSoftSolution\x94\x93\x94)\x81\x94}\x94(h\n}\x94(\x8c\x04gcal\x94\x8c\x07pathlib\x94\x8c\tPosixPath\x94\x93\x94(\x8c\x01/\x94\x8c\x04fred\x94\x8c\x05oz513\x94\x8c\x0bneedle_data\x94\x8c\x0bneedle_runs\x94\x8c\x07SB88999\x94\x8c\x06beam08\x94\x8c0calparameters.selfcal.B35.SB88999.B35.beam08.tab\x94t\x94R\x94\x8c\x05bpcal\x94h\x17(h\x18h\x19h\x1ah\x1bh\x1ch\x1d\x8c!calparameters.1934_bp.SB88980.tab\x94t\x94R\x94\x8c\x04beam\x94\x8c\x0208\x94u\x8c\x12__pydantic_extra__\x94N\x8c\x17__pydantic_fields_set__\x94\x8f\x94(h\x14h&h"\x90\x8c\x14__pydantic_private__\x94Nub\x8c\x03tgt\x94h\x17(h\x18h\x19h\x1ah\x1bh\x1ch\x1dh\x1e\x8c.cracoData.B35.SB88999.beam08.20261002093000.ms\x94t\x94R\x94\x8c\toverwrite\x94\x89uh(Nh)\x8f\x94(h,h0h\r\x90h+Nub\x85\x94h\x05\x8c\x1dconvert_askapsoft_calibration\x94\x93\x94\x8c>convert_askapsoft_calibration-3a05cc4a2b168edbcd66fd1b5a22936d\x94}\x94t\x94b.
```

It means that there is a mismatch between the Dask client's version of the code and the Dask worker's copy. This usually means that a function has been updated on the repository, but the needle image (`.sif`) has not been rebuilt to match its signature.
