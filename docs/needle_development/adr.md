# Decisions

This is a log of the decisions made during the creation of Needle.

This record serves to clarify what may otherwise be obscure choices.

Records may be deleted should they no longer be relevant.

## In-house Dask Cluster Setup

**Context**
Prefect does not have a native Slurm task runner, but it does have a DaskTaskRunner plugin. This spins up a local Dask cluster and connects it to Slurm. When a job is submitted, it is pickled in the regular way and turned into a script to be run on the compute node. However, some code must be inserted somewhere, as the script attempts to communicate with the Prefect server. This is an issue because some HPC clusters have locked down compute nodes that do not allow internet connections to be made.

**Decision**
We can bypass the network connection entirely by setting up the Dask cluster ourselves and using it for task submissions.

**Pros**
Much more portable - this requires little to no config change between HPC systems.
The only connection requirement is back to the Dask client - presumably running on the login node.
Gives us more control over the Dask cluster.

**Cons**
Requires managing the cluster ourselves.
Requires two _submissions_ in the code - one where the task is submitted from the flow and one to submit the function call to the Dask cluster.
If a job fails on setup (ie. from an incorrect configuration) Dask won't know that it died. This causes the job to hang indefinitely.

## Use Modular CASA

**Context**
CASA comes in two varieties - the monolithic version (a CLI), and a set of python libraries (modular).
Monolithic CASA contains the entire suite of tools and can only be used via CLI.
CLI use isn't a problem as we intend to do that anyway with Python subprocesses. We use python subprocesses this way because we want to be able to supply a `.sif` for runtime execution.
Needle only requires `casatasks` and `casatools`

**Decision**
Use the modular version of CASA, rather than the monolithic one.

**Pros**
Modular CASA is much smaller and faster to install. Making container construction and loading faster.

**Cons**
Since we are using the CLI to execute, we must preface all CASA commands with the correct import. E.g.
`from casatasks import flagdata; flagdata()`

## Interval Cleaning Parallelisation

**Context**
As part of the main pipeline we perform an interval clean, which creates images for each of the individual intervals.
This is (was - before this decision) the longest process of the pipeline, taking up over half the time of the whole pipeline run end-to-end.
[WSClean has an option](https://wsclean.readthedocs.io/en/latest/snapshot_imaging.html) for interval cleaning to make it convenient.

**Decision**
Parallelise the interval cleaning so that one process performs the interval clean on only a subsection of the entire dataset.

**Pros**
Massive reduction in total runtime.

**Cons**
The implementation is conceptually not as straight-forward. It also requires careful calculation of the appropriate intervals and renaming of the resulting files.
