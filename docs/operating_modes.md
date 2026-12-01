# Operating Modes

## Ad Hoc Run

A useful and simple way to run the pipeline and flag, calibrate, image and make snapshots of an observation. Requires
the following:

- Needle installation
- Needle and cluster `.yaml` config files
- An environment file (`.env` locally, or `.needle.<env>.env` for a deployment)
- A `.sif` image, if your cluster config uses a container
- Target and Calibrator observation roughly in the format:
  **Target:** `SBXXXXX*beamXX*.(uvfits/ms/mir)`
  **Calibrator:** `cal*SBXXXXX*beamXX*.(uvfits/ms/mir)`
  Where X indicates a digit.

Then run

```bash
needle run /path/to/work/dir
```

The directory should contain all of the target and calibrator beam files.

### Rerun

For all of its tasks, the pipeline will check to see if the output already exists. If it does, the pipeline will either
skip the task or run it again, overwriting the output (depending on whether the config's _flow.overwrite_ is true or
false). Regardless, the Needle pipeline is designed to be idempotent, so subsequent runs will not ruin your existing
results.

## Production

The production setup is fundamentally different to the [development setup](index.md#quickstart-ozstar-dev). The
production mode relies on a few prefect-native concepts:

- **[Deployment](https://prefect-docs-preview.netlify.app/concepts/deployments)** - A set of instructions/configuration for when, where and how to run a flow
- **[Work Pool](https://prefect-docs-preview.netlify.app/concepts/work-pools)** - Manages and organises the work for execution
- **[Worker](https://prefect-docs-preview.netlify.app/concepts/work-pools/?utm_source=chatgpt.com#worker-overview)** - Polls the work pool for available work and executes it.

A typical setup might look like this:

![worker_setup](./images/prefect-work-pool-setup.png)

So our deployment and work pool information lives on the [Prefect Server](https://github.com/ADACS-Australia/RChhetri-2026B)
and our workers, when they are active, poll the work pool for new runs to execute. When they find something, they
execute the flow code that they retrieve from Github (this repository - which the deployment points to).

### CASDA Automated Retrieval Pipeline

This is all well and good, but it doesn't answer the question of how the setup knows when there is work to be done to
begin with. For that, we need to periodically query the [CASDA catalog](https://data.csiro.au/domain/casdaObservation).

![casda_setup](./images/prefect-casda-setup.png)

On our [remote VM](https://github.com/ADACS-Australia/RChhetri-2026B), there is a flow running that checks the CASDA
catalog for newly deposited observations. When it finds something, the observation is matched to its calibrator
observation (by looking at the .fits header of the visibility cube). This flow then triggers the _download_ flow and
passes the SB ID of the target and calibrator observations. This flow run gets added to the work pool.

Now on OzStar, we have two workers running - the download worker and the pipeline worker. The download worker polls the
work pool for new runs. When it finds something, its flow begins and it starts to download the target and calibrator
observations (on the data-mover node). Once this download is complete, the pipeline flow is triggered and handed the
download directory. It runs as normal, processing the data with the provided production configuration files.

> You may be asking, "why not have all 3 flows on OzStar?". The answer is that it is essential that the CASDA flow runs
> 24/7 in order to pick up the newest released observations. OzStar (indeed, any HPC cluster) will have a small amount
> of downtime, which will kill any running worker on the login and data mover nodes. If the CASDA flow was running on
> OzStar, we would miss any newly released observations for the duration of the outage. The download and pipeline flow
> runs are simply consumed as the workers become available, so any runs submitted during downtime get picked up when
> they come back online.

## Pre-Calibrated Solution

This operating mode is useful when the user has a set calibrated visiblities and wants to process them with the
pipeline flow. Running in this mode will skip the flagging and calibration steps as they're not required for a
pre-calibrated input.

The pipeline will run in this mode automatically if it detects calibrated visibilities in the work directory. Its method
of detection is simply a filename matcher. It expects something that looks roughly like:

```
SBXXXXX*beamXX*_calibrated.(uvfits/ms/mir)
```

If it finds calibrated visibilities, it will ignore other inputs, such as the target and calibrator files.

A beam can also be supplied with pre-solved calibration solutions: a matching `*.bpcal` and `*.gcal` pair. If both
exist, they take priority over a calibrator observation for that beam. Existing `beamXX/` directories are searched as
well as the top-level work directory, and a calibrated measurement set supersedes any raw inputs for the same beam.

## Module Execution

An individual module can be run in isolation. Each module has different input requirements. See what's available with

```bash
needle module
```

For example, you can run a calibration (solve) task with

```bash
needle module calibrate solve -c /path/to/calibrator.ms
```

Note that many modules will require either WSClean or CASA installed. If you do not have these installed, you can run
the module from within the apptainer image:

```bash
apptainer exec /path/to/needle.sif needle module calibrate solve -c /path/to/calibrator.ms
```
