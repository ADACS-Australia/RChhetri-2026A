# Architecture

![Needle system architecture](../images/architecture.png)

Needle splits work across three places: a local control machine, an HPC cluster, and a Prefect control plane running
on a VM.

## The pieces

- **Local machine** - the developer's checkout. It builds the runtime image and runs `needle deploy` to update the
  remote checkout, upload the environment/config files, and optionally upload `needle.sif`. The remote checkout is
  cloned or pulled from GitHub, not copied from the local working tree, so changes must be pushed before deploying.
- **HPC login node** - runs the Needle CLI. `needle run <work_dir>` loads the pipeline and cluster configs, starts the
  Prefect flow, and creates a Dask client. The flow itself runs on the login node.
- **HPC worker nodes** - Dask workers launched as SLURM jobs. Each job executes the worker code inside the Needle
  `.sif`, so CASA, WSClean, and the other heavy dependencies do not need to be installed on the host. Configured data
  and CASA directories are bind-mounted into the container.
- **VM and database** - the Prefect Server and its database. They store flow runs, task states, deployments, work
  pools, logs, and other orchestration metadata. The Prefect UI reads from this server.

In the intended setup, only the login node needs to reach the Prefect API; compute nodes communicate with the Dask
scheduler. This is what allows Needle to run on clusters whose compute nodes have restricted internet access.

For where these components live in the repository, see [Project Structure](project_structure.md).

## How a run works

1. On the login node, `needle run <work_dir>` reads `NEEDLE_CONFIG` and `NEEDLE_CLUSTER_CONFIG`, finds target/calibrator
   beams, and starts the `needle-pipeline` flow.
2. The flow builds a Dask cluster from the cluster config. `dask-jobqueue` submits SLURM jobs that execute the Dask
   worker code inside the `.sif`.
3. The flow submits tasks to Dask. Each task combines static config with runtime paths and parameters, then calls a
   `module` to do the actual work (conversion, flagging, calibration, imaging, source finding, image stacking, etc.).
4. Prefect tracks flow and task state on the server; Dask handles scheduling and moving work between the login node and
   the workers.
5. Outputs are written to the working directory (`beamXX/` directories, logs, FITS images, and HDF5 image stacks).
   Prefect metadata lives in the database.

## Production variant

The diagram shows the direct path: `needle run` on the login node. In production, the same pipeline flow is registered
as a Prefect deployment. A CASDA query flow on the VM watches for new observations and triggers a download flow, which
then triggers the pipeline flow. Prefect workers on the login and data-mover nodes poll work pools and execute those
flows. The pipeline still uses the Dask cluster for the heavy processing steps. See [Operating Modes](../operating_modes.md)
for the production setup.
