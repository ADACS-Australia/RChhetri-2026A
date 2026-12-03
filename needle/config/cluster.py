from __future__ import annotations

import os
import logging
import shutil
from importlib.resources import files
from pathlib import Path
import re
from typing import TYPE_CHECKING, Literal, Optional
import yaml

from pydantic import ValidationError, field_validator

from needle.config.base import NeedleModel
from needle.config.container import ContainerConfig

if TYPE_CHECKING:
    from needle.lib.cluster_slurm import SifSLURMCluster
    from needle.lib.cluster_local import SifLocalCluster

logger = logging.getLogger(__name__)


def _stable_casa_config_path() -> Path:
    """A stable host path for CASA's site config, shared with container workers.

    Prefect executes flows from temporary workspaces. Pointing CASASITECONFIG at the installed package inside such a
    workspace produces a bind mount that may no longer exist by the time the worker container starts.
    """
    return Path.home() / ".needle" / "casa_config.py"


def _bind_source(bind) -> Path:
    """Return the host side of a container bind specification."""
    return Path(str(bind).split(":", 1)[0]).expanduser().resolve()


def _is_covered_by_bind(path: Path, binds) -> bool:
    """True if `path` is already covered by one of the configured bind mounts."""
    resolved = path.expanduser().resolve()
    for bind in binds:
        try:
            source = _bind_source(bind)
        except (OSError, ValueError):
            continue
        if resolved == source or source in resolved.parents:
            return True
    return False


def _add_container_mount(container: ContainerConfig, path: Path) -> None:
    """Bind `path` into the container unless an existing bind already covers it."""
    path = path.expanduser().resolve()
    if not _is_covered_by_bind(path, container.binds):
        container.binds.append(f"{path}:{path}")


class ScalingConfig(NeedleModel):
    """Worker scaling configuration"""

    min_workers: int = 0
    "Minimum number of workers"
    max_workers: int = 1
    "Maximum number of workers"
    interval: str = "5s"
    "The interval between checking for scaling updates e.g. '10s', '1m'"
    wait_count: int = 120
    "The number of scaling intervals to wait for a worker before cancelling"
    dashboard_port: int = 8787
    "Port for the Dask dashboard"
    interface: Optional[str] = "ib0"
    "Network interface to bind the scheduler to. Leave unset to auto-detect."

    @field_validator("interval")
    @classmethod
    def _valid_interval(cls, v: str) -> str:
        if not re.match(r"^\d+(\.\d+)?(ms|s|m|h)$", v):
            raise ValueError(
                f"Invalid interval '{v}'. Must be a number followed by a unit: ms, s, m, or h. E.g. '10s', '1m'."
            )
        return v

    @property
    def scheduler_options(self) -> dict:
        """Returns the scheduler_options dictionary for DaskTaskRunner"""
        opts = {
            "dashboard_address": f":{self.dashboard_port}",
        }
        if self.interface:
            opts["interface"] = self.interface
        return opts

    @property
    def adapt_kwargs(self) -> dict:
        """Returns the adapt_kwargs dictionary for DaskTaskRunner"""
        return {
            "minimum": self.min_workers,
            "maximum": self.max_workers,
            "wait_count": self.wait_count,
            "interval": self.interval,
        }


class SlurmConfig(NeedleModel):
    """SLURM-specific configuration passed directly to dask-jobqueue"""

    account: Optional[str] = None
    "SLURM account to charge"
    queue: Optional[str] = None
    "SLURM queue/partition to submit to"
    cores: Optional[int] = None
    "Number of cores per job. Must be 1 as CASA is not threadsafe."
    memory: Optional[str] = None
    "Memory per job e.g. '64GB'"
    processes: Optional[int] = None
    "Number of Python processes per job"
    walltime: Optional[str] = None
    "Maximum walltime per job e.g. '02:00:00'"
    local_directory: Optional[str] = None
    "Local directory for workers to use for scratch space"
    log_directory: str = "./"
    "Directory to write worker logs to"
    job_script_prologue: Optional[list[str]] = None
    "Lines to prepend to the job script e.g. module loads"
    job_extra_directives: Optional[list[str]] = None
    "Extra SLURM directives"


class LocalConfig(NeedleModel):
    """Local cluster configuration"""

    cores: Optional[int] = None
    "Number of cores per worker"
    memory: Optional[str] = None
    "Memory per worker e.g. '4GB'"


class ClusterConfig(NeedleModel):
    """Top-level cluster configuration"""

    type: Literal["local", "slurm"]
    "Cluster type - 'local' for local container workers, 'slurm' for SLURM cluster"
    scaling: ScalingConfig = ScalingConfig()
    "Worker scaling configuration"
    container: Optional[ContainerConfig] = None
    "Container configuration for worker execution"
    slurm: Optional[SlurmConfig] = None
    "SLURM-specific configuration (required when type is 'slurm')"
    local: Optional[LocalConfig] = None
    "Local cluster configuration (used when type is 'local')"

    @classmethod
    def get_cluster_config(cls) -> "ClusterConfig":
        cfg_path = Path(os.environ.get("NEEDLE_CLUSTER_CONFIG", Path.home() / Path(".needle_cluster.yaml")))
        if not cfg_path.exists():
            raise FileNotFoundError(f"Expected file {cfg_path} does not exist")
        return cls.load(cfg_path)

    def to_cluster(self, extra_binds: Optional[list[str]] = None) -> SifLocalCluster | SifSLURMCluster:
        """Creates the raw Dask cluster object (SifSLURMCluster or SifLocalCluster)

        :param extra_binds: Any additional path bindings to add to the container execution command if using a container.
            Will be ignored if not using a container.
        :return: The cluster object
        """

        container = self.container.model_copy(deep=True) if self.container else None
        if container:
            # Use a stable copy of CASA's site config. Flows run from temporary Prefect workspaces, so the package
            # path can disappear before container workers start.
            casa_cfg = _stable_casa_config_path()
            casa_cfg.parent.mkdir(parents=True, exist_ok=True, mode=0o770)
            shutil.copyfile(files("needle") / "lib" / "casa_config.py", casa_cfg)
            _add_container_mount(container, casa_cfg)
            container.env["CASASITECONFIG"] = str(casa_cfg)

            # Needle config
            needle_cfg = Path(os.environ.get("NEEDLE_CONFIG", Path.home() / Path(".needle.yaml"))).expanduser()
            _add_container_mount(container, needle_cfg)
            container.env["NEEDLE_CONFIG"] = str(needle_cfg)

        if extra_binds and container:
            logger.info(f"Adding additional binds to task runner container: {extra_binds}")
            container.binds = (container.binds or []) + extra_binds

        cluster_kwargs = {"container_cfg": container, "scheduler_options": self.scaling.scheduler_options}
        if self.type == "slurm" and self.slurm:
            cluster_kwargs.update(self.slurm.model_dump(exclude_none=True))
        elif self.type == "local" and self.local:
            cluster_kwargs.update(self.local.model_dump(exclude_none=True))

        # Import lazily: dask_jobqueue installs signal handlers at import time and
        # cannot be imported from a non-main thread (e.g. while Prefect loads a flow).
        from needle.lib.cluster_local import SifLocalCluster
        from needle.lib.cluster_slurm import SifSLURMCluster

        cluster_class = SifLocalCluster if self.type == "local" else SifSLURMCluster
        try:
            cluster = cluster_class(**cluster_kwargs)
            cluster.adapt(**self.scaling.adapt_kwargs)
        except Exception:
            logger.error(f"Could not crate cluster with config: f{cluster_class}")
            raise

        return cluster

    @classmethod
    def load(cls, source: Path | str | dict) -> "ClusterConfig":
        if isinstance(source, dict):
            data = source
        else:
            with open(Path(source)) as f:
                data = yaml.safe_load(f)
        try:
            return cls.model_validate(data)
        except ValidationError as e:
            missing_sections = []
            missing_fields = []
            for err in e.errors():
                if err["type"] != "missing":
                    continue
                loc = err["loc"]
                if len(loc) == 1:
                    missing_sections.append(loc[0])
                else:
                    missing_fields.append(".".join(str(p) for p in loc))

            messages = []
            if missing_sections:
                fields = ", ".join(f"'{f}'" for f in missing_sections)
                messages.append(f"missing required section(s): {fields}")
            if missing_fields:
                fields = ", ".join(f"'{f}'" for f in missing_fields)
                messages.append(f"missing required field(s): {fields}")

            if messages:
                raise ValueError("Cluster config is " + "; ".join(messages)) from e
            raise

    @classmethod
    def validate(cls, source: Path | str | dict, quiet: bool = False) -> bool:
        def emit(msg: str):
            if not quiet:
                print(msg)

        raw = source if isinstance(source, dict) else yaml.safe_load(Path(source).read_text())
        emit("\n--- Cluster Config Validation ---")
        errors = {}
        validated = {}

        for f, field_info in cls.model_fields.items():
            section_type = field_info.annotation
            section_data = raw.get(f)
            if not (isinstance(section_type, type) and issubclass(section_type, NeedleModel)):
                continue
            try:
                validated[f] = section_type.model_validate(section_data or {})
            except ValidationError as e:
                errors[f] = e

        for f in cls.model_fields:
            if f in validated:
                emit(f"  ✓ {f}: {type(validated[f]).__name__}")
            elif f in errors:
                emit(f"  ✗ {f}: FAILED")

        if errors:
            emit(f"\n{len(errors)} section(s) failed validation:\n")
            for f, exc in errors.items():
                emit(f"[{f}]")
                for err in exc.errors():
                    loc = " -> ".join(str(i) for i in err["loc"])
                    prefix = f"{loc}: " if loc else ""
                    emit(f"  {prefix}{err['msg']}")
                emit("")
        else:
            emit("\nAll sections validated OK.")

        return not errors
