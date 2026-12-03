from pathlib import Path
from prefect import task

from distributed import Client
from prefect.cache_policies import NO_CACHE

from needle.config.beam import BeamInput, BeamPair, CalibratedBeam
from needle.config.calibrate import AskapSoftSolution, CalibrationSolution
from needle.modules.convert import (
    ConvertCalibrationContext,
    ConvertContext,
    convert_askapsoft_calibration,
    convert_to_ms,
)
from needle.lib.names import NeedleNames
from needle.lib.logging import beam_logger
from needle.lib.validate import is_valid_ms


@task(cache_policy=NO_CACHE, task_run_name="convert_beam{beam.beam}")
def convert_beam_task(
    client: Client, beam: BeamInput, log_level: str = "INFO", overwrite: bool = False, **kwargs
) -> BeamInput:
    """Convert a raw beam beam to measurement sets.
    Uses existing .ms files if already present, otherwise converts.
    Will not attempt to operate on calibration solutions, except to convert ASKAPsoft tables to CASA format.
    """
    fn_inputs = {k: v for k, v in locals().items() if k != "client"}.items()
    with beam_logger(NeedleNames(path=beam.path).beam_dir, log_level) as logger:
        logger.debug("Inputs:\n" + "\n\t".join([f"{name}: {value}" for name, value in fn_inputs]))
        if isinstance(beam, CalibratedBeam):
            logger.info(f"No need to run conversion. Already in desired format: {beam.path}")
            return beam

        f_tgt = None
        tgt = beam.tgt
        ctx = ConvertContext(input=beam.tgt)
        if beam.tgt.suffix == ".ms":
            if not is_valid_ms(beam.tgt):
                raise ValueError(
                    f"Target measurement set {beam.tgt} is incomplete. Remove it and rerun, or restore the original "
                    f".uvfits/.mir source so it can be reconverted."
                )
            logger.info(f"No need to run conversion. Already in desired format: {beam.tgt}")
        else:
            logger.info(f"Creating measurement set from {beam.tgt}")
            f_tgt = client.submit(convert_to_ms, ctx)

        f_cal = None
        cal = beam.cal
        if isinstance(cal, AskapSoftSolution):
            # The target MS supplies the CASA calibration table metadata, so its conversion must finish first.
            if f_tgt:
                tgt = f_tgt.result()
                f_tgt = None
                logger.info(f"Completed measurement set conversion for {beam.tgt.name}")
            cal_ctx = ConvertCalibrationContext(cal=cal, tgt=tgt, overwrite=overwrite)
            if cal_ctx.output.exists() and not overwrite:
                logger.info(f"Found existing CASA calibration solution: {cal_ctx.output}\nWill not recreate.")
                cal = cal_ctx.output
            else:
                logger.info(
                    f"Converting ASKAPsoft calibration tables to CASA format: {cal.bpcal.name}, {cal.gcal.name}"
                )
                cal = client.submit(convert_askapsoft_calibration, cal_ctx).result()
                logger.info(f"Completed CASA calibration table conversion: {cal.bpcal.name}, {cal.gcal.name}")
        elif isinstance(cal, CalibrationSolution) or cal.suffix == ".ms":
            logger.info(f"No need to run conversion. Already in desired format: {cal}")
        else:
            ctx = ConvertContext(input=cal)
            logger.info(f"Creating measurement set from {cal}")
            f_cal = client.submit(convert_to_ms, ctx)
        if f_tgt:
            tgt = f_tgt.result()
            logger.info(f"Completed measurement set conversion for {beam.tgt.name}")
        if f_cal:
            cal = f_cal.result()
            logger.info(f"Completed measurement set conversion for {beam.cal.name}")

    return BeamPair(beam=beam.beam, name=beam.name, tgt=tgt, cal=cal)


@task(cache_policy=NO_CACHE, task_run_name="convert_{input.stem}")
def convert_task(
    client: Client, input: Path | CalibrationSolution, log_level: str = "INFO", **kwargs
) -> Path | CalibrationSolution:
    """Convert an observation file to a measurement set.
    Will not attempt to operate on calibration solutions.
    Also creates the beam directory and puts the measurements sets in there.
    """
    fn_inputs = {k: v for k, v in locals().items() if k != "client"}.items()
    with beam_logger(NeedleNames(path=input).beam_dir, log_level) as logger:
        logger.debug("Inputs:\n" + "\n\t".join([f"{name}: {value}" for name, value in fn_inputs]))

        if isinstance(input, CalibrationSolution) or input.suffix == ".ms":
            logger.info(f"No need to run conversion. Already in desired format: {input}")
            return input
        logger.info(f"Creating measurement set from {input}")
        ctx = ConvertContext(input=input)
        result = client.submit(convert_to_ms, ctx).result()
        logger.info(f"Completed measurement set conversion for {input.name}")

    return result
