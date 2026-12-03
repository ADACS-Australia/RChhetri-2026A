"""
Converts a .uvfits or .mir file to a measurement set (.ms), and converts ASKAPsoft calibration tables to CASA
calibration tables.
"""

import logging
import re
import shutil
from pathlib import Path
from typing import Optional

import click

from needle.config.calibrate import AskapSoftSolution, CalibrationSolution
from needle.modules.needle_context import NeedleContext, SubprocessExecContext
from needle.lib.casa import set_casa_config
from needle.lib.validate import is_valid_ms

logger = logging.getLogger(__name__)


class ConvertContext(SubprocessExecContext):
    input: Path
    "The path to the file to convert to a measurement set"

    @property
    def output(self) -> Path:
        return self.input.with_suffix(".ms")

    @property
    def cmd(self) -> list[list[str]]:
        """
        Returns the relevant command to convert the input to a measurement set. If already a .ms, will put it in the
        appropriate directory if it's not already there.

        :raises Exception: Raised if the input file type is not supported
        """
        match self.input.suffix:
            case ".uvfits":
                expr = f"from casatasks import importuvfits; importuvfits(fitsfile='{self.input}', vis='{self.output}')"
            case ".mir":
                expr = f"from casatasks import importmiriad; importmiriad(mirfile='{self.input}', vis='{self.output}')"
            case ".ms":
                return [[]]  # No-op
            case _:
                raise Exception(f"Unsupported file type: {self.input.suffix}")

        return [["python3", "-c", expr]]


class ConvertCalibrationContext(NeedleContext):
    """Convert ASKAPsoft bandpass/selfcal tables into CASA calibration tables."""

    cal: AskapSoftSolution
    "The ASKAPsoft calibration tables to convert"
    tgt: Path
    "A measurement set used to supply the antenna/spectral window metadata for the CASA tables"
    overwrite: bool = False
    "Recreate the converted calibration tables if they already exist"

    @staticmethod
    def _converted_name(path: Path, beam: str, suffix: str) -> str:
        """Build a converted calibration table name, ensuring it contains the beam number expected by the beam matcher."""
        if re.search(rf"beam{beam}(?!\d)", path.stem):
            return f"{path.stem}{suffix}"
        return f"{path.stem}.beam{beam}{suffix}"

    @property
    def bpcal_output(self) -> Path:
        "Path to the converted CASA bandpass calibration table"
        return self.cal.gcal.parent / self._converted_name(self.cal.bpcal, self.cal.beam, ".bpcal")

    @property
    def gcal_output(self) -> Path:
        "Path to the converted CASA gain calibration table"
        return self.cal.gcal.parent / self._converted_name(self.cal.gcal, self.cal.beam, ".gcal")

    @property
    def output(self) -> CalibrationSolution:
        "The expected CalibrationSolution object"
        return CalibrationSolution(bpcal=self.bpcal_output, gcal=self.gcal_output)

    @staticmethod
    def _to_seconds(times, unit: str):
        """Convert table times to seconds (CASA's TIME unit)."""
        import numpy as np

        factors = {"s": 1.0, "d": 86400.0}
        try:
            factor = factors[unit]
        except KeyError:
            raise ValueError(f"Unsupported TIME unit {unit!r}; expected 's' or 'd'")
        return np.asarray(times, dtype=float) * factor

    @staticmethod
    def _bandpass_for_beam(data, valid, beam: int):
        """Extract a single beam from an ASKAPsoft BANDPASS cube.

        ASKAPsoft stores the cube as [channel*pol, antenna, beam, row], with polarisation varying fastest. The returned
        arrays have shape [pol, channel, antenna].
        """
        import numpy as np

        data = np.asarray(data)
        valid = np.asarray(valid, dtype=bool)
        if data.ndim == 4:  # Drop the row axis; there is normally one bandpass solution
            data = data[..., 0]
            valid = valid[..., 0]
        if data.ndim != 3:
            raise ValueError(f"Expected a 3D BANDPASS cube, got shape {data.shape}")

        ncp, _, nbeam = data.shape
        if ncp % 2:
            raise ValueError(f"BANDPASS channel/polarisation axis ({ncp}) is not divisible by 2")
        if not 0 <= beam < nbeam:
            raise ValueError(f"Beam {beam} is outside the BANDPASS beam axis (0-{nbeam - 1})")

        nchan = ncp // 2
        bp = data[:, :, beam].reshape(nchan, 2, data.shape[1]).transpose(1, 0, 2)
        bpv = valid[:, :, beam].reshape(nchan, 2, data.shape[1]).transpose(1, 0, 2)
        return bp, bpv

    @staticmethod
    def _gain_for_beam(data, valid, preferred_beam: int):
        """Extract a single beam from an ASKAPsoft GAIN cube.

        ASKAPsoft stores the cube as [pol, antenna, beam, time]. Per-beam selfcal tables normally have only one
        populated beam plane. Use the requested beam if it is populated, otherwise use the plane with the most valid
        samples. The returned arrays have shape [pol, antenna, time].
        """
        import numpy as np

        data = np.asarray(data)
        valid = np.asarray(valid, dtype=bool)
        if data.ndim == 3:  # Already [pol, antenna, time]; no beam axis
            return data, valid
        if data.ndim != 4:
            raise ValueError(f"Expected a 4D GAIN cube, got shape {data.shape}")

        nbeam = data.shape[2]
        if preferred_beam < 0 or preferred_beam >= nbeam:
            preferred_beam = None
        elif not valid[:, :, preferred_beam, :].any():
            preferred_beam = None

        if preferred_beam is None:
            scores = [valid[:, :, i, :].mean() for i in range(nbeam)]
            preferred_beam = int(np.argmax(scores)) if scores else 0

        return data[:, :, preferred_beam, :], valid[:, :, preferred_beam, :]

    @staticmethod
    def _resample_bandpass(data, valid, nchan: int):
        """Linearly resample a [pol, channel, antenna] bandpass onto a different channel count."""
        import numpy as np

        data = np.asarray(data)
        valid = np.asarray(valid, dtype=bool)
        _, nsrc, nant = data.shape
        if nsrc == nchan:
            return data, valid
        if nsrc == 0:
            return np.ones((data.shape[0], nchan, nant), dtype=complex), np.zeros(
                (data.shape[0], nchan, nant), dtype=bool
            )

        src = np.arange(nsrc, dtype=float)
        dst = np.linspace(0, nsrc - 1, nchan)
        out = np.ones((data.shape[0], nchan, nant), dtype=complex)
        outv = np.ones((data.shape[0], nchan, nant), dtype=bool)

        for p in range(data.shape[0]):
            for a in range(nant):
                good = valid[p, :, a] & np.isfinite(data[p, :, a].real) & np.isfinite(data[p, :, a].imag)
                if not good.any():
                    out[p, :, a] = 1.0 + 0j
                    outv[p, :, a] = False
                    continue
                if good.sum() == 1:
                    out[p, :, a] = data[p, good, a][0]
                else:
                    out[p, :, a] = np.interp(dst, src[good], data[p, good, a].real) + 1j * np.interp(
                        dst, src[good], data[p, good, a].imag
                    )
                outv[p, :, a] = np.interp(dst, src, valid[p, :, a].astype(float)) > 0.5
        return out, outv

    @staticmethod
    def _read_calibration_column(path: Path, column: str):
        """Read an ASKAPsoft calibration column, its validity flags, and its time stamps."""
        from casatools import table

        tb = table()
        tb.open(str(path))
        try:
            data = tb.getcol(column)
            valid = tb.getcol(f"{column}_VALID")
            times = tb.getcol("TIME")
            units = tb.getcoldesc("TIME").get("keywords", {}).get("QuantumUnits", ["s"])
            unit = str(units[0]) if len(units) else "s"
        finally:
            tb.close()
        return data, valid, times, unit

    @staticmethod
    def _target_metadata(target_ms: Path):
        """Read the metadata needed to write a CASA calibration table for `target_ms`."""
        import numpy as np
        from casatools import table

        tb = table()
        tb.open(str(target_ms / "SPECTRAL_WINDOW"))
        try:
            nspw = tb.nrows()
            num_chan = np.asarray(tb.getcol("NUM_CHAN"), dtype=int)
        finally:
            tb.close()

        tb = table()
        tb.open(str(target_ms / "ANTENNA"))
        try:
            nant = tb.nrows()
        finally:
            tb.close()

        tb = table()
        tb.open(str(target_ms))
        try:
            times = np.asarray(tb.getcol("TIME"), dtype=float)
        finally:
            tb.close()

        target_time = float(times.min()) if times.size else 0.0
        return nspw, num_chan, nant, target_time

    @staticmethod
    def _create_caltable(target_ms: Path, output: Path, caltype: str, singlechan: bool):
        """Create an empty CASA calibration table using the metadata from `target_ms`."""
        from casatools import calibrater

        cb = calibrater()
        cb.open(str(target_ms), False, False, False)
        try:
            created = cb.createcaltable(str(output), "Complex", caltype, singlechan)
        finally:
            cb.close()
        if not created:
            raise RuntimeError(f"Failed to create CASA calibration table {output}")

    def _write_bandpass(self, target_ms: Path, output: Path, bp, bpv, target_time: float):
        """Write a CASA bandpass calibration table from [pol, channel, antenna] arrays."""
        import numpy as np
        from casatools import table

        nspw, num_chan, nant, _ = self._target_metadata(target_ms)
        nsrc_ant = bp.shape[2]
        nant_use = min(nant, nsrc_ant)
        if nant != nsrc_ant:
            logger.warning(
                f"ASKAPsoft bandpass has {nsrc_ant} antennas but {target_ms} has {nant}; using the first {nant_use}"
            )

        bp_by_spw = {
            spw: self._resample_bandpass(bp[:, :, :nant_use], bpv[:, :, :nant_use], int(num_chan[spw]))
            for spw in range(nspw)
        }

        self._create_caltable(target_ms, output, "B Jones", False)
        tb = table()
        tb.open(str(output), nomodify=False)
        try:
            rows = [(spw, ant) for spw in range(nspw) for ant in range(nant)]
            tb.addrows(len(rows))
            for row, (spw, ant) in enumerate(rows):
                nchan = int(num_chan[spw])
                bp_spw, bpv_spw = bp_by_spw[spw]
                if ant < nant_use:
                    cparam = bp_spw[:, :, ant]
                    flag = ~bpv_spw[:, :, ant]
                else:
                    cparam = np.ones((bp.shape[0], nchan), dtype=complex)
                    flag = np.ones((bp.shape[0], nchan), dtype=bool)
                tb.putcell("TIME", row, target_time)
                tb.putcell("ANTENNA1", row, ant)
                tb.putcell("ANTENNA2", row, -1)
                tb.putcell("FIELD_ID", row, -1)
                tb.putcell("SPECTRAL_WINDOW_ID", row, spw)
                tb.putcell("INTERVAL", row, 0.0)
                tb.putcell("SCAN_NUMBER", row, -1)
                tb.putcell("OBSERVATION_ID", row, 0)
                tb.putcell("CPARAM", row, cparam)
                tb.putcell("PARAMERR", row, np.zeros_like(cparam, dtype=float))
                tb.putcell("FLAG", row, flag)
                tb.putcell("SNR", row, np.ones_like(cparam, dtype=float))
                tb.putcell("WEIGHT", row, np.ones_like(cparam, dtype=float))
        finally:
            tb.close()

    def _write_gain(self, target_ms: Path, output: Path, gain, gain_valid, gain_times):
        """Write a CASA gain calibration table from [pol, antenna, time] arrays."""
        import numpy as np
        from casatools import table

        nspw, _, nant, _ = self._target_metadata(target_ms)
        nsrc_ant = gain.shape[1]
        nant_use = min(nant, nsrc_ant)
        if nant != nsrc_ant:
            logger.warning(
                f"ASKAPsoft gain has {nsrc_ant} antennas but {target_ms} has {nant}; using the first {nant_use}"
            )

        self._create_caltable(target_ms, output, "G Jones", True)
        tb = table()
        tb.open(str(output), nomodify=False)
        try:
            rows = [(spw, t, ant) for spw in range(nspw) for t in range(gain.shape[2]) for ant in range(nant)]
            tb.addrows(len(rows))
            for row, (spw, t, ant) in enumerate(rows):
                if ant < nant_use:
                    cparam = gain[:, ant, t][:, None]
                    flag = ~gain_valid[:, ant, t][:, None]
                else:
                    cparam = np.ones((gain.shape[0], 1), dtype=complex)
                    flag = np.ones((gain.shape[0], 1), dtype=bool)
                tb.putcell("TIME", row, float(gain_times[t]))
                tb.putcell("ANTENNA1", row, ant)
                tb.putcell("ANTENNA2", row, -1)
                tb.putcell("FIELD_ID", row, -1)
                tb.putcell("SPECTRAL_WINDOW_ID", row, spw)
                tb.putcell("INTERVAL", row, 0.0)
                tb.putcell("SCAN_NUMBER", row, -1)
                tb.putcell("OBSERVATION_ID", row, 0)
                tb.putcell("CPARAM", row, cparam)
                tb.putcell("PARAMERR", row, np.zeros_like(cparam, dtype=float))
                tb.putcell("FLAG", row, flag)
                tb.putcell("SNR", row, np.ones_like(cparam, dtype=float))
                tb.putcell("WEIGHT", row, np.ones_like(cparam, dtype=float))
        finally:
            tb.close()

    def execute(self) -> CalibrationSolution:
        """Convert the ASKAPsoft tables and return the resulting CASA calibration solution.

        The bandpass table contains a cube for every beam. The gain table is per-beam, but ASKAPsoft still includes a
        (mostly empty) beam axis in it. The target MS supplies the antenna and spectral-window metadata required by
        CASA, which also lets us resample the bandpass if its channel count differs from the target.
        """
        bpcal = Path(self.cal.bpcal)
        gcal = Path(self.cal.gcal)
        beam = self.cal.beam
        target_ms = Path(self.tgt)
        output_dir = gcal.parent

        bpcal_out = output_dir / self._converted_name(bpcal, beam, ".bpcal")
        gcal_out = output_dir / self._converted_name(gcal, beam, ".gcal")
        if bpcal_out.exists() and gcal_out.exists() and not self.overwrite:
            logger.info(f"Found existing CASA calibration tables: {bpcal_out}, {gcal_out}. Will not recreate.")
            return CalibrationSolution(bpcal=bpcal_out, gcal=gcal_out)

        for existing in (bpcal_out, gcal_out):
            if existing.exists():
                logger.warning(f"Removing existing calibration table: {existing}")
                shutil.rmtree(existing)

        set_casa_config()
        beam_index = int(beam)
        bp_data, bp_valid, _, _ = self._read_calibration_column(bpcal, "BANDPASS")
        gain_data, gain_valid, gain_times, gain_time_unit = self._read_calibration_column(gcal, "GAIN")

        bp, bpv = self._bandpass_for_beam(bp_data, bp_valid, beam_index)
        gain, gain_valid = self._gain_for_beam(gain_data, gain_valid, beam_index)
        gain_times = self._to_seconds(gain_times, gain_time_unit)

        _, _, _, target_time = self._target_metadata(target_ms)
        logger.info(f"Writing CASA bandpass table {bpcal_out}")
        self._write_bandpass(target_ms, bpcal_out, bp, bpv, target_time)
        logger.info(f"Writing CASA gain table {gcal_out}")
        self._write_gain(target_ms, gcal_out, gain, gain_valid, gain_times)

        return CalibrationSolution(bpcal=bpcal_out, gcal=gcal_out)


def convert_askapsoft_calibration(ctx: ConvertCalibrationContext) -> CalibrationSolution:
    """Convert ASKAPsoft bandpass/selfcal tables into CASA calibration tables.

    :param ctx: The conversion context, containing the ASKAPsoft tables, target MS, and output options
    :returns: Paths to the converted CASA calibration tables
    """
    logger.info(f"Converting ASKAPsoft calibration tables for beam {ctx.cal.beam}")
    return ctx.execute()


def convert_to_ms(ctx: ConvertContext) -> Path:
    """Converts a valid observation file to a measurement set

    :param ctx: The CovertContext object
    :return: The written measurement set path
    """
    set_casa_config()
    if ctx.input.suffix == ".ms":
        if not is_valid_ms(ctx.input):
            raise ValueError(f"Input is not a complete measurement set: {ctx.input}")
        return ctx.input

    if ctx.output.exists():
        if is_valid_ms(ctx.output):
            logger.warning(f"Expected output file '{ctx.output}' already exists. Will not overwrite")
            return ctx.output
        logger.warning(f"Existing output '{ctx.output}' is not a complete measurement set. Removing and reconverting.")
        shutil.rmtree(ctx.output)

    logger.info("Executing conversion to MS")
    ctx.log_cmd()
    procs = ctx.execute()
    for p in procs:
        logger.info(p.stdout)
        if p.stderr:
            logger.warning(p.stderr)
        p.check_returncode()

    logger.info(f"Conversion complete. Output at {ctx.output}")
    return ctx.output


@click.command(name="convert", help="Converts a .uvfits or .mir file to a measurement set (.ms)")
@click.argument(
    "input",
    type=click.Path(dir_okay=True, file_okay=True, exists=True, path_type=Path),
)
def entrypoint(input: Path, output_dir: Optional[Path] = None):
    ctx = ConvertContext(input=input, output_dir=output_dir)
    convert_to_ms(ctx)


if __name__ == "__main__":
    entrypoint()
