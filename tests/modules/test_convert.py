import re
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

from needle.config.calibrate import AskapSoftSolution
from needle.lib.validate import MS_REQUIRED_SUBTABLES
from needle.modules.beam import BPCAL_PATTERN, GCAL_PATTERN
from needle.modules.convert import (
    ConvertCalibrationContext,
    ConvertContext,
    convert_askapsoft_calibration,
    convert_to_ms,
)


def _make_valid_ms(path: Path) -> Path:
    path.mkdir()
    (path / "table.dat").touch()
    for subtable in MS_REQUIRED_SUBTABLES:
        (path / subtable).mkdir()
        (path / subtable / "table.dat").touch()
    return path


def test_convert_context_cmd_uvfits():
    """Test command generation for UVFITS to MS conversion."""
    ctx = ConvertContext(input=Path("test.uvfits"))
    cmd = ctx.cmd[0]
    assert "importuvfits" in cmd[2]
    assert "test.uvfits" in cmd[2]
    assert "test.ms" in cmd[2]


def test_convert_context_cmd_mir():
    """Test command generation for Miriad to MS conversion."""
    ctx = ConvertContext(input=Path("test.mir"))
    cmd = ctx.cmd[0]
    assert "importmiriad" in cmd[2]
    assert "test.mir" in cmd[2]
    assert "test.ms" in cmd[2]


def test_convert_context_cmd_ms_no_output_dir(tmp_path):
    """Test command generation when input is already an MS and no output dir is specified."""
    ms_path = tmp_path / "test.ms"
    ms_path.mkdir()
    ctx = ConvertContext(input=ms_path)
    assert ctx.cmd == [[]]


@patch("needle.modules.needle_context.SubprocessExecContext.execute")
def test_convert_to_ms(mock_execute, tmp_path):
    """Test the execution of the format conversion to MS."""
    mock_execute.return_value = [MagicMock(stdout="done", stderr="")]
    input_path = tmp_path / "test.uvfits"
    input_path.touch()

    ctx = ConvertContext(input=input_path)
    assert not ctx.output.exists()  # ensure output doesn't exist so it runs

    result = convert_to_ms(ctx)
    assert result == tmp_path / "test.ms"
    assert mock_execute.called


@patch("needle.modules.needle_context.SubprocessExecContext.execute")
def test_convert_to_ms_replaces_incomplete_output(mock_execute, tmp_path):
    """An interrupted previous conversion must not be reused."""
    mock_execute.return_value = [MagicMock(stdout="done", stderr="")]
    input_path = tmp_path / "test.uvfits"
    input_path.touch()
    incomplete = tmp_path / "test.ms"
    incomplete.mkdir()
    (incomplete / "table.dat").touch()

    ctx = ConvertContext(input=input_path)
    result = convert_to_ms(ctx)

    assert result == incomplete
    assert mock_execute.called


@patch("needle.modules.needle_context.SubprocessExecContext.execute")
def test_convert_to_ms_rejects_incomplete_ms_input(mock_execute, tmp_path):
    incomplete = tmp_path / "test.ms"
    incomplete.mkdir()
    (incomplete / "table.dat").touch()

    with pytest.raises(ValueError, match="not a complete measurement set"):
        convert_to_ms(ConvertContext(input=incomplete))
    assert not mock_execute.called


@patch("needle.modules.needle_context.SubprocessExecContext.execute")
def test_convert_to_ms_reuses_valid_ms_output(mock_execute, tmp_path):
    input_path = tmp_path / "test.uvfits"
    input_path.touch()
    _make_valid_ms(tmp_path / "test.ms")

    result = convert_to_ms(ConvertContext(input=input_path))

    assert result == tmp_path / "test.ms"
    assert not mock_execute.called


# ---------------------------------------------------------------------
# ASKAPsoft calibration conversion tests
# ---------------------------------------------------------------------


def test_to_seconds_converts_days():
    assert np.allclose(ConvertCalibrationContext._to_seconds([1.0, 2.0], "d"), [86400.0, 172800.0])
    assert np.allclose(ConvertCalibrationContext._to_seconds([1.0, 2.0], "s"), [1.0, 2.0])


def test_to_seconds_rejects_unknown_units():
    with pytest.raises(ValueError, match="Unsupported TIME unit"):
        ConvertCalibrationContext._to_seconds([1.0], "h")


def test_bandpass_for_beam_selects_beam_and_splits_channels():
    nchan, nant, nbeam = 3, 2, 4
    # [channel*pol, antenna, beam, row], with polarisation varying fastest
    data = np.zeros((nchan * 2, nant, nbeam, 1), dtype=complex)
    valid = np.ones_like(data, dtype=bool)
    for c in range(nchan):
        for p in range(2):
            for a in range(nant):
                for b in range(nbeam):
                    data[c * 2 + p, a, b, 0] = complex(c + 10 * a + 100 * b, p)

    bp, bpv = ConvertCalibrationContext._bandpass_for_beam(data, valid, beam=2)

    assert bp.shape == (2, nchan, nant)
    assert bpv.shape == (2, nchan, nant)
    for p in range(2):
        for c in range(nchan):
            for a in range(nant):
                assert bp[p, c, a] == complex(c + 10 * a + 200, p)


def test_bandpass_for_beam_rejects_bad_shapes():
    with pytest.raises(ValueError, match="not divisible by 2"):
        ConvertCalibrationContext._bandpass_for_beam(np.zeros((3, 2, 2, 1)), np.ones((3, 2, 2, 1)), 0)
    with pytest.raises(ValueError, match="outside the BANDPASS beam axis"):
        ConvertCalibrationContext._bandpass_for_beam(np.zeros((4, 2, 2, 1)), np.ones((4, 2, 2, 1)), 2)


def test_gain_for_beam_uses_preferred_valid_plane():
    data = np.zeros((2, 3, 4, 2), dtype=complex)
    valid = np.zeros_like(data, dtype=bool)
    valid[:, :, 2, :] = True
    data[:, :, 2, :] = 7 + 1j

    gain, gain_valid = ConvertCalibrationContext._gain_for_beam(data, valid, preferred_beam=0)

    assert gain.shape == (2, 3, 2)
    assert gain_valid.shape == (2, 3, 2)
    assert np.all(gain == 7 + 1j)
    assert np.all(gain_valid)


def test_resample_bandpass():
    bp = np.ones((2, 4, 3), dtype=complex)
    bpv = np.ones((2, 4, 3), dtype=bool)
    out, outv = ConvertCalibrationContext._resample_bandpass(bp, bpv, 8)
    assert out.shape == (2, 8, 3)
    assert outv.shape == (2, 8, 3)
    assert np.allclose(out, 1)
    assert np.all(outv)


def test_convert_calibration_context_paths(tmp_path):
    bpcal = tmp_path / "calparameters.1934_bp.SB88980.tab"
    gcal = tmp_path / "beam00" / "calparameters.selfcal.B35.SB88999.B35.beam00.tab"
    target = tmp_path / "target.ms"
    cal = AskapSoftSolution(bpcal=bpcal, gcal=gcal, beam="00")
    ctx = ConvertCalibrationContext(cal=cal, tgt=target)

    assert ctx.bpcal_output == tmp_path / "beam00" / "calparameters.1934_bp.SB88980.beam00.bpcal"
    assert ctx.gcal_output == tmp_path / "beam00" / "calparameters.selfcal.B35.SB88999.B35.beam00.gcal"
    assert ctx.output.bpcal == ctx.bpcal_output
    assert ctx.output.gcal == ctx.gcal_output
    # The converted tables must still be discoverable by the beam matcher on a subsequent run.
    assert re.match(BPCAL_PATTERN, ctx.bpcal_output.name)
    assert re.match(GCAL_PATTERN, ctx.gcal_output.name)

    # The context is submitted directly to Dask, so only its output paths need to be stable.
    assert ctx.output.bpcal.parent == gcal.parent
    assert ctx.output.gcal.parent == gcal.parent


def test_convert_askapsoft_calibration_takes_context(tmp_path):
    """The module entry point accepts the same context object that is submitted to Dask."""
    bpcal = tmp_path / "bp.tab"
    gcal = tmp_path / "beam06" / "gain.tab"
    target = tmp_path / "target.ms"
    cal = AskapSoftSolution(bpcal=bpcal, gcal=gcal, beam="06")
    ctx = ConvertCalibrationContext(cal=cal, tgt=target, overwrite=True)

    # No CASA is available in the unit-test environment, so stop before reading any tables.
    with patch(
        "needle.modules.convert.ConvertCalibrationContext._read_calibration_column",
        side_effect=RuntimeError("stop"),
    ):
        with pytest.raises(RuntimeError, match="stop"):
            convert_askapsoft_calibration(ctx)
