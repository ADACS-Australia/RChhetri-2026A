import pytest
from pathlib import Path
from needle.lib.validate import MS_REQUIRED_SUBTABLES, is_valid_ms, validate_path_ms, validate_path_fits


def _make_ms(path: Path) -> Path:
    path.mkdir()
    (path / "table.dat").touch()
    for subtable in MS_REQUIRED_SUBTABLES:
        (path / subtable).mkdir()
        (path / subtable / "table.dat").touch()
    return path


def test_validate_path_ms():
    """Test validation of Measurement Set file paths."""
    validate_path_ms(Path("test.ms"))

    with pytest.raises(TypeError, match="Expected a measurement set"):
        validate_path_ms(Path("test.fits"))

    with pytest.raises(TypeError, match="Expected a measurement set"):
        validate_path_ms(Path("test"))


def test_validate_path_fits():
    """Test validation of FITS file paths."""
    validate_path_fits(Path("test.fits"))

    with pytest.raises(TypeError, match="Expected a fits file"):
        validate_path_fits(Path("test.ms"))

    with pytest.raises(TypeError, match="Expected a fits file"):
        validate_path_fits(Path("test"))


def test_is_valid_ms(tmp_path):
    assert is_valid_ms(_make_ms(tmp_path / "valid.ms"))

    missing_subtable = _make_ms(tmp_path / "missing.ms")
    (missing_subtable / "SPECTRAL_WINDOW" / "table.dat").unlink()
    assert not is_valid_ms(missing_subtable)

    no_root_table = tmp_path / "no_root.ms"
    no_root_table.mkdir()
    assert not is_valid_ms(no_root_table)

    assert not is_valid_ms(tmp_path / "not_an_ms.fits")
