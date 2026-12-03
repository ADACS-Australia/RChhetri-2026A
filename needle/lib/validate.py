from pathlib import Path


MS_REQUIRED_SUBTABLES = ("ANTENNA", "FIELD", "OBSERVATION", "SPECTRAL_WINDOW")


def is_valid_ms(ms: Path) -> bool:
    """Check that a path is a complete-enough CASA measurement set to read metadata from.

    This deliberately checks for the main table and the sub-tables Needle relies on. It is a structural check, not a
    full CASA validation, and is used to avoid reusing partially-written measurement sets.

    :param ms: Path to check
    :returns: True if the measurement set structure is present
    """
    if ms.suffix != ".ms" or not ms.is_dir() or not (ms / "table.dat").is_file():
        return False
    return all((ms / subtable / "table.dat").is_file() for subtable in MS_REQUIRED_SUBTABLES)


def validate_path_ms(ms: Path) -> None:
    """Validate that Path is a measurement set

    :param ms: Path to the measurement set
    :raises TypeError: Raised if the supplied file is not a measurement set
    """
    if ms.suffix != ".ms":
        raise TypeError(f"Expected a measurement set, got {ms}")


def validate_path_fits(fits: Path) -> None:
    """Validate that Path is a fits file

    :param fits: Path to the measurement set
    :raises TypeError: Raised if the supplied file is not a fits file
    """
    if fits.suffix != ".fits":
        raise TypeError(f"Expected a fits file, got {fits}")
