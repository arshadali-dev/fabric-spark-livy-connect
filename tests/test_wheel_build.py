from copy import copy
from pathlib import Path
from zipfile import BadZipFile, ZipFile

import pytest

from hatch_build import canonicalize_wheel

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("creator_system", [0, 3])
def test_platform_headers_reproduce_exact_approved_wheel(
    tmp_path: Path, creator_system: int,
) -> None:
    wheels = list((ROOT / "dist").glob("fabric_spark_livy_connect-*.whl"))
    assert len(wheels) == 1
    expected = wheels[0].read_bytes()
    candidate = tmp_path / wheels[0].name
    with ZipFile(wheels[0]) as source, ZipFile(candidate, "w", compresslevel=6) as destination:
        for original in source.infolist():
            entry = copy(original)
            entry.create_system = creator_system
            destination.writestr(entry, source.read(original), compresslevel=6)
    assert (candidate.read_bytes() == expected) == (creator_system == 0)

    canonicalize_wheel(candidate)
    assert candidate.read_bytes() == expected
    canonicalize_wheel(candidate)
    assert candidate.read_bytes() == expected


def test_invalid_wheel_fails_without_overwriting_input(tmp_path: Path) -> None:
    candidate = tmp_path / "invalid.whl"
    original = b"not a wheel archive"
    candidate.write_bytes(original)
    with pytest.raises(BadZipFile):
        canonicalize_wheel(candidate)
    assert candidate.read_bytes() == original
