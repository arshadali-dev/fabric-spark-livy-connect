"""Keep wheel archive metadata identical across build platforms."""

from __future__ import annotations

from copy import copy
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, Any
from zipfile import ZipFile

if TYPE_CHECKING:
    from hatchling.builders.hooks.plugin.interface import BuildHookInterface


def canonicalize_wheel(path: Path) -> None:
    output = BytesIO()
    with ZipFile(path) as source, ZipFile(output, "w", compresslevel=6) as destination:
        destination.comment = source.comment
        for original in source.infolist():
            entry = copy(original)
            # Preserve the approved Windows-built handoff's ZIP creator identifier.
            entry.create_system = 0
            destination.writestr(entry, source.read(original), compresslevel=6)
    path.write_bytes(output.getvalue())


def get_build_hook() -> type[BuildHookInterface]:
    # Hatchling is a build-only dependency, not required to test the archive function.
    from hatchling.builders.hooks.plugin.interface import BuildHookInterface

    class CanonicalWheelHook(BuildHookInterface):
        def finalize(
            self, version: str, build_data: dict[str, Any], artifact_path: str,
        ) -> None:
            canonicalize_wheel(Path(artifact_path))

    return CanonicalWheelHook
