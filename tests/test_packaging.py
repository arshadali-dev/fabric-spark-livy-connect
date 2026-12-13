import re
import shutil
import subprocess
import tomllib
from importlib import import_module, metadata
from importlib.util import find_spec
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import pytest
from packaging.requirements import Requirement


def test_distribution_has_no_demo_application() -> None:
    root = Path(__file__).resolve().parents[1]
    metadata = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    assert "fabric-spark-livy-connect-demo" not in metadata["project"].get("scripts", {})
    assert not root.joinpath("src", "fabric", "spark", "livy", "connect", "demo.py").exists()


def test_distribution_keeps_implicit_namespaces_and_pinned_client_dependency() -> None:
    root = Path(__file__).resolve().parents[1]
    metadata = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    dependencies = {
        item.name: item for value in metadata["project"]["dependencies"]
        for item in [Requirement(value)]
    }
    assert metadata["project"]["name"] == "fabric-spark-livy-connect"
    assert str(dependencies["pyspark-client"].specifier) == "==4.1.1"
    assert not {"pyspark", "databricks-connect"} & dependencies.keys()
    assert metadata["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"] == ["src/fabric"]
    assert not (root / "src" / "fabric" / "__init__.py").exists()
    assert not (root / "src" / "fabric" / "spark" / "__init__.py").exists()
    assert not (root / "src" / "fabric" / "spark" / "livy" / "__init__.py").exists()
    for namespace in ("fabric", "fabric.spark", "fabric.spark.livy"):
        spec = find_spec(namespace)
        assert spec is not None
        assert spec.origin is None
        assert spec.submodule_search_locations is not None


def test_renamed_distribution_exposes_only_the_new_package() -> None:
    from fabric.spark.livy.connect import FabricSparkSession, __version__

    project = tomllib.loads(
        (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]
    assert metadata.version("fabric-spark-livy-connect") == project["version"]
    assert __version__ == project["version"]
    assert FabricSparkSession.__module__ == "fabric.spark.livy.connect.session"
    assert find_spec("fabric.spark.connect") is None


def test_every_package_module_imports_under_the_new_namespace() -> None:
    package = import_module("fabric.spark.livy.connect")
    assert package.__file__ is not None
    modules = sorted(Path(package.__file__).parent.glob("*.py"))
    assert len(modules) == 23
    for module in modules:
        if module.stem != "__init__":
            assert import_module(f"fabric.spark.livy.connect.{module.stem}") is not None


@pytest.mark.parametrize("document", ["README.md", "RELEASE.md"])
def test_documented_install_versions_match_package(document: str) -> None:
    root = Path(__file__).resolve().parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    versions = re.findall(
        r"fabric[-_]spark[-_]livy[-_]connect(?:==|-)([0-9][A-Za-z0-9.]*)",
        (root / document).read_text(encoding="utf-8"),
    )
    assert versions
    assert set(versions) == {project["version"]}


@pytest.mark.parametrize("relative", [
    "examples/high_concurrency.py", "examples/high_concurrency_extended.py",
    "tools/log_dashboard.py", "tools/log_dashboard.html",
    "tests/test_live_hc.py", ".env.example", ".vscode/tasks.json", "hatch_build.py",
    "docs/installation.md", "docs/api-guide.md", "docs/advanced-usage.md", "docs/sessions.md",
    "docs/troubleshooting.md", "docs/development.md", "docs/examples.md",
])
def test_source_distribution_includes_runnable_examples_and_tool_assets(relative: str) -> None:
    root = Path(__file__).resolve().parents[1]
    metadata = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    included = metadata["tool"]["hatch"]["build"]["targets"]["sdist"]["only-include"]
    target = root.joinpath(*relative.split("/"))
    assert target.is_file()
    assert any(
        target == root.joinpath(*entry.split("/"))
        or target.is_relative_to(root.joinpath(*entry.split("/")))
        for entry in included
    )
    assert not {".env", "logs", ".venv", "oss", "presentations", "specs"} & set(included)


def test_wheel_build_uses_canonical_archive_hook() -> None:
    root = Path(__file__).resolve().parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    wheel = project["tool"]["hatch"]["build"]["targets"]["wheel"]
    assert wheel["hooks"]["custom"] == {"path": "hatch_build.py"}


@pytest.mark.skipif(shutil.which("git") is None, reason="Git is required to test archive policy")
def test_git_archive_excludes_private_specs_but_keeps_public_assets(tmp_path: Path) -> None:
    root = Path(__file__).resolve().parents[1]
    (tmp_path / ".gitattributes").write_bytes((root / ".gitattributes").read_bytes())
    for relative in (
        "README.md", "docs/api-guide.md", "presentations/overview.pdf",
        "specs/spec.md", "specs/checklists/requirements.md",
    ):
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"fixture\n")

    def git(*args: str) -> bytes:
        return subprocess.run(
            ["git", "-C", str(tmp_path), *args], check=True, capture_output=True,
        ).stdout

    git("init", "--quiet")
    git("add", ".gitattributes", "README.md", "docs", "presentations", "specs")
    tree = git("write-tree").decode("ascii").strip()
    with ZipFile(BytesIO(git("archive", "--format=zip", tree))) as archive:
        files = {name for name in archive.namelist() if not name.endswith("/")}
    assert files == {
        ".gitattributes", "README.md", "docs/api-guide.md", "presentations/overview.pdf",
    }


@pytest.mark.parametrize("target", [
    "examples/batch_analytics.py", "LICENSE", "SUPPORT.md", ".vscode/launch.json",
    "docs/installation.md#authentication", "docs/api-guide.md#batch-writes",
    "presentations/fabric-spark-livy-connect/Fabric-Spark-Livy-Connect.pdf",
    "presentations/fabric-spark-livy-connect/README.md",
    "#get-started", "https://learn.microsoft.com/en-us/fabric/",
])
def test_pypi_readme_links_use_versioned_public_urls(target: str) -> None:
    project = tomllib.loads(
        (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    )
    assert project["project"]["dynamic"] == ["readme"]
    hook = project["tool"]["hatch"]["metadata"]["hooks"]["fancy-pypi-readme"]
    assert hook["content-type"] == "text/markdown"
    assert hook["fragments"] == [{"path": "README.md"}]
    text = f"[link]({target})"
    for substitution in hook["substitutions"]:
        text = re.sub(substitution["pattern"], substitution["replacement"], text)
    text = text.replace("$HFPR_VERSION", project["project"]["version"])
    expected = target if target.startswith(("#", "https:")) else (
        f"{project['project']['urls']['Repository']}/blob/v"
        f"{project['project']['version']}/{target}"
    )
    assert text == f"[link]({expected})"


def test_pypi_metadata_has_preview_status_license_and_support_urls() -> None:
    project = tomllib.loads(
        (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]
    assert project["license"] == "MIT"
    assert project["license-files"] == ["LICENSE"]
    assert "Development Status :: 3 - Alpha" in project["classifiers"]
    for key in ("Documentation", "Repository", "Issues", "Changelog", "Security"):
        assert project["urls"][key].startswith("https://github.com/")


@pytest.mark.parametrize("target", ["wheel", "sdist"])
def test_build_uses_metadata_supported_by_publication_tools(target: str) -> None:
    config = tomllib.loads(
        (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    )
    assert config["tool"]["hatch"]["build"]["targets"][target]["core-metadata-version"] == "2.4"


@pytest.mark.parametrize("name,affected,fixed", [
    ("urllib3", "2.7.0", "2.8.0"),
    ("pyjwt", "2.14.0", "2.15.0"),
])
def test_dependency_security_floors_exclude_known_affected_versions(
    name: str, affected: str, fixed: str,
) -> None:
    project = tomllib.loads(
        (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]
    dependencies = {
        requirement.name.lower(): requirement
        for requirement in map(Requirement, project["dependencies"])
    }
    assert affected not in dependencies[name].specifier
    assert fixed in dependencies[name].specifier


def test_sdk_is_an_optional_exact_version_dependency() -> None:
    project = tomllib.loads(
        (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]
    assert "microsoft-fabric-livy" not in {
        Requirement(value).name for value in project["dependencies"]
    }
    assert project["optional-dependencies"]["sdk"] == ["microsoft-fabric-livy==0.1.0.dev2"]


def test_readme_manual_install_links_and_installs_both_pinned_wheels() -> None:
    root = Path(__file__).resolve().parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    sdk = Requirement(project["optional-dependencies"]["sdk"][0])
    sdk_version = next(iter(sdk.specifier)).version
    wheels = [
        f"microsoft_fabric_livy-{sdk_version}-py3-none-any.whl",
        f"fabric_spark_livy_connect-{project['version']}-py3-none-any.whl",
    ]
    readme = (root / "README.md").read_text(encoding="utf-8")
    positions = []
    for wheel in wheels:
        assert f"(dist/{wheel})" in readme
        positions.append(readme.index(f"-m pip install .\\{wheel}"))
    assert positions[0] < positions[1]
    assert "(dist/SHA256SUMS)" in readme
