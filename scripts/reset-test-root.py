#!/usr/bin/env python3
"""Safely reset a disposable Granatum test directory.

The shell gates accept root overrides for CI and local debugging.  Recursive
deletion is centralized here so an empty, broad, symlinked, or accidentally
user-owned path can never reach ``shutil.rmtree``.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import tempfile


MARKER_SUFFIX = ".granatum-test-root.json"
FORMAT_VERSION = 1


class UnsafeRoot(ValueError):
    pass


def canonical_absolute(value: str, label: str) -> Path:
    if not value:
        raise UnsafeRoot(f"{label} is empty")
    raw = Path(value)
    if not raw.is_absolute():
        raise UnsafeRoot(f"{label} must be an absolute path: {value!r}")
    if ".." in raw.parts:
        raise UnsafeRoot(f"{label} must not contain '..': {value!r}")
    return raw.resolve(strict=False)


def reject_symlink_components(value: str, label: str) -> None:
    raw = Path(value)
    cursor = Path(raw.anchor)
    for component in raw.parts[1:]:
        cursor /= component
        if cursor.is_symlink():
            raise UnsafeRoot(f"{label} contains a symlink component: {cursor}")
        if not cursor.exists():
            break


def validate_target(value: str, project_value: str) -> tuple[Path, Path]:
    reject_symlink_components(project_value, "project root")
    project = canonical_absolute(project_value, "project root")
    if not project.is_dir() or project.is_symlink():
        raise UnsafeRoot(f"project root is not a real directory: {project}")
    target_raw = Path(value)
    reject_symlink_components(value, "test root")
    target = canonical_absolute(value, "test root")
    if target_raw.is_symlink():
        raise UnsafeRoot(f"test root must not be a symlink: {target_raw}")

    home = Path.home().resolve(strict=False)
    protected = {Path("/"), home, project, *project.parents}
    if target in protected:
        raise UnsafeRoot(f"refusing to reset protected path: {target}")
    # Reject filesystem roots and one-component top-level directories. A CI
    # checkout may itself be `/work`, so its direct `.test-*` child is valid.
    if len(target.parts) < 3:
        raise UnsafeRoot(f"test root is too shallow for recursive deletion: {target}")
    return target, project


def marker_payload(target: Path, project: Path, purpose: str) -> dict[str, object]:
    return {
        "format_version": FORMAT_VERSION,
        "path": str(target),
        "project": str(project),
        "purpose": purpose,
    }


def marker_path(target: Path) -> Path:
    # Keep the ownership marker beside the disposable directory. The directory
    # itself must remain empty so product startup can prove it is not adopting
    # unlabelled database state.
    return target.parent / f"{target.name}{MARKER_SUFFIX}"


def read_marker(target: Path) -> dict[str, object] | None:
    marker = marker_path(target)
    if not marker.exists():
        return None
    if marker.is_symlink() or not marker.is_file():
        raise UnsafeRoot(f"test-root marker is not a regular file: {marker}")
    try:
        value = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise UnsafeRoot(f"invalid test-root marker {marker}: {error}") from error
    if not isinstance(value, dict):
        raise UnsafeRoot(f"invalid test-root marker object: {marker}")
    if set(value) != {"format_version", "path", "project", "purpose"} or not all(
        isinstance(value.get(name), str) for name in ("path", "project", "purpose")
    ):
        raise UnsafeRoot(f"invalid test-root marker schema: {marker}")
    return value


def reset_root(
    value: str,
    project_value: str,
    default_value: str,
    purpose: str,
) -> Path:
    if not purpose or len(purpose) > 128:
        raise UnsafeRoot("purpose must contain 1..128 characters")
    target, project = validate_target(value, project_value)
    expected_default, default_project = validate_target(default_value, project_value)
    if default_project != project or expected_default.parent != project:
        raise UnsafeRoot("the expected default must be a direct child of the project root")
    expected = marker_payload(target, project, purpose)
    observed = read_marker(target)
    if observed is not None:
        if target == expected_default:
            # The same checkout may be mounted at `/work` in a container and
            # at another absolute path on the host. The exact code-owned
            # default remains safe, but its purpose/version may never change.
            if (
                observed.get("format_version") != FORMAT_VERSION
                or observed.get("purpose") != purpose
            ):
                raise UnsafeRoot(
                    f"test-root marker does not match this invocation: {target}"
                )
        elif observed != expected:
            raise UnsafeRoot(f"test-root marker does not match this invocation: {target}")

    if target.exists():
        if target.is_symlink() or not target.is_dir():
            raise UnsafeRoot(f"test root is not a real directory: {target}")
        # A checkout may contain output created before markers were introduced.
        # Only the exact, code-owned default receives this one-time allowance.
        if observed is None and target != expected_default:
            raise UnsafeRoot(
                f"refusing to delete unmarked custom test root: {target}; "
                f"remove it manually once or add a valid adjacent marker"
            )
        shutil.rmtree(target)

    target.mkdir(parents=True, exist_ok=False)
    marker = marker_path(target)
    marker.write_text(
        json.dumps(expected, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    return target


def self_test() -> None:
    with tempfile.TemporaryDirectory(prefix="granatum-root-safety-") as temporary:
        workspace = Path(temporary).resolve()
        project = workspace / "project" / "repo"
        project.mkdir(parents=True)
        default = project / ".test-state"

        default.mkdir()
        reset_root(str(default), str(project), str(default), "default")
        assert read_marker(default) == marker_payload(default, project, "default")
        remapped = marker_payload(default, project, "default")
        remapped["path"] = "/work/.test-state"
        remapped["project"] = "/work"
        marker_path(default).write_text(json.dumps(remapped), encoding="utf-8")
        reset_root(str(default), str(project), str(default), "default")

        custom = workspace / "external" / "custom-root"
        custom.mkdir(parents=True)
        try:
            reset_root(str(custom), str(project), str(default), "custom")
        except UnsafeRoot as error:
            assert "unmarked custom" in str(error)
        else:
            raise AssertionError("unmarked custom root was accepted")

        fresh = workspace / "external" / "fresh-root"
        reset_root(str(fresh), str(project), str(default), "fresh")
        assert read_marker(fresh) == marker_payload(fresh, project, "fresh")
        try:
            reset_root(str(fresh), str(project), str(default), "wrong-purpose")
        except UnsafeRoot as error:
            assert "marker does not match" in str(error)
        else:
            raise AssertionError("mismatched marker was accepted")

        for protected in ("/", str(Path.home()), str(project), str(project.parent)):
            try:
                validate_target(protected, str(project))
            except UnsafeRoot:
                pass
            else:
                raise AssertionError(f"protected path was accepted: {protected}")
        try:
            validate_target("relative-root", str(project))
        except UnsafeRoot as error:
            assert "absolute" in str(error)
        else:
            raise AssertionError("relative test root was accepted")

        link = workspace / "external" / "link"
        link.symlink_to(fresh, target_is_directory=True)
        try:
            validate_target(str(link), str(project))
        except UnsafeRoot:
            pass
        else:
            raise AssertionError("symlink test root was accepted")


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--project")
    parser.add_argument("--default")
    parser.add_argument("--purpose")
    parser.add_argument("root", nargs="?")
    result = parser.parse_args()
    if not result.self_test and not all(
        (result.project, result.default, result.purpose, result.root)
    ):
        parser.error("reset requires --project, --default, --purpose, and root")
    return result


def main() -> int:
    args = arguments()
    if args.self_test:
        self_test()
    else:
        reset_root(args.root, args.project, args.default, args.purpose)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except UnsafeRoot as error:
        raise SystemExit(f"reset-test-root.py: {error}") from error
