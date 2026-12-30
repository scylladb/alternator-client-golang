"""Version metadata of these modules, matching the signed release commit.

Published tags keep the local `replace` of the shared module: Go ignores it in
dependencies, and without it neither the release PR nor main builds before the
new shared version is published.
"""

import re

import pipeline
from pipeline import REPOSITORY

BRANCH = "main"
# Release branches and the version file omit the leading "v" of the Go tags.
VERSION = pipeline.VERSION.removeprefix("v")
VERSION_FILE = "scripts/release/version"
MODULE = "github.com/scylladb/alternator-client-golang/"
SHARED = MODULE + "shared"


class VersionError(ValueError):
    pass


def tags(version):
    return [prefix + "v" + version for prefix in ("", "shared/", "sdkv1/", "sdkv2/")]


def current_version(source):
    """Return the last released version."""
    text = source.read(VERSION_FILE).decode()
    if not text.endswith("\n") or not re.fullmatch(VERSION, text[:-1]):
        raise VersionError(f"Expected one release version in {VERSION_FILE}.")
    return text[:-1]


def release_version(source):
    """The file always holds a released version; a release is a change of it."""
    return current_version(source)


def order(version):
    """Return a SemVer precedence key."""
    core, _, prerelease = version.partition("-")
    return (tuple(int(part) for part in core.split(".")), not prerelease,
            [(0, int(part), "") if part.isdigit() else (1, 0, part) for part in prerelease.split(".")])


def release_edits(source, version):
    current = current_version(source)
    if order(version) <= order(current):
        raise VersionError(f"Release version must be above {current}.")
    edits = {VERSION_FILE: (version + "\n").encode()}
    for path in ("sdkv1/go.mod", "sdkv2/go.mod"):
        text = source.read(path).decode()
        text, count = re.subn(r"(?m)^((?:require |\t)" + re.escape(SHARED) + r") v\S+$",
                              lambda match: match[1] + " v" + version, text)
        if count != 1 or f"\nreplace {SHARED} => ../shared\n" not in text:
            raise VersionError(f"{path} must require the shared module once and replace it with ../shared.")
        edits[path] = text.encode()
    return edits


def development_edits(source, version):
    raise VersionError("These modules have no development version: main keeps the last released version.")
