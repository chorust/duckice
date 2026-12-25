#!/usr/bin/env python3
"""Render the pinned DuckDB matrix and package its verified builds."""

import argparse
import gzip
import hashlib
import json
import re
import shutil
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile


RUNNERS = {
    "linux_arm64": "ubuntu-24.04-arm",
    "linux_amd64": "ubuntu-24.04",
    "osx_arm64": "macos-15",
}
EXTENSION = "duckice.duckdb_extension"
RUNTIMES = Path(__file__).with_name("duckdb-runtimes.json")


def checksum(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def assemble(args: argparse.Namespace, runtimes: list[dict[str, str]]) -> None:
    if not re.fullmatch(r"v\d+\.\d+\.\d+(?:-[A-Za-z0-9.-]+)?", args.tag):
        raise ValueError(f"Invalid release tag: {args.tag}")
    if not re.fullmatch(r"[a-f0-9]{40}", args.commit):
        raise ValueError(f"Expected a full source commit SHA, got {args.commit!r}")

    pairs = {f"duckice-{row['version']}-{row['platform']}": row for row in runtimes}
    found = {path.name for path in args.candidates.iterdir() if path.is_dir()}
    if found != pairs.keys():
        missing = sorted(pairs.keys() - found)
        unexpected = sorted(found - pairs.keys())
        raise ValueError(f"Release matrix mismatch. Missing: {missing}. Unexpected: {unexpected}.")

    verified = []
    for name, row in pairs.items():
        candidate = args.candidates / name
        if (candidate / "source-commit").read_text().strip() != args.commit:
            raise ValueError(f"{name} was built from a different source commit")
        binary = candidate / EXTENSION
        digest = checksum(binary)
        if digest != (candidate / "extension.sha256").read_text().strip():
            raise ValueError(f"Checksum mismatch for {binary}")
        verified.append((row, binary, digest))

    args.output.mkdir(parents=True, exist_ok=True)
    if any(args.output.iterdir()):
        raise ValueError(f"Expected an empty output directory: {args.output}")
    manifest = {"extension": "duckice", "extension_tag": args.tag, "source_commit": args.commit}
    combinations = []
    for row, binary, digest in verified:
        version = row["version"]
        platform = row["platform"]
        name = f"duckice-{args.tag}-duckdb-{version}-{platform}"
        with (args.output / f"{name}.duckdb_extension.gz").open("wb") as output:
            with gzip.GzipFile(filename="", mode="wb", fileobj=output, mtime=0) as archive:
                with binary.open("rb") as source:
                    shutil.copyfileobj(source, archive)
        with ZipFile(args.output / f"{name}.zip", "w", ZIP_DEFLATED) as archive:
            archive.write(binary, EXTENSION)
        combinations.append({
            **manifest,
            "duckdb_version": version,
            "duckdb_source_commit": row["source_commit"],
            "platform": platform,
            "signed": False,
            "extension_sha256": digest,
        })

    (args.output / "manifest.json").write_text(json.dumps({**manifest, "combinations": combinations}, indent=2) + "\n")
    files = sorted(args.output.iterdir())
    (args.output / "SHA256SUMS").write_text("".join(f"{checksum(path)}  {path.name}\n" for path in files))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("matrix", help="Print the GitHub Actions job matrix as JSON")
    release = commands.add_parser("assemble", help="Package one verified binary for each matrix row")
    release.add_argument("--tag", required=True)
    release.add_argument("--commit", required=True)
    release.add_argument("--candidates", required=True, type=Path)
    release.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    runtimes = [
        {
            "version": row["version"],
            "source_commit": row["source_commit"],
            "platform": platform,
            "runner": runner,
            **row["platforms"][platform],
        }
        for row in json.loads(RUNTIMES.read_text())
        for platform, runner in RUNNERS.items()
    ]
    if args.command == "matrix":
        print(json.dumps({"include": runtimes}, separators=(",", ":")))
        return
    try:
        assemble(args, runtimes)
    except (OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
