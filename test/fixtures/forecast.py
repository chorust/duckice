"""Native Icechunk v2 forecast fixture.

API: ``build_repository(path: str | Path) -> dict`` writes ``repository/``
(two snapshots), ``variants/*/`` (seven separate repositories),
``expectations.json``, ``physical_intervals.json`` and ``manifest.json``.
``check_repository(path: str | Path) -> None`` reopens them and compares data.

Run ``python3 test/fixtures/forecast.py --check [--output-dir DIR]`` to build
if needed and self-check ``test/fixtures/generated/forecast``. To serve a repo,
make ``objects`` map relative object paths (such as ``snapshots/<id>``) to bytes,
then use ``HttpsServer(objects)`` and
``icechunk.Storage.new_http(server.base_url + "/objects")``. Trust
``server.ca_certificate_path``. This module itself makes no network requests.
"""

from __future__ import annotations

import argparse
import json
import math
import struct
from pathlib import Path
from typing import Any


INIT_TIMES = (1735689600, 1735693200)
LEAD_TIMES = tuple(range(0, 12601, 1800))
LATITUDES = (2.0, 1.0, 0.0, -1.0, -2.0)
LONGITUDES = (-3.0, -2.0, -1.0, 0.0, 1.0, 2.0)
SHAPE = (2, 8, 5, 6)
CHUNKS = (1, 4, 3, 3)
MULTI_CHUNK_SHARD = (1, 4, 3, 6)


def _libraries() -> tuple[Any, Any, Any, Any]:
    import icechunk
    import numpy as np
    import zarr
    from zarr.codecs import BloscCodec

    versions = (icechunk.__version__, zarr.__version__, np.__version__)
    if versions[:2] != ("2.4.2", "3.4.2"):
        raise RuntimeError(f"fixture requires icechunk 2.4.2 / zarr 3.4.2, found {versions}")
    return icechunk, zarr, np, BloscCodec


def _values(snapshot: int):
    _, _, np, _ = _libraries()
    data = np.arange(math.prod(SHAPE), dtype="float32").reshape(SHAPE)
    data[0, 3, 0, 0] = np.nan
    if snapshot == 1:
        data[1] += np.float32(1000)
        data[0, 0, 0, 0] = np.nan
    return data


def _chunk_ids(storage: Any) -> set[str]:
    return {key.rsplit("/", 1)[-1] for key, _ in storage.list_objects(prefix="chunks")}


def _new_repo(path: Path):
    icechunk, _, _, _ = _libraries()
    config = icechunk.RepositoryConfig.default()
    config.inline_chunk_threshold_bytes = 0
    storage = icechunk.local_filesystem_storage(str(path))
    repo = icechunk.Repository.create(
        storage, config=config, spec_version=icechunk.SpecVersion.v2
    )
    return repo, storage, repo.writable_session(branch="main")


def _add_coordinates(group: Any, *, bad_coordinate: bool = False) -> None:
    _, _, np, BloscCodec = _libraries()
    # Units and calendar follow the public sample exactly (research.md matrix):
    # init_time is int64 seconds since 1970-01-01 proleptic_gregorian, lead_time
    # is float64 seconds, latitude/longitude are degree_north/degree_east. Each
    # coordinate carries its own dimension name, as the reader requires.
    coordinates = (
        ("init_time", np.asarray(INIT_TIMES, dtype="int64"), "seconds since 1970-01-01", "proleptic_gregorian"),
        ("lead_time", np.asarray(LEAD_TIMES, dtype="float64"), "seconds", None),
        ("latitude", np.asarray(LATITUDES, dtype="float64"), "degree_north", None),
        ("longitude", np.asarray(LONGITUDES, dtype="float64"), "degree_east", None),
    )
    for name, values, units, calendar in coordinates:
        if bad_coordinate and name == "latitude":
            values[2] = np.nan
        attributes = {"units": units}
        if calendar is not None:
            attributes["calendar"] = calendar
        array = group.create_array(
            name,
            shape=values.shape,
            dtype=values.dtype,
            chunks=values.shape,
            compressors=[BloscCodec(cname="zstd", clevel=3, shuffle="shuffle", typesize=8)],
            attributes=attributes,
            dimension_names=(name,),
        )
        array[:] = values


def _add_variable(
    group: Any,
    data: Any,
    *,
    unknown_codec: bool = False,
    scale_factor: bool = False,
    add_offset: bool = False,
    sharded: bool = True,
    index_location: str = "end",
    missing_chunk: bool = False,
    shard_shape: tuple[int, ...] = CHUNKS,
) -> None:
    from zarr.codecs import GzipCodec

    _, _, _, BloscCodec = _libraries()
    attributes: dict[str, Any] = {"units": "degree_Celsius"}
    if scale_factor:
        attributes["scale_factor"] = 2.0
    if add_offset:
        attributes["add_offset"] = 25.0
    compressors = [GzipCodec(level=5)] if unknown_codec else [
        BloscCodec(cname="zstd", clevel=3, shuffle="shuffle", typesize=4)
    ]
    array = group.create_array(
        "temperature_2m",
        shape=SHAPE,
        dtype="float32",
        shards={"shape": shard_shape, "index_location": index_location} if sharded else None,
        chunks=CHUNKS,
        compressors=compressors,
        fill_value=math.nan,
        attributes=attributes,
        dimension_names=("init_time", "lead_time", "latitude", "longitude"),
    )
    if missing_chunk:
        for i0 in range(0, SHAPE[0], CHUNKS[0]):
            for i1 in range(0, SHAPE[1], CHUNKS[1]):
                for i2 in range(0, SHAPE[2], CHUNKS[2]):
                    for i3 in range(0, SHAPE[3], CHUNKS[3]):
                        if (i0, i1, i2, i3) == (0, 0, 0, CHUNKS[3]):
                            continue
                        selection = (
                            slice(i0, min(i0 + CHUNKS[0], SHAPE[0])),
                            slice(i1, min(i1 + CHUNKS[1], SHAPE[1])),
                            slice(i2, min(i2 + CHUNKS[2], SHAPE[2])),
                            slice(i3, min(i3 + CHUNKS[3], SHAPE[3])),
                        )
                        array[selection] = data[selection]
    else:
        array[:] = data


def _write_rows(path: Path, rows: list[dict[str, Any]]) -> None:
    path.write_text(json.dumps(rows, indent=2, sort_keys=True, allow_nan=False) + "\n")


def _expected_rows(snapshot_id: str, data: Any) -> list[dict[str, Any]]:
    rows = []
    for init_index, init_time in enumerate(INIT_TIMES):
        for lead_index, lead_time in enumerate(LEAD_TIMES):
            value = float(data[init_index, lead_index, 2, 3])
            rows.append({
                "snapshot_id": snapshot_id,
                "init_time": init_time,
                "lead_time_sec": lead_time,
                "latitude": 0.0,
                "longitude": 0.0,
                "value": None if math.isnan(value) else value,
            })
    return rows


def _classified_intervals(
    repo_path: Path,
    coordinate_ids: set[str],
    variable_ids: set[str],
    *,
    sharded: bool = True,
    index_location: str = "end",
    shard_shape: tuple[int, ...] = CHUNKS,
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for file_path in sorted(p for p in repo_path.rglob("*") if p.is_file()):
        key = file_path.relative_to(repo_path).as_posix()
        body = file_path.read_bytes()
        size = len(body)
        intervals: list[dict[str, Any]]
        if key.startswith("chunks/"):
            object_id = file_path.name
            if object_id in coordinate_ids:
                intervals = [{"start": 0, "end": size, "category": "coordinate_chunk"}]
            elif object_id in variable_ids and not sharded:
                intervals = [{"start": 0, "end": size, "category": "variable_chunk"}]
            elif object_id in variable_ids:
                entry_count = math.prod(outer // inner for outer, inner in zip(shard_shape, CHUNKS))
                index_size = 16 * entry_count + 4  # one offset/length pair per inner chunk plus CRC32C
                if size < index_size:
                    raise RuntimeError(f"variable shard is shorter than its index: {key}")
                index_start = 0 if index_location == "start" else size - index_size
                encoded_ranges = [{"start": index_start, "end": index_start + index_size, "category": "index"}]
                for inner_chunk in range(entry_count):
                    offset, length = struct.unpack_from("<QQ", body, index_start + 16 * inner_chunk)
                    if (offset, length) == (2**64 - 1, 2**64 - 1):
                        continue  # Zarr sentinel for a missing inner chunk
                    if length == 0 or offset + length > size:
                        raise RuntimeError(f"invalid inner chunk range in {key}: {offset}+{length}")
                    encoded_ranges.append({"start": offset, "end": offset + length,
                                           "category": "variable_chunk", "inner_chunk": inner_chunk})
                intervals = []
                cursor = 0
                for interval in sorted(encoded_ranges, key=lambda interval: interval["start"]):
                    if cursor < interval["start"]:
                        intervals.append({"start": cursor, "end": interval["start"], "category": "padding"})
                    intervals.append(interval)
                    cursor = interval["end"]
                if cursor < size:
                    intervals.append({"start": cursor, "end": size, "category": "padding"})
            else:
                raise RuntimeError(f"unclassified native chunk object: {key}")
        elif key.startswith(("snapshots/", "transactions/")):
            intervals = [{"start": 0, "end": size, "category": "snapshot_transaction"}]
        elif key.startswith("manifests/"):
            intervals = [{"start": 0, "end": size, "category": "manifest"}]
        else:
            intervals = [{"start": 0, "end": size, "category": "repo_metadata"}]
        cursor = 0
        for interval in intervals:
            if interval["start"] != cursor or interval["end"] < interval["start"]:
                raise RuntimeError(f"intervals do not partition {key} at byte {cursor}")
            cursor = interval["end"]
        if cursor != size:
            raise RuntimeError(f"intervals cover {cursor} of {size} bytes in {key}")
        records.append({"object": key, "size_bytes": size, "intervals": intervals})
    if coordinate_ids & variable_ids:
        raise RuntimeError("coordinate and variable chunk IDs overlap")
    if not coordinate_ids or not variable_ids:
        raise RuntimeError("expected non-inline coordinate and variable chunks")
    found_chunks = {
        record["object"].removeprefix("chunks/")
        for record in records if record["object"].startswith("chunks/")
    }
    if found_chunks != coordinate_ids | variable_ids:
        raise RuntimeError("physical chunk objects differ from the tracked chunk IDs")
    return records


def _build_variant(path: Path, kind: str) -> tuple[str, set[str], set[str]]:
    _, zarr, _, _ = _libraries()
    repo, storage, session = _new_repo(path)
    group = zarr.open_group(store=session.store, mode="a")
    _add_coordinates(group, bad_coordinate=(kind == "bad_coordinate"))
    coordinate_ids = _chunk_ids(storage)
    _add_variable(
        group,
        _values(0),
        unknown_codec=(kind == "unknown_outer_codec"),
        scale_factor=(kind == "scale_factor"),
        add_offset=(kind == "add_offset"),
        sharded=(kind != "plain_b4"),
        index_location="start" if kind == "sharded_b4_index_start" else "end",
        missing_chunk=(kind == "legal_missing_chunk"),
        shard_shape=MULTI_CHUNK_SHARD if kind == "multi_chunk_shard" else CHUNKS,
    )
    variable_ids = _chunk_ids(storage) - coordinate_ids
    snapshot_id = session.commit(f"forecast fixture variant: {kind}")
    return snapshot_id, coordinate_ids, variable_ids


def build_repository(path: str | Path) -> dict[str, Any]:
    """Build the two-snapshot repository, invalid variants and manifests below path."""
    _, zarr, _, _ = _libraries()
    output = Path(path)
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise FileExistsError(f"output directory must be empty: {output}")

    repo_path = output / "repository"
    repo, storage, session = _new_repo(repo_path)
    group = zarr.open_group(store=session.store, mode="a")
    _add_coordinates(group)
    coordinate_ids = _chunk_ids(storage)
    first_data = _values(0)
    _add_variable(group, first_data)
    variable_ids = _chunk_ids(storage) - coordinate_ids
    first_id = session.commit("forecast fixture snapshot 1")
    first_main_repo_object = output / "repo-object-main-first"
    first_main_repo_object.write_bytes((repo_path / "repo").read_bytes())

    second_data = _values(1)
    next_session = repo.writable_session(branch="main")
    next_group = zarr.open_group(store=next_session.store, mode="a")
    next_group["temperature_2m"][:] = second_data
    variable_ids |= _chunk_ids(storage) - coordinate_ids - variable_ids
    second_id = next_session.commit("forecast fixture snapshot 2")

    variants: dict[str, dict[str, str]] = {}
    interval_repositories: dict[str, list[dict[str, Any]]] = {
        "repository": _classified_intervals(repo_path, coordinate_ids, variable_ids)
    }
    for kind in ("plain_b4", "sharded_b4_index_start", "multi_chunk_shard", "legal_missing_chunk", "unknown_outer_codec", "scale_factor", "add_offset", "bad_coordinate"):
        variant_path = output / "variants" / kind
        snapshot_id, coord_ids, var_ids = _build_variant(variant_path, kind)
        variants[kind] = {
            "repository": variant_path.relative_to(output).as_posix(),
            "snapshot_id": snapshot_id,
        }
        interval_repositories[variants[kind]["repository"]] = _classified_intervals(
            variant_path,
            coord_ids,
            var_ids,
            sharded=(kind != "plain_b4"),
            index_location="start" if kind == "sharded_b4_index_start" else "end",
            shard_shape=MULTI_CHUNK_SHARD if kind == "multi_chunk_shard" else CHUNKS,
        )

    expectations = {
        "point": {"latitude": 0.0, "longitude": 0.0},
        "variable": "temperature_2m",
        "rows": _expected_rows(first_id, first_data) + _expected_rows(second_id, second_data),
    }
    _write_rows(output / "expectations.json", expectations)
    intervals_path = output / "physical_intervals.json"
    intervals_path.write_text(
        json.dumps({"repositories": interval_repositories}, indent=2, sort_keys=True) + "\n"
    )
    manifest: dict[str, Any] = {
        "format": "duckice-forecast-fixture-v1",
        "versions": {
            "icechunk": "2.4.2",
            "zarr": "3.4.2",
            "numpy": _libraries()[2].__version__,
        },
        "repository": "repository",
        "repo_object_main_first": "repo-object-main-first",
        "snapshot_ids": {"first": first_id, "second": second_id},
        "shape": list(SHAPE),
        "chunks": list(CHUNKS),
        "index_location": "end",
        "edge_chunk_coordinates": [[1, 1, 1, 1]],
        "non_inline_chunk_objects": {
            "coordinates": len(coordinate_ids), "variable": len(variable_ids)
        },
        "coordinates": {
            "init_time": list(INIT_TIMES),
            "lead_time": list(LEAD_TIMES),
            "latitude": list(LATITUDES),
            "longitude": list(LONGITUDES),
        },
        "variable": "temperature_2m",
        "units": "degree_Celsius",
        "variants": variants,
        "expectations": "expectations.json",
        "physical_intervals": "physical_intervals.json",
        "inline_chunk_threshold_bytes": 0,
    }
    (output / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    )
    return manifest


def check_repository(path: str | Path) -> None:
    """Reopen fixture snapshots and variants and compare them to expectations."""
    icechunk, zarr, np, _ = _libraries()
    output = Path(path)
    manifest = json.loads((output / "manifest.json").read_text())
    expected = json.loads((output / manifest["expectations"]).read_text())
    interval_manifest = json.loads((output / manifest["physical_intervals"]).read_text())

    main_path = output / manifest["repository"]
    repo = icechunk.Repository.open(icechunk.local_filesystem_storage(str(main_path)))
    current = repo.readonly_session(branch="main").snapshot_id
    if current != manifest["snapshot_ids"]["second"]:
        raise AssertionError(f"main points to {current}, expected second snapshot")

    arrays = {0: _values(0), 1: _values(1)}
    snapshot_items = (("first", 0), ("second", 1))
    for name, data_index in snapshot_items:
        snapshot_id = manifest["snapshot_ids"][name]
        session = repo.readonly_session(snapshot_id=snapshot_id)
        group = zarr.open_group(store=session.store, mode="r")
        for coord_name, expected_values in (
            ("init_time", np.asarray(INIT_TIMES, dtype="int64")),
            ("lead_time", np.asarray(LEAD_TIMES, dtype="float64")),
            ("latitude", np.asarray(LATITUDES, dtype="float64")),
            ("longitude", np.asarray(LONGITUDES, dtype="float64")),
        ):
            if not np.array_equal(group[coord_name][:], expected_values, equal_nan=True):
                raise AssertionError(f"{name}: unexpected {coord_name} coordinates")
        values = group["temperature_2m"][:]
        if not np.array_equal(values, arrays[data_index], equal_nan=True):
            raise AssertionError(f"{name}: forecast values differ from the independent array")
        rows = [r for r in expected["rows"] if r["snapshot_id"] == snapshot_id]
        for row in rows:
            init_index = INIT_TIMES.index(row["init_time"])
            lead_index = LEAD_TIMES.index(row["lead_time_sec"])
            actual = float(values[init_index, lead_index, 2, 3])
            actual_value = None if math.isnan(actual) else actual
            if actual_value != row["value"]:
                raise AssertionError(f"origin row mismatch: {row} vs {actual_value}")

    for name, info in manifest["variants"].items():
        variant_repo = icechunk.Repository.open(
            icechunk.local_filesystem_storage(str(output / info["repository"]))
        )
        variant_session = variant_repo.readonly_session(snapshot_id=info["snapshot_id"])
        variant_group = zarr.open_group(store=variant_session.store, mode="r")
        data_meta = variant_group["temperature_2m"].metadata.to_dict()
        if name == "plain_b4":
            if any(codec["name"] == "sharding_indexed" for codec in data_meta["codecs"]):
                raise AssertionError("plain B4 variant unexpectedly uses sharding")
        elif name == "sharded_b4_index_start":
            if data_meta["codecs"][0]["configuration"].get("index_location") != "start":
                raise AssertionError("shard index start variant is missing index_location=start")
        elif name == "legal_missing_chunk":
            sparse_values = variant_group["temperature_2m"][0, 0:4, 2, 3]
            if not np.isnan(sparse_values).all():
                raise AssertionError("legal missing shard did not decode to fill-value NaNs")
        elif name == "unknown_outer_codec":
            shard_codecs = data_meta["codecs"][0]["configuration"]["codecs"]
            if not any(codec["name"] == "gzip" for codec in shard_codecs):
                raise AssertionError("gzip codec missing from unknown-codec variant")
        elif name == "scale_factor":
            if data_meta["attributes"].get("scale_factor") != 2.0:
                raise AssertionError("non-identity scale_factor variant is missing")
        elif name == "add_offset":
            if data_meta["attributes"].get("add_offset") != 25.0:
                raise AssertionError("non-identity add_offset variant is missing")
        elif name == "bad_coordinate":
            if not np.isnan(variant_group["latitude"][:]).any():
                raise AssertionError("bad-coordinate variant has no non-finite coordinate")

    for repo_key, records in interval_manifest["repositories"].items():
        repo_dir = output / repo_key
        for record in records:
            data = (repo_dir / record["object"]).read_bytes()
            if len(data) != record["size_bytes"]:
                raise AssertionError(f"physical object size changed: {repo_key}/{record['object']}")
            cursor = 0
            for interval in record["intervals"]:
                if interval["start"] != cursor or interval["end"] < cursor:
                    raise AssertionError(f"invalid interval partition: {record['object']}")
                cursor = interval["end"]
            if cursor != len(data):
                raise AssertionError(f"incomplete interval partition: {record['object']}")
    print(
        f"forecast fixture check passed: 2 snapshots, {len(expected['rows'])} origin rows, "
        f"{len(manifest['variants'])} layout variants"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path(__file__).resolve().parent / "generated" / "forecast",
        help="directory for repositories, expectations and manifests",
    )
    parser.add_argument("--check", action="store_true", help="build if needed and self-check")
    args = parser.parse_args()
    if args.check:
        if not (args.output_dir / "manifest.json").is_file():
            build_repository(args.output_dir)
        check_repository(args.output_dir)
    else:
        manifest = build_repository(args.output_dir)
        print(json.dumps(manifest, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
