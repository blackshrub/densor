"""Rebuild the committed Linux server twice and check the binary and component list.

Run from the repository root with Python 3.11+, the same native toolchain and a
default Cargo configuration. Prepare the offline cache with cargo fetch --locked.
"""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
from urllib.parse import quote


def run(*cmd, **opts):
    return subprocess.check_output(cmd, text=True, **opts).strip()


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def check_license(name, expression):
    # Every term of every external package must be on the reviewed list.
    allowed = {"Apache-2.0", "BSD-2-Clause", "BSD-3-Clause", "CC0-1.0", "ISC", "MIT", "MIT-0"}
    terms = set(re.split(r"[()\s]+", expression)) - {"AND", "OR", ""}
    if not terms or not terms <= allowed:
        raise ValueError(f"Review the license of {name} before building a release ({expression})")


def bundled(package, license):
    """The native libraries shipped in the locked crates. The script engine is densor-lua itself."""
    root = Path(package["manifest_path"]).parent
    match package["name"]:
        case "aws-lc-sys":
            header = (root / "aws-lc/include/openssl/base.h").read_text()
            version = re.search(r'#define AWSLC_VERSION_NUMBER_STRING "([^"]+)"', header)[1]
            return "aws-lc", version, license
        case "tikv-jemalloc-sys":
            return "jemalloc", package["version"].split("+")[1], "BSD-2-Clause"
        case "zstd-sys":
            return "zstd", package["version"].split("+zstd.")[1], "BSD-3-Clause"


def inventory(root, ids, binary, commit, env):
    target = next(line[6:] for line in run("rustc", "-vV").splitlines() if line.startswith("host: "))
    metadata = json.loads(run("cargo", "metadata", "--format-version", "1", "--frozen",
                              "--filter-platform", target, cwd=root, env=env))
    lock = tomllib.loads((root / "Cargo.lock").read_text())["package"]
    checksums = {(p["name"], p["version"], p.get("source")): p.get("checksum") for p in lock}
    packages = {p["id"]: p for p in metadata["packages"] if p["id"] in ids}
    if set(packages) != ids:
        raise ValueError("Build and metadata disagree about the packages")
    refs = {key: p["name"] + "@" + p["version"] for key, p in packages.items()}
    if len(set(refs.values())) != len(refs):
        raise ValueError("Ambiguous package source")
    items, graph = [], {}
    for node in metadata["resolve"]["nodes"]:
        if node["id"] in ids:
            graph[refs[node["id"]]] = {refs[d["pkg"]] for d in node["deps"] if d["pkg"] in ids
                                       and any(k["kind"] != "dev" for k in d["dep_kinds"])}
    for key, package in packages.items():
        name, version, source = package["name"], package["version"], package["source"]
        license = (package["license"] or "").replace("/", " OR ")
        item = {"type": "library", "name": name, "version": version, "bom-ref": refs[key],
                "licenses": [{"expression": license}]}
        if source:
            check_license(name, license)
            checksum = checksums[name, version, source]
            if not checksum:
                raise ValueError(f"Missing package checksum for {name}")
            item["purl"] = f"pkg:cargo/{name}@{quote(version)}"
            item["hashes"] = [{"alg": "SHA-256", "content": checksum}]
            if native := bundled(package, license):
                lib, ver, terms = native
                check_license(lib, terms)
                ref = f"native:{lib}@{ver}"
                items.append({"type": "library", "name": lib, "version": ver, "bom-ref": ref,
                              "licenses": [{"expression": terms}]})
                graph[refs[key]].add(ref)
                graph[ref] = set()
        elif not name.startswith("densor-") or key not in metadata["workspace_members"]:
            raise ValueError(f"Unreviewed local dependency {name}")
        if name == "densor-server" and source is None:
            product = {**item, "type": "application", "hashes": [{"alg": "SHA-256", "content": digest(binary)}]}
        else:
            items.append(item)
    profile = tomllib.loads((root / "Cargo.toml").read_text())["profile"]["release"]
    properties = {"commit": commit, "target": target, "rustc": run("rustc", "-V"), "cargo": run("cargo", "-V"),
                  "cc": run("cc", "--version").splitlines()[0], "ld": run("ld", "--version").splitlines()[0],
                  "profile.release": json.dumps(profile, sort_keys=True),
                  "rustflags": "--remap-path-prefix=$BUILD=/densor --remap-path-prefix=$CARGO_HOME=/cargo",
                  "cflags": "-ffile-prefix-map=$BUILD=/densor -ffile-prefix-map=$CARGO_HOME=/cargo",
                  "source-date-epoch": env["SOURCE_DATE_EPOCH"]}
    return {"bomFormat": "CycloneDX", "specVersion": "1.6", "version": 1,
            "metadata": {"component": product,
                         "properties": [{"name": "densor:" + k, "value": v} for k, v in properties.items()]},
            "components": sorted(items, key=lambda x: x["bom-ref"]),
            "dependencies": [{"ref": ref, "dependsOn": sorted(graph[ref])} for ref in sorted(graph)]}


def build(root, commit, epoch, jobs):
    archive = root / "source.tar"
    subprocess.run(["git", "archive", "-o", archive, commit, "Cargo.toml", "Cargo.lock", "crates", "bench"], check=True)
    subprocess.run(["tar", "-xf", archive], cwd=root, check=True)
    archive.unlink()
    cargo = Path(os.getenv("CARGO_HOME", Path.home() / ".cargo")).resolve()
    mappings = [(root, "/densor"), (cargo, "/cargo")]
    rust = "\x1f".join(f"--remap-path-prefix={a}={b}" for a, b in mappings)
    native = " ".join(f"-ffile-prefix-map={a}={b}" for a, b in mappings)
    env = dict(os.environ, SOURCE_DATE_EPOCH=epoch, TZ="UTC", LC_ALL="C", CARGO_TARGET_DIR=str(root / "target"),
               CARGO_BUILD_JOBS=str(jobs), CARGO_INCREMENTAL="0", CARGO_ENCODED_RUSTFLAGS=rust, CFLAGS=native, CXXFLAGS=native)
    result = run("cargo", "build", "--frozen", "--release", "-p", "densor-server", "--bin", "densor-server",
                 "--message-format=json-render-diagnostics", cwd=root, env=env)
    ids = {m["package_id"] for m in map(json.loads, result.splitlines()) if m["reason"] == "compiler-artifact"}
    binary = root / "target/release/densor-server"
    data = inventory(root, ids, binary, commit, env)
    out = root / "artifacts"
    out.mkdir()
    shutil.copy(binary, out / binary.name)
    bom = out / "densor-server.cdx.json"
    bom.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
    return "".join(f"{digest(f)}  {f.name}\n" for f in [out / binary.name, bom])


def reproduce(out):
    if out.exists():
        raise SystemExit("Choose a new output directory")
    commit = run("git", "rev-parse", "HEAD")
    epoch = run("git", "show", "-s", "--format=%ct", commit)
    parent = os.getenv("CARGO_TARGET_DIR")
    if parent:
        Path(parent).mkdir(parents=True, exist_ok=True)
    available = len(os.sched_getaffinity(0))
    configured = os.getenv("CARGO_BUILD_JOBS", "default")
    jobs = available if configured == "default" else int(configured)
    if jobs < 0:
        jobs = max(1, available + jobs)
    # Both builds together respect the job limit, including a serial build on one core.
    with (tempfile.TemporaryDirectory(dir=parent) as first, tempfile.TemporaryDirectory(dir=parent) as second,
          ThreadPoolExecutor(max_workers=min(2, jobs)) as pool):
        builds = [pool.submit(build, Path(folder).resolve(), commit, epoch, max(1, jobs // 2))
                  for folder in (first, second)]
        sums, other = (task.result() for task in builds)
        artifacts = Path(second) / "artifacts"
        if sums != other:
            raise SystemExit(f"Builds differ\n{sums}{other}")
        (artifacts / "SHA256SUMS").write_text(sums)
        shutil.copytree(artifacts, out)
        print(commit)
        print(sums, end="")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: python3 tools/reproduce.py NEW_OUTPUT_DIRECTORY")
    reproduce(Path(sys.argv[1]).resolve())
