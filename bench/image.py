"""image.py REPOSITORY DIGEST FOLDER DOWNLOADS: unpacks an image of Docker Hub without Docker. DIGEST names the list of its
layers, each layer carries its own checksum: what comes is what was meant, or nothing."""
import hashlib
import json
import os
import subprocess
import sys
import urllib.request

repo, digest, folder, downloads = sys.argv[1:5]
base = f"https://registry-1.docker.io/v2/{repo}"
token = None


def get(url):
    global token
    if token is None:
        ask = f"https://auth.docker.io/token?service=registry.docker.io&scope=repository:{repo}:pull"
        token = json.load(urllib.request.urlopen(ask, timeout=60))["token"]
    kinds = "application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json"
    return urllib.request.urlopen(urllib.request.Request(url, headers={"Authorization": "Bearer " + token, "Accept": kinds}), timeout=60)


def fetch(kind, digest):
    """The path of a file with this checksum."""
    path = f"{downloads}/{digest.removeprefix('sha256:')}"
    if not os.path.exists(path):
        with get(f"{base}/{kind}/{digest}") as r, open(path + ".part", "wb") as f:
            while part := r.read(1 << 20):
                f.write(part)
        os.rename(path + ".part", path)
    with open(path, "rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != digest.removeprefix("sha256:"):
            os.unlink(path)
            sys.exit(f"{repo}: {digest} is not what it should be")
    return path


layers = json.load(open(fetch("manifests", digest)))["layers"]
os.makedirs(folder, exist_ok=True)
for l in layers:
    how = "--zstd" if "zstd" in l["mediaType"] else "-z"
    subprocess.run(["tar", "-x", how, "--no-same-owner", "--exclude=dev/*", "-C", folder, "-f", fetch("blobs", l["digest"])], check=True)
print(repo, digest, len(layers), "layers")
