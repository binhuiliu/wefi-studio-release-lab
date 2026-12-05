"""Build or verify a release manifest directly from an immutable Git tree."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess


ENVIRONMENT_NAME = re.compile(r"[a-z][a-z0-9-]{0,47}")

def git(*args):
    return subprocess.check_output(["git", *args])


def digest(content):
    return hashlib.sha256(content).hexdigest()


def canonical(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def manifest(tag):
    if not re.fullmatch(r"release-[A-Za-z0-9][A-Za-z0-9.-]*", tag):
        raise ValueError("A release-* Git tag is required")
    commit = git("rev-parse", "--verify", f"refs/tags/{tag}^{{commit}}").decode().strip()
    files = {}
    for item in git("ls-tree", "-r", "-z", commit).split(b"\0"):
        if not item:
            continue
        metadata, name = item.split(b"\t", 1)
        mode, kind, blob = metadata.decode().split()
        if kind != "blob" or mode not in {"100644", "100755"}:
            raise ValueError("Release tree must contain ordinary files only")
        files[name.decode()] = digest(git("cat-file", "blob", blob))
    return {"format": 1, "tag": tag, "commit": commit, "files": files}


def preflight(tag, expected_manifest, config_path, *, expected_identity=None):
    actual = manifest(tag)
    if expected_manifest.read_bytes() != canonical(actual):
        raise ValueError("Expected manifest differs from the Git tag")
    return snapshot_configuration(actual, config_path, expected_identity=expected_identity)


def snapshot_configuration(actual, config_path, *, expected_identity=None):
    config = json.loads(config_path.read_bytes())
    required = {"environment", "identity", "fineract_secret_ref", "dfbm_secret_ref"}
    environment = config.get("environment")
    if set(config) != required or not isinstance(environment, str) or not ENVIRONMENT_NAME.fullmatch(environment):
        raise ValueError("Invalid environment bindings")
    if config["identity"] != (expected_identity or f"release-lab-{environment}") or not all(
        isinstance(config[key], str) and config[key] for key in required
    ):
        raise ValueError("Invalid environment identity or Secret reference")
    return {
        "tag": actual["tag"],
        "commit": actual["commit"],
        "manifest_sha256": digest(canonical(actual)),
        "environment": environment,
        "configuration_sha256": digest(canonical(config)),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("tag")
    parser.add_argument("--expected-manifest", type=Path)
    parser.add_argument("--environment-config", type=Path)
    args = parser.parse_args()
    if bool(args.expected_manifest) != bool(args.environment_config):
        parser.error("Provide both verification inputs")
    try:
        if args.expected_manifest:
            result = preflight(args.tag, args.expected_manifest, args.environment_config)
        else:
            result = manifest(args.tag)
    except (ValueError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"{exc}\n")
    print(canonical(result).decode(), end="")
