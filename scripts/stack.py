"""Bounded local Docker lifecycle; delete only resources with verified ownership."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import socket
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE_IMAGE = (
    "docker.io/redpandadata/redpanda:v26.3.1@"
    "sha256:260532f70fd840bf2159106bd4ef900f199c1f5ca2a23cb362642320513b90f5"
)
MISSION_LABEL = "org.project100.mission"
INSTANCE_LABEL = "org.project100.instance"
COMPOSE_LABEL = "com.docker.compose.project"
BASE_LABEL = "org.project100.base-image"


class StackError(RuntimeError):
    """Controlled runtime or ownership failure; raw Docker diagnostics stay private."""


def _operation(arguments):
    categories = {"context", "container", "network", "volume", "image", "info", "pull", "compose"}
    actions = {"inspect", "ls", "rm", "stop", "up", "config", "logs", "build"}
    for index, argument in enumerate(arguments):
        if argument in categories:
            action = next((item for item in arguments[index + 1 :] if item in actions), "")
            return " ".join(("Docker", argument, action)).strip()
    return "Docker command"


def _missing_resource(arguments, stderr):
    """Recognize only absence of the exact inspected resource, never daemon errors."""
    if len(arguments) < 3 or arguments[-2] != "inspect":
        return False
    kind, identifier = arguments[-3], arguments[-1]
    if kind not in {"container", "network", "volume", "image"}:
        return False
    name = re.escape(identifier.lower())
    diagnostics = stderr.lower().strip()
    patterns = [rf"no such {kind}:?\s+{name}(?:\s|$)"]
    if kind == "network":
        patterns.append(rf"network\s+{name}\s+not found(?:\s|$)")
    if kind == "volume":
        patterns.append(rf"get\s+{name}:\s+no such volume(?:\s|$)")
    return any(re.search(pattern, diagnostics) for pattern in patterns)


def instance(project: str) -> str:
    if not isinstance(project, str) or not re.fullmatch(r"p100-064-[a-z0-9-]{1,40}", project):
        raise StackError("P100_PROJECT must be a unique p100-064- lowercase instance")
    return project


def image_name(project: str) -> str:
    return instance(project) + "-broker:1.0.0"


def owned_directory(relative: str) -> Path:
    path = ROOT / relative
    if path.resolve() != path or path.is_symlink() or not path.is_relative_to(ROOT):
        raise StackError("redirected project runtime directory")
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not path.is_dir():
        raise StackError("invalid project runtime directory")
    return path


def _execute(arguments, *, timeout=20, env=None, allow_missing=False):
    try:
        process = subprocess.run(
            arguments,
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise StackError("Docker command unavailable or deadline exceeded") from exc
    if process.returncode:
        if (
            allow_missing
            and process.returncode == 1
            and _missing_resource(arguments, process.stderr)
        ):
            return None
        digest = hashlib.sha256(process.stderr.encode()).hexdigest()
        failure = StackError(
            f"{_operation(arguments)} failed (exit {process.returncode}; "
            f"diagnostic SHA-256 {digest}); no unverified cleanup performed"
        )
        if _operation(arguments) == "Docker image build":
            failure.build_log_excerpt = _safe_logs(process.stdout + "\n" + process.stderr)
        raise failure
    if _operation(arguments) == "Docker container logs":
        return (process.stdout + "\n" + process.stderr).strip()
    return process.stdout.strip()


def local_docker_host() -> str:
    """Inspect one selected context; reject ambient or remote endpoint redirection."""
    if any(
        os.environ.get(k)
        for k in (
            "DOCKER_HOST",
            "DOCKER_CONTEXT",
            "DOCKER_TLS_VERIFY",
            "DOCKER_CERT_PATH",
            "DOCKER_CONFIG",
            "BUILDKIT_HOST",
            "BUILDX_BUILDER",
            "BUILDX_CONFIG",
        )
    ):
        raise StackError("clear ambient Docker overrides; use P100_DOCKER_CONTEXT explicitly")
    context = os.environ.get("P100_DOCKER_CONTEXT", "default")
    if not re.fullmatch(r"[a-zA-Z0-9_.-]{1,80}", context):
        raise StackError("invalid Docker context name")
    raw = _execute(
        [
            "docker",
            "context",
            "inspect",
            context,
            "--format",
            "{{json .Endpoints.docker.Host}}",
        ]
    )
    try:
        host = json.loads(raw)
    except (ValueError, TypeError) as exc:
        raise StackError("Docker context endpoint unavailable") from exc
    if not isinstance(host, str) or not re.fullmatch(r"unix:///[^\s?#]+", host):
        raise StackError("only an explicitly inspected local Unix Docker socket is permitted")
    return host


class Docker:
    def __init__(self, project):
        self.project = instance(project)
        self.host = local_docker_host()
        # Isolate public image pulls from the operator's authentication/credential helpers.
        self.config = owned_directory(".scratch/docker-config")
        config_file = self.config / "config.json"
        if config_file.is_symlink() or config_file.resolve() != config_file:
            raise StackError("redirected Docker configuration")
        if not config_file.exists():
            with config_file.open("x", encoding="utf-8") as stream:
                stream.write("{}\n")
        if config_file.read_text(encoding="utf-8").strip() != "{}":
            raise StackError("project Docker configuration must remain empty")
        self.prefix = ["docker", "--config", str(self.config), "--host", self.host]
        self.env = {**os.environ, "P100_PROJECT": self.project, "DOCKER_BUILDKIT": "1"}
        self.command("info", "--format", "{{.ServerVersion}}")

    def command(self, *arguments, timeout=20, allow_missing=False):
        return _execute(
            [*self.prefix, *arguments],
            timeout=timeout,
            env=self.env,
            allow_missing=allow_missing,
        )

    def compose(self, *arguments, timeout=30):
        return self.command(
            "compose",
            "--project-name",
            self.project,
            "--file",
            str(ROOT / "compose.yaml"),
            *arguments,
            timeout=timeout,
        )

    def inspect(self, kind, identifier):
        raw = self.command(kind, "inspect", identifier, allow_missing=True)
        if raw is None:
            return None
        try:
            result = json.loads(raw)
            if len(result) != 1 or not isinstance(result[0], dict):
                raise ValueError
            return result[0]
        except (ValueError, TypeError) as exc:
            raise StackError("unexpected Docker resource inventory") from exc

    def inventory(self):
        resources = {"container": [], "network": [], "volume": []}
        for kind in resources:
            raw = self.command(
                kind,
                "ls",
                *(["--all"] if kind == "container" else []),
                "--quiet",
                "--filter",
                f"label={COMPOSE_LABEL}={self.project}",
            )
            identifiers = raw.splitlines() if raw else []
            if len(identifiers) > 8:
                raise StackError("unexpected resource count; refusing broad cleanup")
            for identifier in identifiers:
                record = self.inspect(kind, identifier)
                if record is None:
                    raise StackError("resource changed during inventory")
                labels = (
                    record.get("Config", {}).get("Labels", {})
                    if kind == "container"
                    else record.get("Labels", {})
                )
                expected = {
                    MISSION_LABEL: "064",
                    INSTANCE_LABEL: self.project,
                    COMPOSE_LABEL: self.project,
                }
                if not isinstance(labels, dict) or any(
                    labels.get(k) != v for k, v in expected.items()
                ):
                    raise StackError("resource ownership labels mismatch; cleanup refused")
                resources[kind].append(record)
        return resources

    def owned_image(self):
        """Verify one exact local tag; never adopt a name collision or an upstream image."""
        name = image_name(self.project)
        record = self.inspect("image", name)
        if record is None:
            return None
        labels = record.get("Config", {}).get("Labels", {})
        expected = {
            MISSION_LABEL: "064",
            INSTANCE_LABEL: self.project,
            BASE_LABEL: BASE_IMAGE,
        }
        if (
            not isinstance(labels, dict)
            or any(labels.get(k) != v for k, v in expected.items())
            or record.get("Config", {}).get("User") != "101:101"
            or name not in (record.get("RepoTags") or [])
            or not re.fullmatch(r"sha256:[0-9a-f]{64}", record.get("Id", ""))
        ):
            raise StackError("derived image ownership or provenance mismatch; cleanup refused")
        return record


def _summary(docker, resources):
    containers = []
    for record in resources["container"]:
        state = record.get("State", {})
        containers.append(
            {
                "id": record["Id"],
                "name": record.get("Name", "").lstrip("/"),
                "running": state.get("Running", False),
                "health": state.get("Health", {}).get("Status", "unavailable"),
                "image_id": record.get("Image"),
            }
        )
    return {
        "project": docker.project,
        "broker": "127.0.0.1:19064",
        "topic": docker.project + "-orders",
        "image": image_name(docker.project),
        "base_image": BASE_IMAGE,
        "containers": containers,
        "networks": [r["Name"] for r in resources["network"]],
        "volumes": [r["Name"] for r in resources["volume"]],
    }


def status(project):
    docker = Docker(project)
    return _summary(docker, docker.inventory())


def _remove(docker):
    resources = docker.inventory()
    owned_image = docker.owned_image()
    removed = {kind: [] for kind in resources}
    removed["image_tag"] = []
    for record in resources["container"]:
        identifier = record["Id"]
        if record.get("State", {}).get("Running"):
            docker.command("container", "stop", "--time", "15", identifier, timeout=25)
        docker.command("container", "rm", identifier)
        removed["container"].append(identifier)
    for kind in ("network", "volume"):
        for record in resources[kind]:
            identifier = record["Id"] if kind == "network" else record["Name"]
            docker.command(kind, "rm", identifier)
            removed[kind].append(identifier)
    remaining = docker.inventory()
    if any(remaining.values()):
        raise StackError("owned resources remain after cleanup")
    remaining["image_tag"] = []
    if owned_image is not None:
        current = docker.owned_image()
        if current is None or current["Id"] != owned_image["Id"]:
            raise StackError("derived image changed during cleanup")
        name = image_name(docker.project)
        # Remove only this exact tag, without --force; other tags and upstream layers stay.
        docker.command("image", "rm", name)
        if docker.inspect("image", name) is not None:
            raise StackError("owned image tag remains after cleanup")
        removed["image_tag"].append(name)
    return {
        "project": docker.project,
        "cleanup": "PASS",
        "removed": removed,
        "remaining": remaining,
        "retained": [
            "upstream shared image and build cache",
            "project scanner advisory cache and evidence",
        ],
    }


def stop(project):
    """Remove verified resources and derived tag; never prune upstream/shared caches."""
    return _remove(Docker(project))


def _safe_logs(text):
    lines = []
    for line in text.splitlines()[-60:]:
        if re.search(r"(?i)(password|token|secret|authorization|credential|api[_-]?key)", line):
            lines.append("[sensitive diagnostic line redacted]")
        else:
            line = re.sub(r"(https?://)[^/\s@]+@", r"\1[redacted]@", line)
            lines.append("".join(c for c in line if ord(c) >= 32 or c == "\t"))
    return "\n".join(lines)[-16000:]


def _startup_diagnostics(docker, failure):
    """Capture bounded logs only from already verified project-owned containers."""
    evidence = owned_directory("evidence")
    path = evidence / "startup-failure.json"
    if path.is_symlink() or path.resolve() != path:
        raise StackError("redirected startup diagnostics")
    result = {"project": docker.project, "status": "FAIL", "error": str(failure), "containers": []}
    if getattr(failure, "build_log_excerpt", None):
        result["build_log_excerpt"] = failure.build_log_excerpt
    try:
        for record in docker.inventory()["container"]:
            state = record.get("State", {})
            entry = {
                "id": record["Id"],
                "state": state.get("Status"),
                "exit_code": state.get("ExitCode"),
                "health": state.get("Health", {}).get("Status"),
            }
            # No host secrets are passed or mounted into this broker; still redact
            # sensitive-looking lines and URI user information before storing logs.
            entry["log_excerpt"] = _safe_logs(
                docker.command("container", "logs", "--tail", "60", record["Id"], timeout=10)
            )
            result["containers"].append(entry)
    except StackError as exc:
        result["diagnostics_error"] = str(exc)
    path.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def start(project):
    docker = Docker(project)
    if any(docker.inventory().values()):
        raise StackError("instance already exists; select a new name or inspect and clean it")
    for kind, suffix in (("container", "broker"), ("network", "network"), ("volume", "data")):
        if docker.inspect(kind, docker.project + "-" + suffix) is not None:
            raise StackError("target resource name already exists; refusing adoption")
    if docker.inspect("image", image_name(docker.project)) is not None:
        raise StackError("target image tag already exists; refusing adoption")
    with socket.socket() as probe:
        try:
            probe.bind(("127.0.0.1", 19064))
        except OSError as exc:
            raise StackError("loopback broker port is already occupied") from exc
    docker.compose("config", "--quiet")
    try:
        docker.command("pull", BASE_IMAGE, timeout=180)
        docker.command(
            "image",
            "build",
            "--pull=false",
            "--build-arg",
            "P100_PROJECT=" + docker.project,
            "--tag",
            image_name(docker.project),
            "--file",
            str(ROOT / "Dockerfile"),
            str(ROOT),
            timeout=300,
        )
        derived = docker.owned_image()
        if derived is None:
            raise StackError("derived image missing after build")
        image_id = derived["Id"]
        docker.compose(
            "up",
            "--detach",
            "--wait",
            "--wait-timeout",
            "120",
            "--pull",
            "never",
            "--no-build",
            timeout=150,
        )
        resources = docker.inventory()
        if [len(resources[k]) for k in ("container", "network", "volume")] != [1, 1, 1]:
            raise StackError("unexpected stack resource inventory")
        broker = resources["container"][0]
        host = broker["HostConfig"]
        if (
            broker["Image"] != image_id
            or broker["Config"].get("User") != "101:101"
            or host.get("Privileged")
            or host.get("Memory") != 1200 * 1024 * 1024
            or host.get("NanoCpus") != 1_000_000_000
            or host.get("PidsLimit") != 128
            or "ALL" not in host.get("CapDrop", [])
            or not any(
                option.startswith("no-new-privileges") for option in host.get("SecurityOpt", [])
            )
            or host.get("PortBindings")
            != {"19064/tcp": [{"HostIp": "127.0.0.1", "HostPort": "19064"}]}
            or len(broker.get("Mounts", [])) != 1
            or broker["Mounts"][0].get("Type") != "volume"
            or broker["Mounts"][0].get("Name") != docker.project + "-data"
            or not broker["State"]["Running"]
            or broker["State"].get("Health", {}).get("Status") != "healthy"
        ):
            raise StackError("runtime resource bounds or isolation checks failed")
        return _summary(docker, resources) | {"startup": "PASS", "isolation_verified": True}
    except BaseException as failure:
        try:
            _startup_diagnostics(docker, failure)
        finally:
            _remove(docker)
        raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("up", "down", "status"))
    args = parser.parse_args(argv)
    try:
        project = instance(os.environ.get("P100_PROJECT", ""))
        result = {"up": start, "down": stop, "status": status}[args.command](project)
    except (StackError, OSError, ValueError, KeyError) as exc:
        print(
            json.dumps(
                {
                    "status": "FAIL",
                    "error": str(exc) if isinstance(exc, StackError) else type(exc).__name__,
                }
            )
        )
        return 2
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
