"""Scan the actual derived broker image; unavailable or fixable serious findings fail."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import tarfile
import tempfile
import time
import urllib.request
from io import BytesIO
from pathlib import Path

from stack import BASE_IMAGE, ROOT, Docker, StackError, image_name, instance, owned_directory

VERSION = "0.77.0"
ARCHIVE_SHA256 = "c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6"
URL = (
    "https://github.com/aquasecurity/trivy/releases/download/"
    f"v{VERSION}/trivy_{VERSION}_Linux-64bit.tar.gz"
)


def write_json(path, value):
    if path.is_symlink() or path.resolve() != path:
        raise StackError("redirected scan evidence file")
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def install_trivy(directory):
    deadline = time.monotonic() + 60
    chunks = []
    size = 0
    with urllib.request.urlopen(URL, timeout=15) as response:
        while chunk := response.read(1024 * 1024):
            size += len(chunk)
            if size > 100 * 1024 * 1024 or time.monotonic() > deadline:
                raise StackError("scanner download exceeded size or time bound")
            chunks.append(chunk)
    archive = b"".join(chunks)
    if hashlib.sha256(archive).hexdigest() != ARCHIVE_SHA256:
        raise StackError("scanner archive SHA-256 mismatch")
    target = directory / "trivy"
    with tarfile.open(fileobj=BytesIO(archive), mode="r:gz") as package:
        member = package.getmember("trivy")
        if not member.isfile() or member.size > 200 * 1024 * 1024:
            raise StackError("unexpected scanner archive member")
        source = package.extractfile(member)
        if source is None:
            raise StackError("scanner executable missing")
        with source, target.open("xb") as destination:
            shutil.copyfileobj(source, destination)
    target.chmod(0o700)
    return target


def summarize(report, image):
    counts = {}
    fixable = {}
    advisories = set()
    findings = 0
    for result in report.get("Results", []):
        for finding in result.get("Vulnerabilities", []) or []:
            severity = finding.get("Severity", "UNKNOWN")
            counts[severity] = counts.get(severity, 0) + 1
            findings += 1
            if finding.get("VulnerabilityID"):
                advisories.add(finding["VulnerabilityID"])
            if finding.get("FixedVersion"):
                fixable[severity] = fixable.get(severity, 0) + 1
    serious = sum(fixable.get(level, 0) for level in ("CRITICAL", "HIGH"))
    return {
        "status": "scanned",
        "image": image,
        "base_image": BASE_IMAGE,
        "finding_count": findings,
        "detected_package_occurrences": sum(
            len(result.get("Packages", []) or []) for result in report.get("Results", [])
        ),
        "findings_by_severity": counts,
        "fixable_by_severity": fixable,
        "fixable_serious_count": serious,
        "unique_advisory_count": len(advisories),
        "gate": "REVIEW_REQUIRED" if serious else "NO_FIXABLE_SERIOUS_FINDINGS",
        "count_method": "Each vulnerability/package occurrence; unique advisory IDs separately.",
        "scope": (
            "Detected OS and language packages in the actual derived Linux broker image; "
            "not a guarantee of complete native C++ dependency coverage."
        ),
        "limitations": (
            "Unfixed findings remain reported and require review; no clean-image claim is inferred."
        ),
    }


def main():
    evidence = owned_directory("evidence")
    report = {
        "scanner": "Trivy",
        "version": VERSION,
        "archive_sha256": ARCHIVE_SHA256,
        "base_image": BASE_IMAGE,
        "status": "unavailable",
        "policy": (
            "Exit 2 when unavailable; exit 3 for fixable HIGH/CRITICAL findings; "
            "retain all findings for review."
        ),
    }
    summary = {"status": "unavailable", "base_image": BASE_IMAGE, "gate": "INCOMPLETE"}
    output = evidence / "image-scan.json"
    exit_code = 2
    try:
        if output.is_symlink() or output.resolve() != output:
            raise StackError("redirected scanner output")
        output.unlink(missing_ok=True)
        if os.uname().sysname != "Linux" or os.uname().machine != "x86_64":
            raise StackError("pinned scanner requires Linux amd64; local scan was not performed")
        docker = Docker(instance(os.environ.get("P100_PROJECT", "")))
        image = image_name(docker.project)
        report["image"] = summary["image"] = image
        image_metadata = docker.owned_image()
        if image_metadata is None:
            raise StackError("owned derived image unavailable")
        image_id = image_metadata["Id"]
        containers = docker.inventory()["container"]
        if len(containers) != 1 or containers[0].get("Image") != image_id:
            raise StackError("scan target does not match the actual broker image")
        report["image_id"] = image_id
        report["image_repo_digests"] = image_metadata.get("RepoDigests", [])
        report["runtime_image_match"] = True
        directory = owned_directory(".tools")
        cache = owned_directory(".tools/cache")
        with tempfile.TemporaryDirectory(prefix="scan-", dir=directory) as temporary:
            binary = install_trivy(Path(temporary))
            process = subprocess.run(
                [
                    str(binary),
                    "image",
                    "--image-src",
                    "docker",
                    "--docker-host",
                    docker.host,
                    "--scanners",
                    "vuln",
                    "--list-all-pkgs",
                    "--cache-dir",
                    str(cache),
                    "--exit-code",
                    "0",
                    "--timeout",
                    "210s",
                    "--skip-version-check",
                    "--disable-telemetry",
                    "--format",
                    "json",
                    "--output",
                    str(output),
                    image_id,
                ],
                cwd=ROOT,
                env={**os.environ, "DOCKER_CONFIG": str(docker.config)},
                capture_output=True,
                text=True,
                timeout=240,
                check=False,
            )
            if process.returncode:
                report["scanner_exit_code"] = process.returncode
                report["diagnostic_sha256"] = hashlib.sha256(process.stderr.encode()).hexdigest()
                raise StackError("scanner failed; inventory or advisory database unavailable")
            scanned = json.loads(output.read_text(encoding="utf-8"))
            if (
                not isinstance(scanned, dict)
                or not isinstance(scanned.get("Results"), list)
                or not any(result.get("Packages") for result in scanned["Results"])
            ):
                raise StackError("scanner returned no usable package inventory")
            if scanned.get("Metadata", {}).get("ImageID") != image_id:
                raise StackError("scanner inventory does not match the inspected broker image")
            summary = summarize(scanned, image)
            summary["image_id"] = image_id
            summary["runtime_image_match"] = True
            summary["inventory_sha256"] = hashlib.sha256(output.read_bytes()).hexdigest()
            report["status"] = "scanned"
            report["summary"] = summary
            exit_code = 3 if summary["fixable_serious_count"] else 0
    except (
        StackError,
        OSError,
        ValueError,
        KeyError,
        TypeError,
        subprocess.SubprocessError,
        tarfile.TarError,
    ) as exc:
        report["error"] = str(exc) if isinstance(exc, StackError) else type(exc).__name__
        if output.exists() and not output.is_symlink():
            output.unlink()
    finally:
        report["exit_code"] = exit_code
        write_json(evidence / "scan-status.json", report)
        write_json(evidence / "image-scan-summary.json", summary)
        print(json.dumps(report, sort_keys=True))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
