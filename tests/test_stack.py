"""Logical infrastructure guard tests; actual Docker evidence belongs to Linux CI."""

import json
from types import SimpleNamespace

import pytest

from scripts import stack


@pytest.mark.parametrize(
    "project", ["", "p100-065-x", "p100-064-UPPER", "p100-064-a/b", "p100-064-" + "x" * 41]
)
def test_instance_is_narrowly_scoped(project):
    with pytest.raises(stack.StackError):
        stack.instance(project)


@pytest.mark.parametrize(
    "key",
    ["DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH", "DOCKER_CONFIG"],
)
def test_ambient_docker_override_is_rejected_before_docker_call(monkeypatch, key):
    monkeypatch.setenv(key, "unexpected")
    monkeypatch.setattr(stack, "_execute", lambda *a, **kw: pytest.fail("Docker called"))
    with pytest.raises(stack.StackError, match="ambient"):
        stack.local_docker_host()


@pytest.mark.parametrize(
    "host",
    ["tcp://127.0.0.1:2375", "ssh://server", "unix://relative", "unix:///tmp/a?redirect", None],
)
def test_nonlocal_or_malformed_endpoint_refused(monkeypatch, host):
    for key in (
        "DOCKER_HOST",
        "DOCKER_CONTEXT",
        "DOCKER_TLS_VERIFY",
        "DOCKER_CERT_PATH",
        "DOCKER_CONFIG",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(stack, "_execute", lambda *a, **kw: json.dumps(host))
    with pytest.raises(stack.StackError):
        stack.local_docker_host()


def docker_without_daemon():
    docker = object.__new__(stack.Docker)
    docker.project = "p100-064-test"
    return docker


def test_inventory_rejects_same_compose_project_with_wrong_mission(monkeypatch):
    docker = docker_without_daemon()
    monkeypatch.setattr(docker, "command", lambda *a, **kw: "one")
    monkeypatch.setattr(
        docker,
        "inspect",
        lambda *a: {
            "Config": {
                "Labels": {
                    stack.COMPOSE_LABEL: docker.project,
                    stack.MISSION_LABEL: "065",
                    stack.INSTANCE_LABEL: docker.project,
                }
            },
        },
    )
    with pytest.raises(stack.StackError, match="ownership"):
        docker.inventory()


def test_cleanup_only_uses_exact_owned_ids_and_is_repeat_safe(monkeypatch):
    docker = docker_without_daemon()
    existing = {
        "container": [{"Id": "container-owned", "State": {"Running": True}}],
        "network": [{"Id": "network-owned", "Name": docker.project + "-network"}],
        "volume": [{"Name": docker.project + "-data"}],
    }
    absent = {"container": [], "network": [], "volume": []}
    states = iter([existing, absent, absent, absent])
    commands = []
    monkeypatch.setattr(docker, "inventory", lambda: next(states))
    monkeypatch.setattr(docker, "command", lambda *a, **kw: commands.append(a))
    result = stack._remove(docker)
    assert result["cleanup"] == "PASS" and result["remaining"] == absent
    assert commands == [
        ("container", "stop", "--time", "15", "container-owned"),
        ("container", "rm", "container-owned"),
        ("network", "rm", "network-owned"),
        ("volume", "rm", docker.project + "-data"),
    ]
    commands.clear()
    assert stack._remove(docker)["cleanup"] == "PASS"
    assert commands == []


def test_cleanup_failure_never_claims_success(monkeypatch):
    docker = docker_without_daemon()
    remaining = {"container": [], "network": [], "volume": [{"Name": "owned"}]}
    monkeypatch.setattr(docker, "inventory", lambda: remaining)
    monkeypatch.setattr(docker, "command", lambda *a, **kw: "")
    with pytest.raises(stack.StackError, match="remain"):
        stack._remove(docker)


def test_docker_diagnostics_are_not_exposed(monkeypatch):
    monkeypatch.setattr(
        stack.subprocess,
        "run",
        lambda *a, **kw: SimpleNamespace(
            returncode=1,
            stdout="",
            stderr="private diagnostic value",
        ),
    )
    with pytest.raises(stack.StackError) as error:
        stack._execute(["docker"])
    assert "private diagnostic" not in str(error.value)
