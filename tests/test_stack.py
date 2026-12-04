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
    [
        "DOCKER_HOST",
        "DOCKER_CONTEXT",
        "DOCKER_TLS_VERIFY",
        "DOCKER_CERT_PATH",
        "DOCKER_CONFIG",
        "BUILDKIT_HOST",
        "BUILDX_BUILDER",
        "BUILDX_CONFIG",
    ],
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
        "BUILDKIT_HOST",
        "BUILDX_BUILDER",
        "BUILDX_CONFIG",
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
    monkeypatch.setattr(docker, "owned_image", lambda: None)
    monkeypatch.setattr(docker, "command", lambda *a, **kw: commands.append(a))
    result = stack._remove(docker)
    assert result["cleanup"] == "PASS" and result["remaining"] == absent | {"image_tag": []}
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
    monkeypatch.setattr(docker, "owned_image", lambda: None)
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


def test_build_diagnostic_excerpt_is_bounded_and_redacted(monkeypatch):
    monkeypatch.setattr(
        stack.subprocess,
        "run",
        lambda *a, **kw: SimpleNamespace(
            returncode=1,
            stdout="apt failed\n",
            stderr="token=private\n" + "x" * 20000,
        ),
    )
    with pytest.raises(stack.StackError, match="Docker image build") as error:
        stack._execute(["docker", "image", "build", "."])
    excerpt = error.value.build_log_excerpt
    assert len(excerpt) <= 16000 and "private" not in excerpt


@pytest.mark.parametrize(
    "kind,diagnostic",
    [
        ("container", "Error: No such container: p100-064-test-broker"),
        ("network", "Error response from daemon: network p100-064-test-network not found"),
        ("volume", "Error response from daemon: get p100-064-test-data: no such volume"),
    ],
)
def test_exact_missing_resource_inspection_is_expected(monkeypatch, kind, diagnostic):
    names = {"container": "broker", "network": "network", "volume": "data"}
    monkeypatch.setattr(
        stack.subprocess,
        "run",
        lambda *a, **kw: SimpleNamespace(
            returncode=1,
            stdout="[]",
            stderr=diagnostic,
        ),
    )
    assert (
        stack._execute(
            ["docker", kind, "inspect", "p100-064-test-" + names[kind]],
            allow_missing=True,
        )
        is None
    )


@pytest.mark.parametrize(
    "diagnostic",
    [
        "Cannot connect to the Docker daemon: no such file or directory",
        "authorization denied for network p100-064-test-network",
        "Error response from daemon: network unrelated-network not found",
    ],
)
def test_inspection_daemon_auth_or_different_name_errors_are_not_absence(monkeypatch, diagnostic):
    monkeypatch.setattr(
        stack.subprocess,
        "run",
        lambda *a, **kw: SimpleNamespace(
            returncode=1,
            stdout="",
            stderr=diagnostic,
        ),
    )
    with pytest.raises(stack.StackError, match="Docker network inspect failed"):
        stack._execute(
            ["docker", "network", "inspect", "p100-064-test-network"],
            allow_missing=True,
        )


def test_broker_log_redaction_and_bounds():
    text = "ordinary startup\npassword=private\nhttps://user:private@example.test/a\n" + "x" * 20000
    logs = stack._safe_logs(text)
    assert len(logs) <= 16000 and "private" not in logs
    assert "private" not in stack._safe_logs("token: private\nhttps://u:private@example.test/")
    assert stack._safe_logs("password=" + "x" * 20000) == "[sensitive diagnostic line redacted]"


def derived_image(docker):
    return {
        "Id": "sha256:" + "a" * 64,
        "RepoTags": [stack.image_name(docker.project)],
        "Config": {
            "User": "101:101",
            "Labels": {
                stack.MISSION_LABEL: "064",
                stack.INSTANCE_LABEL: docker.project,
                stack.BASE_LABEL: stack.BASE_IMAGE,
            },
        },
    }


@pytest.mark.parametrize("failure", ["mission", "instance", "base", "user", "tag", "id"])
def test_derived_image_ownership_and_provenance_are_required(monkeypatch, failure):
    docker = docker_without_daemon()
    record = derived_image(docker)
    labels = record["Config"]["Labels"]
    if failure in {"mission", "instance", "base"}:
        key = {
            "mission": stack.MISSION_LABEL,
            "instance": stack.INSTANCE_LABEL,
            "base": stack.BASE_LABEL,
        }[failure]
        labels[key] = "unrelated"
    elif failure == "user":
        record["Config"]["User"] = "0:0"
    elif failure == "tag":
        record["RepoTags"] = ["unrelated:latest"]
    else:
        record["Id"] = "unrelated"
    monkeypatch.setattr(docker, "inspect", lambda *a: record)
    with pytest.raises(stack.StackError, match="ownership or provenance"):
        docker.owned_image()


def test_cleanup_removes_only_verified_derived_tag_after_containers(monkeypatch):
    docker = docker_without_daemon()
    record = derived_image(docker)
    # Other tags on the same image must survive: cleanup never uses the image ID or force.
    record["RepoTags"].append("unrelated-shared:latest")
    state = {"container": [{"Id": "owned"}], "network": [], "volume": []}
    inventories = iter([state, {"container": [], "network": [], "volume": []}])
    inspections = iter([record, record, None])
    commands = []
    monkeypatch.setattr(docker, "inventory", lambda: next(inventories))
    monkeypatch.setattr(docker, "inspect", lambda *a: next(inspections))
    monkeypatch.setattr(docker, "command", lambda *a, **kw: commands.append(a))
    result = stack._remove(docker)
    assert commands == [
        ("container", "rm", "owned"),
        ("image", "rm", stack.image_name(docker.project)),
    ]
    assert result["removed"]["image_tag"] == [stack.image_name(docker.project)]
    assert result["remaining"]["image_tag"] == []
    assert "upstream shared image and build cache" in result["retained"]


def test_image_collision_stops_cleanup_before_any_resource_mutation(monkeypatch):
    docker = docker_without_daemon()
    monkeypatch.setattr(docker, "inventory", lambda: {"container": [{"Id": "owned"}]})
    monkeypatch.setattr(docker, "inspect", lambda *a: {"Config": {"Labels": {}}})
    monkeypatch.setattr(docker, "command", lambda *a, **kw: pytest.fail("resource mutated"))
    with pytest.raises(stack.StackError, match="ownership or provenance"):
        stack._remove(docker)


def test_remaining_image_tag_prevents_cleanup_pass(monkeypatch):
    docker = docker_without_daemon()
    monkeypatch.setattr(docker, "inventory", lambda: {"container": [], "network": [], "volume": []})
    monkeypatch.setattr(docker, "inspect", lambda *a: derived_image(docker))
    monkeypatch.setattr(docker, "command", lambda *a, **kw: "")
    with pytest.raises(stack.StackError, match="image tag remains"):
        stack._remove(docker)
