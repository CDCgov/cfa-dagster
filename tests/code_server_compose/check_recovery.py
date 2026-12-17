"""Run with: python tests/code_server_compose/check_recovery.py"""

import json
import subprocess
import time
import uuid
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen

COMPOSE = [
    "docker",
    "compose",
    "-p",
    f"watchdog-test-{uuid.uuid4().hex[:8]}",
    "-f",
    str(Path(__file__).with_name("compose.yaml")),
]
WORKSPACE_QUERY = """
{
  workspaceOrError {
    ... on Workspace {
      locationEntries { name locationOrLoadError { __typename } }
    }
  }
}
"""
RELOAD_QUERY = """
mutation {
  reloadRepositoryLocation(repositoryLocationName: "watchdog-test") {
    ... on WorkspaceLocationEntry { locationOrLoadError { __typename } }
  }
}
"""


def compose(*args, capture=False):
    return subprocess.run(
        [*COMPOSE, *args], check=True, text=True, capture_output=capture
    ).stdout


def server_id():
    try:
        return compose(
            "exec",
            "-T",
            "code-location",
            "python",
            "-c",
            "from dagster._grpc.client import DagsterGrpcClient; "
            "print(DagsterGrpcClient(port=4000).get_server_id(timeout=2))",
            capture=True,
        ).strip()
    except subprocess.CalledProcessError:
        return None


def graphql(url, query):
    request = Request(
        url,
        data=json.dumps({"query": query}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=10) as response:
        result = json.load(response)
    if result.get("errors"):
        raise AssertionError(result["errors"])
    return result["data"]


def location_status(url):
    data = graphql(url, WORKSPACE_QUERY)
    entries = data["workspaceOrError"]["locationEntries"]
    return entries[0]["locationOrLoadError"]["__typename"]


def wait_for(predicate, description, timeout=100):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except (URLError, ConnectionError, TimeoutError):
            pass
        time.sleep(1)
    raise AssertionError(f"Timed out waiting for {description}")


def main():
    try:
        compose("up", "--build", "-d")
        address = compose("port", "webserver", "3000", capture=True).strip()
        url = f"http://{address}/graphql"
        loaded = "RepositoryLocation"
        wait_for(
            lambda: location_status(url) == loaded, "initial workspace load"
        )
        original_id = wait_for(server_id, "initial child server ID")
        original_container = compose("ps", "-q", "code-location", capture=True)

        # Exercise the same reload mutation as the UI first. Its normal child
        # replacement should not trigger recovery from the local watchdog.
        reload_result = graphql(url, RELOAD_QUERY)["reloadRepositoryLocation"]
        assert reload_result["locationOrLoadError"]["__typename"] == loaded
        manual_id = server_id()
        assert manual_id and manual_id != original_id
        # Give the watchdog at least one polling interval with a healthy child
        # before injecting the crash.
        time.sleep(12)
        assert server_id() == manual_id

        compose(
            "exec",
            "-T",
            "code-location",
            "python",
            "-c",
            """
import psutil
from dagster._core.errors import DagsterUserCodeUnreachableError
from dagster._grpc.client import DagsterGrpcClient

children = [
    child for child in psutil.Process(1).children()
    if "api" in child.cmdline() and "grpc" in child.cmdline()
]
assert len(children) == 1, children
children[0].kill()
client = DagsterGrpcClient(port=4000)
try:
    client.get_server_id(timeout=2)
except DagsterUserCodeUnreachableError:
    pass
else:
    raise AssertionError("Child still responds after SIGKILL")
assert client.health_check_query() == "SERVING", "Proxy must stay up"
""",
        )
        wait_for(
            lambda: location_status(url) == "PythonError",
            "workspace load error",
        )
        replacement_id = wait_for(
            lambda: (
                (current := server_id()) and current != manual_id and current
            ),
            "replacement child",
        )
        wait_for(
            lambda: location_status(url) == loaded,
            "automatic workspace refresh",
        )
        assert (
            compose("ps", "-q", "code-location", capture=True)
            == original_container
        )
        wait_for(
            lambda: (
                "Code-server child recovered"
                in compose("logs", "code-location", capture=True)
            ),
            "watchdog repository verification",
        )
        logs = compose("logs", "code-location", capture=True)
        assert logs.count("Reloading code-server child") == 1, logs
        print(f"Recovered in place: {manual_id} -> {replacement_id}")
        time.sleep(30)
    except Exception:
        compose("logs")
        raise
    finally:
        compose("down")


if __name__ == "__main__":
    main()
