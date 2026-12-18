"""Recover an unresponsive Dagster code-server child through its local proxy."""

import logging
import os
from contextlib import contextmanager
from dataclasses import dataclass
from threading import Event, Thread
from time import monotonic

import grpc
from dagster._core.instance.config import (
    DEFAULT_LOCAL_CODE_SERVER_STARTUP_TIMEOUT,
    dagster_instance_config,
)
from dagster._grpc.__generated__ import dagster_api_pb2 as pb
from dagster._grpc.__generated__.dagster_api_pb2_grpc import DagsterApiStub
from dagster._grpc.types import ListRepositoriesResponse
from dagster._serdes import deserialize_value
from dagster._utils.error import SerializableErrorInfo
from dagster_shared.serdes.errors import DeserializationError

log = logging.getLogger("dagster.code_server.watchdog")

POLL_INTERVAL = 10
PROBE_TIMEOUT = 2
FAILURE_WINDOW = 30
RELOAD_TIMEOUT = 180
RETRY_COOLDOWN = 60
MAX_RELOAD_ATTEMPTS = 3


@dataclass(frozen=True)
class _RepositoryFailure:
    message: str
    load_error: bool = False


def _repository_failure(stub: DagsterApiStub) -> _RepositoryFailure | None:
    try:
        reply = stub.ListRepositories(
            pb.ListRepositoriesRequest(), timeout=PROBE_TIMEOUT
        )
        result = deserialize_value(
            reply.serialized_list_repositories_response_or_error,
            (ListRepositoriesResponse, SerializableErrorInfo),
        )
    except grpc.RpcError as exc:
        return _RepositoryFailure(str(exc.details() or exc))
    except (DeserializationError, ValueError) as exc:
        return _RepositoryFailure(f"Invalid repository response: {exc}")
    if isinstance(result, SerializableErrorInfo):
        return _RepositoryFailure(result.message, load_error=True)
    return None


def _wait_for_recovery(
    stub: DagsterApiStub, stop: Event, duration: int
) -> _RepositoryFailure | None:
    deadline = monotonic() + duration
    while not stop.is_set():
        failure = _repository_failure(stub)
        remaining = deadline - monotonic()
        if failure is None or remaining <= 0:
            return failure
        stop.wait(min(POLL_INTERVAL, remaining))
    return None


def _reload_child(stub: DagsterApiStub, stop: Event, error: str) -> bool:
    for attempt in range(1, MAX_RELOAD_ATTEMPTS + 1):
        if stop.is_set():
            return False

        log.warning(
            "Reloading code-server child (attempt %d/%d): %s",
            attempt,
            MAX_RELOAD_ATTEMPTS,
            error,
        )
        timed_out = False
        try:
            stub.ReloadCode(pb.ReloadCodeRequest(), timeout=RELOAD_TIMEOUT)
        except grpc.RpcError as exc:
            if stop.is_set():
                return False
            timed_out = exc.code() == grpc.StatusCode.DEADLINE_EXCEEDED
            log.warning(
                "Code-server reload RPC failed: %s", exc.details() or exc
            )

        # A timed-out RPC can still be reloading on the server. Observe it
        # without sending another ReloadCode that could queue behind it.
        failure = _wait_for_recovery(
            stub,
            stop,
            RELOAD_TIMEOUT if timed_out else RETRY_COOLDOWN,
        )
        if stop.is_set():
            return False
        if failure is None:
            log.info("Code-server child recovered")
            return True
        error = failure.message
        if timed_out:
            break

    log.error(
        "Code-server watchdog stopped after unsuccessful recovery; "
        "still checking repository readiness: %s",
        error,
    )
    return False


def _recover_or_observe(stub: DagsterApiStub, stop: Event, error: str) -> None:
    if _reload_child(stub, stop, error):
        return

    # Retry limits apply to an outage. A manual or delayed reload can re-arm us.
    while not stop.wait(POLL_INTERVAL):
        if _repository_failure(stub) is None:
            log.info("Code-server child recovered; watchdog rearmed")
            return


def _watch(stub: DagsterApiStub, stop: Event, startup_grace: int) -> None:
    failure = _wait_for_recovery(stub, stop, startup_grace)
    if failure is not None and not stop.is_set():
        log.error(
            "Code-server child did not start within %d seconds: %s",
            startup_grace,
            failure.message,
        )
        # An unreachable proxy could still be loading. A serialized load error
        # confirms that it finished unsuccessfully and can accept a reload.
        while failure is not None and not failure.load_error:
            if stop.wait(POLL_INTERVAL):
                return
            failure = _repository_failure(stub)
        if failure is not None:
            _recover_or_observe(stub, stop, failure.message)

    failed_since = None
    while not stop.wait(POLL_INTERVAL):
        failure = _repository_failure(stub)
        if failure is None:
            failed_since = None
            continue

        now = monotonic()
        if failed_since is None:
            failed_since = now
        elif now - failed_since >= FAILURE_WINDOW:
            _recover_or_observe(stub, stop, failure.message)
            failed_since = None


@contextmanager
def watch_code_server(host: str, port: int):
    # Read the instance settings without initializing storage or other instance services.
    config, _ = dagster_instance_config(os.environ["DAGSTER_HOME"])
    startup_grace = config.get("code_servers", {}).get(
        "local_startup_timeout", DEFAULT_LOCAL_CODE_SERVER_STARTUP_TIMEOUT
    )
    stop = Event()
    host = host.removeprefix("[").removesuffix("]")
    host = {"0.0.0.0": "127.0.0.1", "::": "::1"}.get(host, host)
    address = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
    # Closing the channel also cancels a pending RPC on CLI shutdown.
    with grpc.insecure_channel(address) as channel:
        thread = Thread(
            target=_watch,
            args=(DagsterApiStub(channel), stop, startup_grace),
            name="code-server-watchdog",
            daemon=True,
        )
        thread.start()
        try:
            yield
        finally:
            stop.set()
            channel.close()
            thread.join()
