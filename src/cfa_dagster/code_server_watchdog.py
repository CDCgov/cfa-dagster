"""Recover an unresponsive Dagster code-server child through its local proxy."""

import logging
import os
from collections.abc import Callable
from contextlib import contextmanager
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

log = logging.getLogger("dagster.code_server.watchdog")

POLL_INTERVAL = 10
PING_TIMEOUT = 2
FAILURE_WINDOW = 30
RELOAD_TIMEOUT = 180
RETRY_COOLDOWN = 60
MAX_RELOAD_ATTEMPTS = 3


def _ping_error(stub: DagsterApiStub) -> str | None:
    try:
        stub.Ping(pb.PingRequest(echo="watchdog"), timeout=PING_TIMEOUT)
    except grpc.RpcError as exc:
        return str(exc.details() or exc)
    return None


def _recovery_error(stub: DagsterApiStub) -> str | None:
    error = _ping_error(stub)
    if error is not None:
        return error

    try:
        reply = stub.ListRepositories(
            pb.ListRepositoriesRequest(), timeout=PING_TIMEOUT
        )
        result = deserialize_value(
            reply.serialized_list_repositories_response_or_error,
            (ListRepositoriesResponse, SerializableErrorInfo),
        )
    except grpc.RpcError as exc:
        return str(exc.details() or exc)
    if isinstance(result, SerializableErrorInfo):
        return result.message
    return None


def _wait_for_recovery(
    check: Callable[[], str | None], stop: Event, duration: int
) -> str | None:
    deadline = monotonic() + duration
    while not stop.is_set():
        error = check()
        remaining = deadline - monotonic()
        if error is None or remaining <= 0:
            return error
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
        error = _wait_for_recovery(
            lambda: _recovery_error(stub),
            stop,
            RELOAD_TIMEOUT if timed_out else RETRY_COOLDOWN,
        )
        if stop.is_set():
            return False
        if error is None:
            log.info("Code-server child recovered")
            return True
        if timed_out:
            break

    log.error(
        "Code-server watchdog stopped after unsuccessful recovery: %s", error
    )
    return False


def _watch(stub: DagsterApiStub, stop: Event, startup_grace: int) -> None:
    error = _wait_for_recovery(lambda: _ping_error(stub), stop, startup_grace)
    if error is not None:
        log.error(
            "Code-server child did not start within %d seconds: %s",
            startup_grace,
            error,
        )
        # Allow slow startup or a manual reload to arm the watchdog later.
        while not stop.wait(POLL_INTERVAL) and _ping_error(stub) is not None:
            pass

    failed_since = None
    while not stop.wait(POLL_INTERVAL):
        error = _ping_error(stub)
        if error is None:
            failed_since = None
            continue

        now = monotonic()
        if failed_since is None:
            failed_since = now
        elif now - failed_since >= FAILURE_WINDOW:
            if not _reload_child(stub, stop, error):
                return
            failed_since = None


@contextmanager
def watch_code_server(port: int):
    # Read the instance settings without initializing storage or other instance services.
    config, _ = dagster_instance_config(os.environ["DAGSTER_HOME"])
    startup_grace = config.get("code_servers", {}).get(
        "local_startup_timeout", DEFAULT_LOCAL_CODE_SERVER_STARTUP_TIMEOUT
    )
    stop = Event()
    # Closing the channel also cancels a pending RPC on CLI shutdown.
    with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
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
