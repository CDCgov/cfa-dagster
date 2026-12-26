from unittest.mock import Mock

import grpc
import pytest
from dagster._core.instance.config import (
    DEFAULT_LOCAL_CODE_SERVER_STARTUP_TIMEOUT,
)
from dagster._serdes import serialize_value
from dagster._utils.error import SerializableErrorInfo

from cfa_dagster import code_server_watchdog as watchdog


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        ("{}\n", DEFAULT_LOCAL_CODE_SERVER_STARTUP_TIMEOUT),
        (
            "code_servers:\n  reload_timeout: 240\n",
            DEFAULT_LOCAL_CODE_SERVER_STARTUP_TIMEOUT,
        ),
        ("code_servers:\n  local_startup_timeout: 75\n", 75),
    ],
)
def test_watchdog_uses_dagster_startup_timeout(
    tmp_path, monkeypatch, config, expected
):
    (tmp_path / "dagster.yaml").write_text(config)
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))
    thread = Mock()
    monkeypatch.setattr(watchdog, "Thread", thread)

    with watchdog.watch_code_server("127.0.0.1", 4000):
        assert thread.call_args.kwargs["args"][2] == expected


@pytest.mark.parametrize(
    ("host", "target"),
    [
        ("0.0.0.0", "127.0.0.1:4000"),
        ("127.0.0.2", "127.0.0.2:4000"),
        ("::", "[::1]:4000"),
        ("[::1]", "[::1]:4000"),
    ],
)
def test_watchdog_connects_to_the_bind_address(monkeypatch, host, target):
    monkeypatch.setattr(
        watchdog, "dagster_instance_config", Mock(return_value=({}, None))
    )
    monkeypatch.setenv("DAGSTER_HOME", "/unused")
    monkeypatch.setattr(watchdog, "Thread", Mock())
    channel = Mock(wraps=grpc.insecure_channel)
    monkeypatch.setattr(watchdog.grpc, "insecure_channel", channel)

    with watchdog.watch_code_server(host, 4000):
        channel.assert_called_once_with(target)


class FakeClock:
    def __init__(self, stop_at):
        self.now = 0
        self.stop_at = stop_at

    def wait(self, seconds):
        self.now += seconds
        return self.is_set()

    def is_set(self):
        return self.now >= self.stop_at


def test_watchdog_requires_continuous_failure(monkeypatch):
    clock = FakeClock(stop_at=80)
    monkeypatch.setattr(watchdog, "monotonic", lambda: clock.now)
    failure = watchdog._RepositoryFailure("unreachable")
    probe = Mock(side_effect=[None, failure, None, *[failure] * 5])
    monkeypatch.setattr(watchdog, "_repository_failure", probe)
    reload_times = []

    def reload_child(stub, stop, error):
        reload_times.append(clock.now)
        return True

    monkeypatch.setattr(watchdog, "_reload_child", reload_child)
    watchdog._watch(Mock(), clock, startup_grace=180)

    # The failure at t=10 was cleared at t=20. Reload at t=60,
    # after the next failure at t=30 has persisted for 30 seconds.
    assert reload_times == [60]


def test_watchdog_does_not_reload_during_slow_startup(monkeypatch):
    clock = FakeClock(stop_at=220)
    monkeypatch.setattr(watchdog, "monotonic", lambda: clock.now)
    monkeypatch.setattr(
        watchdog,
        "_repository_failure",
        lambda stub: (
            watchdog._RepositoryFailure("not listening")
            if clock.now < 200
            else None
        ),
    )
    reload_child = Mock()
    monkeypatch.setattr(watchdog, "_reload_child", reload_child)

    watchdog._watch(Mock(), clock, startup_grace=180)

    reload_child.assert_not_called()


@pytest.mark.parametrize("failure_at", [10, 200])
def test_watchdog_recovers_from_confirmed_startup_failure(
    monkeypatch, failure_at
):
    clock = FakeClock(stop_at=220)
    monkeypatch.setattr(watchdog, "monotonic", lambda: clock.now)
    reload_times = []

    def repository_failure(stub):
        if reload_times:
            return None
        if clock.now < failure_at:
            return watchdog._RepositoryFailure("proxy not listening")
        return watchdog._RepositoryFailure(
            "definitions failed", load_error=True
        )

    def reload_child(stub, stop, error):
        assert error == "definitions failed"
        reload_times.append(clock.now)
        return True

    monkeypatch.setattr(watchdog, "_repository_failure", repository_failure)
    monkeypatch.setattr(watchdog, "_reload_child", reload_child)

    watchdog._watch(Mock(), clock, startup_grace=180)

    assert reload_times == [max(180, failure_at)]


def test_repository_load_error_triggers_recovery_even_if_child_responds(
    monkeypatch,
):
    clock = FakeClock(stop_at=60)
    monkeypatch.setattr(watchdog, "monotonic", lambda: clock.now)
    healthy = watchdog.ListRepositoriesResponse(
        [], executable_path=None, repository_code_pointer_dict={}
    )
    load_error = SerializableErrorInfo(
        message="definitions failed", stack=[], cls_name="ImportError"
    )
    stub = Mock()
    stub.ListRepositories.side_effect = lambda *args, **kwargs: (
        watchdog.pb.ListRepositoriesReply(
            serialized_list_repositories_response_or_error=serialize_value(
                load_error if 10 <= clock.now <= 40 else healthy
            )
        )
    )
    reload_child = Mock(return_value=True)
    monkeypatch.setattr(watchdog, "_reload_child", reload_child)

    watchdog._watch(stub, clock, startup_grace=180)

    reload_child.assert_called_once_with(stub, clock, "definitions failed")
    stub.Ping.assert_not_called()


def test_watchdog_rearms_after_manual_recovery(monkeypatch):
    clock = FakeClock(stop_at=130)
    monkeypatch.setattr(watchdog, "monotonic", lambda: clock.now)
    failure = watchdog._RepositoryFailure("unreachable")
    monkeypatch.setattr(
        watchdog,
        "_repository_failure",
        lambda stub: (
            failure if 10 <= clock.now < 80 or clock.now >= 90 else None
        ),
    )
    reload_times = []

    def reload_child(stub, stop, error):
        reload_times.append(clock.now)
        return False

    monkeypatch.setattr(watchdog, "_reload_child", reload_child)

    watchdog._watch(Mock(), clock, startup_grace=180)

    assert reload_times == [40, 120]


def test_reload_timeout_observes_recovery_without_retry(monkeypatch):
    clock = FakeClock(stop_at=240)
    monkeypatch.setattr(watchdog, "monotonic", lambda: clock.now)
    monkeypatch.setattr(
        watchdog,
        "_repository_failure",
        Mock(side_effect=[watchdog._RepositoryFailure("still down"), None]),
    )
    stub = Mock()

    class DeadlineExceeded(grpc.RpcError):
        def code(self):
            return grpc.StatusCode.DEADLINE_EXCEEDED

        def details(self):
            return "deadline exceeded"

    stub.ReloadCode.side_effect = DeadlineExceeded
    assert watchdog._reload_child(stub, clock, "unreachable")
    assert stub.ReloadCode.call_count == 1
    assert stub.ReloadCode.call_args.kwargs["timeout"] == 180


def test_reload_attempts_are_bounded(monkeypatch):
    clock = FakeClock(stop_at=240)
    monkeypatch.setattr(watchdog, "monotonic", lambda: clock.now)
    monkeypatch.setattr(
        watchdog,
        "_repository_failure",
        lambda stub: watchdog._RepositoryFailure("definitions failed to load"),
    )
    stub = Mock()

    assert not watchdog._reload_child(stub, clock, "unreachable")
    assert stub.ReloadCode.call_count == 3
    assert clock.now == 180
