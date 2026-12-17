from unittest.mock import Mock

import grpc
import pytest
from dagster._core.instance.config import (
    DEFAULT_LOCAL_CODE_SERVER_STARTUP_TIMEOUT,
)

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

    with watchdog.watch_code_server(port=4000):
        assert thread.call_args.kwargs["args"][2] == expected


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
    ping = Mock(side_effect=[None, "unreachable", None, *["unreachable"] * 5])
    monkeypatch.setattr(watchdog, "_ping_error", ping)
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
        "_ping_error",
        lambda stub: "not listening" if clock.now < 200 else None,
    )
    reload_child = Mock()
    monkeypatch.setattr(watchdog, "_reload_child", reload_child)

    watchdog._watch(Mock(), clock, startup_grace=180)

    reload_child.assert_not_called()


def test_reload_timeout_observes_recovery_without_retry(monkeypatch):
    clock = FakeClock(stop_at=240)
    monkeypatch.setattr(watchdog, "monotonic", lambda: clock.now)
    monkeypatch.setattr(
        watchdog, "_recovery_error", Mock(side_effect=["still down", None])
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
        watchdog, "_recovery_error", lambda stub: "definitions failed to load"
    )
    stub = Mock()

    assert not watchdog._reload_child(stub, clock, "unreachable")
    assert stub.ReloadCode.call_count == 3
    assert clock.now == 180
