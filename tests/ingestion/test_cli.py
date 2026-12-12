import os
import signal
import threading
import time

import httpx
import pytest

import ingestion.cli as cli_module
from ingestion.cli import _build_parser, build_registry, configure_logging, main, run_loop, run_once
from ingestion.config import IngestionSettings
from ingestion.sources.base import IngestionResult


class _FakeConnector:
    def __init__(self, name: str, statuses: list[str]):
        self.name = name
        self._statuses = list(statuses)
        self.calls = 0

    def run(self, storage, state, settings, client, now_fn=None) -> IngestionResult:
        self.calls += 1
        status = self._statuses.pop(0) if self._statuses else "success"
        if status == "raise":
            raise RuntimeError("transient network error")
        return IngestionResult(
            source=self.name,
            status=status,
            records_written=1,
            files_written=[],
            details={},
        )


def test_cli_run_returns_nonzero_on_failure_and_help_exits_zero(tmp_path):
    settings = IngestionSettings(_env_file=None, storage_uri=str(tmp_path / "bronze"))
    ok = _FakeConnector("truth_social", ["success"])
    bad = _FakeConnector("binance", ["partial_failure"])
    registry = {"truth_social": ok, "binance": bad}

    assert run_once("truth_social", settings, registry=registry) == 0
    assert run_once("all", settings, registry=registry) == 1
    with pytest.raises(SystemExit) as exc:
        main(["--help"])
    assert exc.value.code == 0


def test_cli_loop_survives_transient_error_and_stops_cleanly(tmp_path, caplog):
    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        poll_interval_seconds=1,
    )
    flaky = _FakeConnector("truth_social", ["raise", "success"])
    stop_event = threading.Event()

    def sleep_or_stop(seconds: float) -> bool:
        if flaky.calls >= 2:
            stop_event.set()
            return True
        return stop_event.wait(0)

    with caplog.at_level("ERROR"):
        exit_code = run_loop(
            "truth_social",
            settings,
            registry={"truth_social": flaky},
            stop_event=stop_event,
            sleep_fn=sleep_or_stop,
        )
    assert exit_code == 0
    assert flaky.calls == 2
    assert "truth_social" in caplog.text and "transient network error" in caplog.text


def test_cli_configure_logging_writes_failures_to_log_file(tmp_path):
    log_path = tmp_path / "logs" / "ingestion.log"
    configure_logging(str(log_path))
    try:
        settings = IngestionSettings(
            _env_file=None,
            storage_uri=str(tmp_path / "bronze"),
            log_file=str(log_path),
        )
        bad = _FakeConnector("binance", ["raise"])
        assert run_once("binance", settings, registry={"binance": bad}) == 1
    finally:
        configure_logging(None)

    assert log_path.is_file()
    contents = log_path.read_text(encoding="utf-8")
    assert "binance" in contents and "transient network error" in contents


def test_cli_loop_sigint_sets_stop_event_without_logging_in_signal_handler(
    tmp_path, monkeypatch, caplog
):
    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        poll_interval_seconds=1,
    )
    ok = _FakeConnector("truth_social", ["success"])
    stop_event = threading.Event()
    orig_info = cli_module.logger.info

    def _boom_info(*args, **kwargs):
        raise RuntimeError("reentrant call inside buffered stream writer")

    def sleep_and_signal(seconds: float) -> bool:
        # Simulate signal arriving mid-I/O on the main thread
        monkeypatch.setattr(cli_module.logger, "info", _boom_info)
        try:
            os.kill(os.getpid(), signal.SIGINT)
        finally:
            monkeypatch.setattr(cli_module.logger, "info", orig_info)
        return stop_event.is_set()

    with caplog.at_level("INFO"):
        exit_code = run_loop(
            "truth_social",
            settings,
            registry={"truth_social": ok},
            stop_event=stop_event,
            sleep_fn=sleep_and_signal,
        )

    assert exit_code == 0
    assert stop_event.is_set()
    assert ok.calls == 1
    assert "Received signal" in caplog.text


def test_cli_registry_and_mempool_source_selection(tmp_path):
    assert set(build_registry()) == {"truth_social", "binance", "mempool_space"}
    args = _build_parser().parse_args(["run", "--source", "mempool_space"])
    assert args.source == "mempool_space"

    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        ingestion_lag_minutes=0,
    )
    from ingestion.state import StateStore
    from ingestion.storage import BronzeStorage

    StateStore(BronzeStorage(settings.storage_uri)).put_json(
        "mempool_space", {"last_block_height": 10}
    )
    with httpx.Client(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, text="10"))
    ) as client:
        assert run_once("mempool_space", settings, client=client) == 0


def test_cli_loop_interrupts_long_connector_sleep_and_skips_remaining(tmp_path, monkeypatch):
    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        poll_interval_seconds=60,
    )
    stop_event = threading.Event()
    called_sleep_args: list[float] = []

    assert not issubclass(cli_module._ShutdownRequested, Exception)

    class _SleepingConnector:
        name = "truth_social"

        def __init__(self, sleep_fn=time.sleep):
            self.sleep_fn = sleep_fn

        def run(self, storage, state, settings, client, now_fn=None) -> IngestionResult:
            assert self.sleep_fn is not time.sleep, "expected interruptible sleep_fn"
            called_sleep_args.append(3600.0)
            self.sleep_fn(3600.0)
            return IngestionResult(
                source=self.name,
                status="success",
                records_written=0,
                files_written=[],
                details={},
            )

    binance_fake = _FakeConnector("binance", ["success"])
    mempool_fake = _FakeConnector("mempool_space", ["success"])
    monkeypatch.setattr(cli_module, "TruthSocialConnector", _SleepingConnector)
    monkeypatch.setattr(cli_module, "BinanceConnector", lambda sleep_fn=time.sleep: binance_fake)
    monkeypatch.setattr(
        cli_module,
        "MempoolSpaceConnector",
        lambda sleep_fn=time.sleep: mempool_fake,
    )

    timer = threading.Timer(0.05, stop_event.set)
    timer.start()
    start = time.monotonic()
    try:
        exit_code = run_loop("all", settings, stop_event=stop_event)
    finally:
        timer.cancel()
        timer.join()
    elapsed = time.monotonic() - start

    assert exit_code == 0
    assert elapsed < 2.0
    assert called_sleep_args == [3600.0]
    assert binance_fake.calls == 0
    assert mempool_fake.calls == 0

    # run_once skips remaining connectors when stop_event is set
    first = _FakeConnector("truth_social", ["success"])
    second = _FakeConnector("binance", ["success"])

    class _StopAfterFirst(_FakeConnector):
        def run(self, storage, state, settings, client, now_fn=None) -> IngestionResult:
            stop_event_local.set()
            return super().run(storage, state, settings, client, now_fn=now_fn)

    stop_event_local = threading.Event()
    stopper = _StopAfterFirst("truth_social", ["success"])
    assert (
        run_once(
            "all",
            settings,
            registry={"truth_social": stopper, "binance": second},
            stop_event=stop_event_local,
        )
        == 0
    )
    assert stopper.calls == 1
    assert second.calls == 0

    assert (
        run_once(
            "all",
            settings,
            registry={"truth_social": first, "binance": second},
            stop_event=stop_event_local,
        )
        == 0
    )
    assert first.calls == 0
    assert second.calls == 0
