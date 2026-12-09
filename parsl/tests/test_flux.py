import concurrent.futures as cf
import os

import pytest

from parsl.app.errors import AppException
from parsl.executors.flux.executor import (
    FluxExecutor,
    FluxFutureWrapper,
    _complete_future,
)

try:
    import flux.job.executor  # noqa: F401
except ImportError:
    FLUX_AVAIL = False
else:
    FLUX_AVAIL = True

require_flux = pytest.mark.skipif(
    not FLUX_AVAIL, reason="Flux not available, test will fail"
)
ERRMSG = "Some error message"


def multiply(x, y):
    return x * y


def bad_foo():
    raise ValueError(ERRMSG)


@require_flux
@pytest.mark.local
def test_multiply():
    with FluxExecutor() as executor:
        executor.start()
        futures = [executor.submit(multiply, {}, i, 7) for i in range(5)]
        for i, future in enumerate(futures):
            assert future.result() == i * 7
            assert future.done()
            assert future.exception() is None
            assert isinstance(future, FluxFutureWrapper)


@require_flux
@pytest.mark.local
def test_except():
    with FluxExecutor() as executor:
        executor.start()
        future = executor.submit(bad_foo, {})
        with pytest.raises(ValueError, match=ERRMSG):
            future.result()
        assert isinstance(future.exception(), ValueError)


@require_flux
@pytest.mark.local
@pytest.mark.skipif(
    not hasattr(os, "sched_getaffinity") or len(os.sched_getaffinity(0)) < 2,
    reason="Not Linux or too few CPUs",
)
def test_affinity():
    with FluxExecutor() as executor:
        executor.start()
        future = executor.submit(os.sched_getaffinity, {"cores_per_task": 2}, 0)
        assert len(future.result()) > 1


@require_flux
@pytest.mark.local
def test_cancel():
    with FluxExecutor() as executor:
        executor.start()
        futures = [executor.submit(multiply, {}, i, 9) for i in range(3)]
        for i, future in enumerate(futures):
            if future.cancel():
                assert future.cancelled()
                assert future.done()
                with pytest.raises(cf.CancelledError):
                    future.exception()
                with pytest.raises(cf.CancelledError):
                    future.result()
            else:
                assert future.running()
                assert future.done()
                assert not future.cancelled()
                assert future.result() == i * 9


@pytest.mark.local
def test_future_cancel():
    underlying_future = cf.Future()
    wrapper_future = FluxFutureWrapper()
    wrapper_future._flux_future = underlying_future
    assert not wrapper_future.done()
    assert not wrapper_future.running()
    assert not wrapper_future.cancelled()
    assert wrapper_future.cancel()  # should cancel underlying future
    assert wrapper_future.cancel()  # try again for good measure
    assert wrapper_future.cancelled()
    assert wrapper_future.done()
    assert underlying_future.cancelled()
    assert underlying_future.done()


@pytest.mark.local
def test_future_running():
    underlying_future = cf.Future()
    wrapper_future = FluxFutureWrapper()
    assert not underlying_future.running()
    assert underlying_future.set_running_or_notify_cancel()
    assert underlying_future.running()
    assert not wrapper_future.running()
    wrapper_future._flux_future = underlying_future
    assert wrapper_future.running()


@pytest.mark.local
def test_future_callback_returncode():
    testfile = ".fluxexecutortest.txt"
    returncode = 1
    underlying_future = cf.Future()
    wrapper_future = FluxFutureWrapper()
    wrapper_future._flux_future = underlying_future
    underlying_future.add_done_callback(
        lambda fut: _complete_future(testfile, wrapper_future, fut)
    )
    underlying_future.set_result(returncode)
    assert wrapper_future.done()
    assert isinstance(wrapper_future.exception(), AppException)


@pytest.mark.local
def test_future_callback_nofile():
    testfile = ".fluxexecutortest.txt"
    returncode = 0
    if os.path.isfile(testfile):
        os.remove(testfile)
    underlying_future = cf.Future()
    wrapper_future = FluxFutureWrapper()
    wrapper_future._flux_future = underlying_future
    underlying_future.add_done_callback(
        lambda fut: _complete_future(testfile, wrapper_future, fut)
    )
    underlying_future.set_result(returncode)
    assert wrapper_future.done()
    assert isinstance(wrapper_future.exception(), FileNotFoundError)


@pytest.mark.local
def test_future_callback_flux_exception():
    underlying_future = cf.Future()
    wrapper_future = FluxFutureWrapper()
    wrapper_future._flux_future = underlying_future
    underlying_future.add_done_callback(
        lambda fut: _complete_future(".fluxexecutortest.txt", wrapper_future, fut)
    )
    underlying_future.set_exception(ValueError())
    assert wrapper_future.done()
    assert isinstance(wrapper_future.exception(), ValueError)


@pytest.mark.local
def test_future_cancel_no_underlying_future():
    wrapper_future = FluxFutureWrapper()
    assert wrapper_future.cancel()
    assert wrapper_future.cancelled()
    assert not wrapper_future.running()


class _FakeProvider:
    """Records the launch command instead of running it."""

    def __init__(self):
        self.script_dir = None
        self.launch_cmd = None

    def submit(self, command, tasks_per_node):
        self.launch_cmd = command
        return "fake-job-id"

    def status(self, job_ids):
        from parsl.jobs.states import JobState, JobStatus

        return [JobStatus(JobState.RUNNING) for _ in job_ids]


class _StubFluxJobExecutor:
    """Stand-in for ``flux.job.FluxExecutor`` that records its URI."""

    instances: list = []

    def __init__(self, handle_args=(), **kwargs):
        self.uri = handle_args[0]
        _StubFluxJobExecutor.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


@pytest.fixture
def stub_flux(monkeypatch):
    """Make ``import flux.job`` succeed without a Flux installation."""
    import sys
    import types

    flux_mod = types.ModuleType("flux")
    job_mod = types.ModuleType("flux.job")
    job_mod.FluxExecutor = _StubFluxJobExecutor
    flux_mod.job = job_mod
    monkeypatch.setitem(sys.modules, "flux", flux_mod)
    monkeypatch.setitem(sys.modules, "flux.job", job_mod)
    _StubFluxJobExecutor.instances = []
    return _StubFluxJobExecutor


def _start_submission_thread(tmp_path, cert_dir, try_assert):
    """Run ``_submit_wrapper`` against a fake provider; return the bound port."""
    import queue
    import threading

    from parsl.executors.flux.executor import _submit_wrapper

    provider = _FakeProvider()
    stop_event = threading.Event()
    thread = threading.Thread(
        target=_submit_wrapper,
        args=(
            queue.Queue(),
            stop_event,
            str(tmp_path),
            {},
            provider,
            None,
            "flux",
            "{port}",
        ),
        kwargs={"cert_dir": cert_dir},
        daemon=True,
    )
    thread.start()
    try_assert(
        lambda: provider.launch_cmd is not None,
        "executor never submitted a launch command",
        timeout_ms=10000,
    )
    return int(provider.launch_cmd), stop_event, thread


@pytest.mark.local
def test_unauthenticated_peer_rejected(tmp_path, stub_flux, try_assert):
    """A peer without the client certificate cannot deliver a URI."""
    import time

    import zmq

    from parsl import curvezmq

    cert_dir = curvezmq.create_certificates(tmp_path)
    port, stop_event, thread = _start_submission_thread(tmp_path, cert_dir, try_assert)
    try:
        with zmq.Context() as ctx, ctx.socket(zmq.REQ) as attacker:
            attacker.setsockopt(zmq.LINGER, 0)
            attacker.connect(f"tcp://127.0.0.1:{port}")
            attacker.send(b"local:///tmp/attacker/local")
            assert not attacker.poll(1000)
        time.sleep(1)
        assert not stub_flux.instances

        # the legitimate manager still gets through afterwards
        client_ctx = curvezmq.ClientContext(cert_dir)
        try:
            with client_ctx.socket(zmq.REQ) as manager:
                manager.setsockopt(zmq.LINGER, 0)
                manager.connect(f"tcp://127.0.0.1:{port}")
                manager.send(b"local:///real/uri")
                try_assert(
                    lambda: bool(stub_flux.instances),
                    "executor never received the manager's URI",
                    timeout_ms=10000,
                )
                assert stub_flux.instances[0].uri == b"local:///real/uri"
                stop_event.set()
                assert manager.poll(10000)
                assert manager.recv() == b"shutdown"
        finally:
            client_ctx.term()
    finally:
        stop_event.set()
        thread.join(timeout=10)
    assert not thread.is_alive()


@pytest.mark.local
def test_unencrypted_mode(tmp_path, stub_flux, try_assert):
    """With encryption disabled, a plain ZMQ client can connect."""
    import zmq

    port, stop_event, thread = _start_submission_thread(tmp_path, None, try_assert)
    try:
        with zmq.Context() as ctx, ctx.socket(zmq.REQ) as manager:
            manager.setsockopt(zmq.LINGER, 0)
            manager.connect(f"tcp://127.0.0.1:{port}")
            manager.send(b"local:///real/uri")
            try_assert(
                lambda: bool(stub_flux.instances),
                "executor never received the manager's URI",
                timeout_ms=10000,
            )
            stop_event.set()
            assert manager.poll(10000)
            assert manager.recv() == b"shutdown"
    finally:
        stop_event.set()
        thread.join(timeout=10)
    assert not thread.is_alive()


@pytest.mark.local
def test_launch_cmd_requires_cert_dir(tmp_path):
    import sys

    with pytest.raises(ValueError, match="cert_dir"):
        FluxExecutor(
            working_dir=str(tmp_path),
            flux_path=sys.executable,
            launch_cmd="{flux} start {python} {manager} {protocol} {hostname} {port}",
        )
    # allowed when encryption is disabled
    ex = FluxExecutor(
        working_dir=str(tmp_path),
        flux_path=sys.executable,
        launch_cmd="{flux} start {python} {manager} {protocol} {hostname} {port}",
        encrypted=False,
    )
    assert ex.cert_dir is None


@pytest.mark.local
def test_default_launch_cmd_passes_cert_dir(tmp_path):
    import sys

    ex = FluxExecutor(working_dir=str(tmp_path), flux_path=sys.executable)
    assert ex.cert_dir == os.path.join(str(tmp_path), "certificates")
    assert "--cert-dir {cert_dir}" in ex.launch_cmd
