import pytest


@pytest.mark.local
def test_worker_capacity_counts_managers_not_reports(monkeypatch) -> None:
    import pandas as pd

    from parsl.monitoring.visualization.plots.default import (
        workflow_resource_plots as plots,
    )

    def stamp(seconds):
        return pd.Timestamp("2020-01-01") + pd.Timedelta(seconds=seconds)

    tasks = pd.DataFrame([{"task_try_time_launched": stamp(0),
                           "task_try_time_running": stamp(1),
                           "task_try_time_returned": stamp(5)}])
    nodes = pd.DataFrame([
        (stamp(3), "a", 8, False), (stamp(1), "a", 8, True),
        (stamp(1), "a", 8, True), (stamp(2), "b", 4, True),
        (stamp(6), "b", 4, False),
    ], columns=["timestamp", "uid", "worker_count", "active"])
    monkeypatch.setattr(plots, "plot", lambda fig, **kwargs: fig)
    fig = plots.worker_efficiency(tasks, nodes)
    assert list(fig.data[1].y) == [0, 8, 12, 4, 4, 4]
