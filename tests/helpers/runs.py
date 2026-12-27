"""Runs for integration tests: wait for one an admin endpoint started."""

from typing import Any

import pytest

from anypod.db.types import RunStatus

from .test_client import ClientProtocol

RUN_WAIT_SECONDS = 50
_RUN_POLLS = 6


def finished_run(client: ClientProtocol, run: dict[str, Any]) -> dict[str, Any]:
    """Return a run once it finishes, reading it again while it is still going.

    Args:
        client: The admin test client.
        run: The run as an endpoint returned it.

    Returns:
        The finished run.
    """
    for _ in range(_RUN_POLLS):
        if run["status"] not in (RunStatus.QUEUED.value, RunStatus.RUNNING.value):
            return run
        resp = client.get(
            f"/admin/runs/{run['run_id']}", params={"wait": RUN_WAIT_SECONDS}
        )
        assert resp.status_code == 200
        run = resp.json()
    pytest.fail(f"Run {run['run_id']} did not finish; it is {run['status']}.")
