import json
import pytest

from activities import (
    run_graph_activity,
    SnapshotActivities,
)

from tests.test_project_status import project  # noqa: F401


# تست اجرای گراف و تبدیل اطلاعات به JSON
@pytest.mark.asyncio
async def test_run_graph_activity_json():

    state = await run_graph_activity(
        "Write a calculator"
    )

    assert state["status"] == "human_mediation"
    assert state["iteration_count"] == 3
    assert len(state["conflicts"]) == 3
    assert state["messages"][0]["type"] == "human"

    assert json.loads(json.dumps(state)) == state


# تست حفظ اطلاعات قبلی بعد از تصمیم انسان
@pytest.mark.asyncio
async def test_graph_keeps_context_after_decision():

    state = await run_graph_activity(
        "Write a calculator"
    )

    result = await run_graph_activity(
        "Write a calculator",
        state,
        "Fix the bug",
    )

    assert result["mediation_decision"] == "Fix the bug"

    assert result["messages"][:len(state["messages"])] == state["messages"]

    assert result["messages"][len(state["messages"])]["data"]["content"] == "Fix the bug"

    assert result["iteration_count"] == 3


# تست ذخیره واقعی چک‌پوینت در PostgreSQL
@pytest.mark.asyncio
async def test_save_freeze_activity(project):

    pool, project_id, run_id = project

    state = await run_graph_activity(
        "Write a calculator"
    )

    activities = SnapshotActivities(pool)

    snapshot_id = await activities.save_freeze(
        project_id,
        run_id,
        1,
        state,
    )

    row = await pool.fetchrow(
        """
        SELECT
            s.workflow_run_id,
            s.state_data,
            p.status,
            p.paused_at
        FROM execution_states s
        JOIN projects p ON p.id = s.project_id
        WHERE s.id = $1 AND p.id = $2
        """,
        snapshot_id,
        project_id,
    )

    assert row["workflow_run_id"] == run_id
    assert row["status"] == "Waiting_for_Human"
    assert row["paused_at"] is not None

    assert json.loads(row["state_data"]) == {
        **state,
        "status": "Waiting_for_Human",
    }