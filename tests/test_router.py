import json
import logging

from router import tester_router as route
from graph import build_graph


# تست 1 - بازگشت به توسعه‌دهنده
def test_return_to_developer():

    state = {
        "is_approved": False,
        "iteration_count": 2,
        "max_iterations": 3,
    }

    result = route(state)

    print("\nRoute before limit:", result)

    assert result == "developer_node"


# تست 2 - توقف هنگام رسیدن به سقف
def test_max_iterations_stops_graph():

    state = {
        "is_approved": False,
        "iteration_count": 3,
        "max_iterations": 3,
    }

    result = route(state)

    print("\nRoute at limit:", result)

    assert result == "human_mediation"


# تست 3 - توقف هنگام عبور از سقف
def test_exceeded_max_iterations():

    state = {
        "is_approved": False,
        "iteration_count": 4,
        "max_iterations": 3,
    }

    result = route(state)

    print("\nRoute above limit:", result)

    assert result == "human_mediation"


# تست 4 - پایان موفق هنگام تایید
def test_approved_route():

    state = {
        "is_approved": True,
        "iteration_count": 2,
        "max_iterations": 3,
    }

    result = route(state)

    print("\nApproved route:", result)

    assert result == "end_node"


# تست 5 - بررسی سقف قابل تنظیم
def test_custom_iteration_limit():

    state = {
        "is_approved": False,
        "iteration_count": 3,
        "max_iterations": 5,
    }

    result = route(state)

    print("\nCustom limit route:", result)

    assert result == "developer_node"


# تست 6 - توقف گراف و ثبت لاگ
def test_human_mediation_log(caplog):

    graph = build_graph()

    with caplog.at_level(logging.WARNING):

        result = graph.invoke(
            {
                "messages": [],
                "iteration_count": 0,
                "max_iterations": 3,
            },
            {"recursion_limit": 15},
        )

    print("\nGraph Status:", result["status"])
    print("Iteration Count:", result["iteration_count"])
    print("Stop Reason:", result["stop_reason"])
    print("History:", result["history"])

    assert result["status"] == "human_mediation"

    assert result["iteration_count"] == 3

    assert result["stop_reason"] == (
        "logical_deadlock_max_iterations"
    )

    assert result["history"] == [
        "developer",
        "tester",
    ] * 3 + ["human_mediation"]

    records = [
        record for record in caplog.records
        if getattr(record, "reason", None)
        == "logical_deadlock_max_iterations"
    ]

    assert len(records) == 1

    event = json.loads(records[0].getMessage())

    print("Structured Log:", event)

    assert event == {
        "reason": "logical_deadlock_max_iterations",
        "iteration_count": 3,
        "max_iterations": 3,
    }