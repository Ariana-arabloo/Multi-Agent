from unittest.mock import Mock

from langchain_core.messages import HumanMessage
from graph import build_graph


# پاسخ رد شده توسط تستر
REJECTED = {
    "is_passed": False,
    "bugs_found": ["Logic error"],
    "feedback": "Fix the code"
}


# پاسخ تایید شده توسط تستر
APPROVED = {
    "is_passed": True,
    "bugs_found": [],
    "feedback": "Code approved"
}


# سناریوی اول - شبیه‌سازی بن‌بست بین عامل‌ها
def test_ping_pong_deadlock():

    # آماده‌سازی چهار پاسخ رد متوالی
    mock_llm = Mock(
        side_effect=[
            REJECTED,
            REJECTED,
            REJECTED,
            REJECTED,
        ]
    )

    # ساخت گراف با مدل شبیه‌سازی‌شده
    graph = build_graph(tester_llm=mock_llm)

    initial_state = {
        "messages": [
            HumanMessage(content="Write a calculator")
        ],
        "iteration_count": 0,
        "max_iterations": 3,
    }

    # اجرای گراف و دریافت تغییرات هر گره
    events = list(
        graph.stream(
            initial_state,
            {"recursion_limit": 15},
            stream_mode="updates",
        )
    )

    # استخراج مسیر اجرای گراف
    path = [
        next(iter(event))
        for event in events
    ]

    # استخراج مقدار شمارنده پس از هر تست
    counts = [
        event["tester_node"]["iteration_count"]
        for event in events
        if "tester_node" in event
    ]

    # دریافت خروجی گره توقف
    assert path[-1] == "human_mediation"

    final_state = events[-1]["human_mediation"]

    # نمایش خروجی تست
    print("\n--- PING-PONG DEADLOCK TEST ---")
    print("Mock Responses Prepared:", 4)
    print("LLM Calls:", mock_llm.call_count)
    print("Developer Calls:", path.count("developer_node"))
    print("Tester Calls:", path.count("tester_node"))
    print("Iteration History:", counts)
    print("Final Status:", final_state["status"])
    print("Stop Reason:", final_state["stop_reason"])
    print("Execution Path:", path)

    # بررسی تعداد فراخوانی مدل
    assert mock_llm.call_count == 3

    # بررسی مقدار شمارنده
    assert counts == [1, 2, 3]

    # بررسی تعداد اجرای عامل‌ها
    assert path.count("developer_node") == 3
    assert path.count("tester_node") == 3

    # بررسی ورود به گره توقف فقط یک مرتبه
    assert path.count("human_mediation") == 1

    # بررسی ترتیب دقیق اجرای گراف
    assert path == [
        "initialize",
        "developer_node",
        "tester_node",
        "developer_node",
        "tester_node",
        "developer_node",
        "tester_node",
        "human_mediation",
    ]

    # بررسی وضعیت و دلیل توقف
    assert final_state["status"] == "human_mediation"

    assert final_state["stop_reason"] == (
        "logical_deadlock_max_iterations"
    )


# سناریوی دوم - تایید در تکرار دوم
def test_approval_on_second_iteration():

    # رد در دور اول و تایید در دور دوم
    mock_llm = Mock(
        side_effect=[
            REJECTED,
            APPROVED,
        ]
    )

    graph = build_graph(tester_llm=mock_llm)

    initial_state = {
        "messages": [
            HumanMessage(content="Write a calculator")
        ],
        "iteration_count": 0,
        "max_iterations": 3,
    }

    # اجرای گراف
    events = list(
        graph.stream(
            initial_state,
            {"recursion_limit": 15},
            stream_mode="updates",
        )
    )

    # استخراج مسیر اجرای گراف
    path = [
        next(iter(event))
        for event in events
    ]

    # استخراج تاریخچه شمارنده
    counts = [
        event["tester_node"]["iteration_count"]
        for event in events
        if "tester_node" in event
    ]

    # دریافت خروجی آخرین گره تستر
    assert path[-1] == "tester_node"

    final_state = events[-1]["tester_node"]

    # نمایش خروجی تست
    print("\n--- SECOND ITERATION APPROVAL TEST ---")
    print("LLM Calls:", mock_llm.call_count)
    print("Developer Calls:", path.count("developer_node"))
    print("Tester Calls:", path.count("tester_node"))
    print("Iteration History:", counts)
    print("Final Count:", final_state["iteration_count"])
    print("Approved:", final_state["is_approved"])
    print("Final Status:", final_state["status"])
    print("Human Mediation:", "human_mediation" in path)
    print("Execution Path:", path)

    # بررسی تعداد فراخوانی مدل
    assert mock_llm.call_count == 2

    # بررسی افزایش و ریست شمارنده
    assert counts == [1, 0]

    assert final_state["iteration_count"] == 0

    # بررسی تایید خروجی
    assert final_state["is_approved"] is True

    assert final_state["status"] == "Completed"

    # بررسی عدم ورود به داوری انسانی
    assert "human_mediation" not in path

    # بررسی ترتیب دقیق اجرای گراف
    assert path == [
        "initialize",
        "developer_node",
        "tester_node",
        "developer_node",
        "tester_node",
    ]