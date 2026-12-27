from functools import partial

from langgraph.graph import StateGraph, START, END

from state import AgentState, initialize

from nodes import (
    developer_node,
    tester_node,
    human_mediation_node,
)

from router import tester_router

from mediation import (
    entry_node,
    human_resolution,
)


def build_graph(tester_llm=None):

    builder = StateGraph(AgentState)

    # مقداردهی اولیه وضعیت گراف
    builder.add_node(
        "initialize",
        initialize,
    )

    # عامل توسعه‌دهنده
    builder.add_node(
        "developer_node",
        developer_node,
    )

    # پشتیبانی از مدل پیش‌فرض و مدل آزمایشی
    tester = (
        tester_node
        if tester_llm is None
        else partial(tester_node, llm=tester_llm)
    )

    builder.add_node(
        "tester_node",
        tester,
    )

    # توقف گراف برای داوری انسانی
    builder.add_node(
        "human_mediation",
        human_mediation_node,
    )

    # پایان تعارض با تصمیم انسان
    builder.add_node(
        "human_resolution",
        human_resolution,
    )

    # شروع گراف با مقداردهی اولیه
    builder.add_edge(
        START,
        "initialize",
    )

    # تعیین مسیر اجرا براساس تصمیم انسان
    builder.add_conditional_edges(
        "initialize",
        entry_node,
        [
            "developer_node",
            "human_resolution",
        ],
    )

    # انتقال خروجی توسعه‌دهنده به Tester
    builder.add_edge(
        "developer_node",
        "tester_node",
    )

    # بررسی نتیجه Tester و تعداد تلاش‌ها
    builder.add_conditional_edges(
        "tester_node",
        tester_router,
        {
            "developer_node": "developer_node",
            "human_mediation": "human_mediation",
            "end_node": END,
        },
    )

    # پایان اجرای گراف هنگام فریز
    builder.add_edge(
        "human_mediation",
        END,
    )

    # پایان اجرای گراف هنگام حل تعارض
    builder.add_edge(
        "human_resolution",
        END,
    )

    return builder.compile()