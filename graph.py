from langgraph.graph import StateGraph, START, END

from state import AgentState
from nodes import (
    developer_node,
    tester_node,
    human_mediation_node,
)
from router import tester_router


def build_graph():

    builder = StateGraph(AgentState)

    builder.add_node("developer_node", developer_node)
    builder.add_node("tester_node", tester_node)
    builder.add_node("human_mediation", human_mediation_node)

    builder.add_edge(START, "developer_node")
    builder.add_edge("developer_node", "tester_node")

    builder.add_conditional_edges(
        "tester_node",
        tester_router,
        {
            "developer_node": "developer_node",
            "human_mediation": "human_mediation",
            "end_node": END,
        },
    )

    builder.add_edge("human_mediation", END)

    return builder.compile()