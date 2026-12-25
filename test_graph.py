from langchain_core.messages import HumanMessage
from graph import build_graph


def test_graph_reaches_human_mediation():

    graph = build_graph()

    result = graph.invoke(
        {
            "messages": [
                HumanMessage(content="Write a calculator")
            ],
            "iteration_count": 0,
            "history": [],
            "conflicts": [],
            "variables": {},
        },
        {"recursion_limit": 12},
    )

    assert result["status"] == "human_mediation"
    assert result["iteration_count"] == 3
    assert len(result["messages"]) == 7
    assert len(result["conflicts"]) == 3

    assert result["history"] == [
        "developer",
        "tester",
    ] * 3 + ["human_mediation"]

    assert result["variables"]["current_agent"] == "tester"


def test_approved_graph_finishes(monkeypatch):

    import graph

    def approve(state):
        return {
            "is_approved": True,
            "iteration_count": 0,
            "status": "Completed",
            "history": ["tester"],
        }

    monkeypatch.setattr(graph, "tester_node", approve)

    result = build_graph().invoke(
        {
            "messages": [
                HumanMessage(content="Write a calculator")
            ],
            "iteration_count": 0,
            "history": [],
            "conflicts": [],
            "variables": {},
        },
        {"recursion_limit": 12},
    )

    assert result["is_approved"] is True
    assert result["status"] == "Completed"
    assert result["history"] == ["developer", "tester"]