from langchain_core.messages import AIMessage, SystemMessage
from state import AgentState
from agent_service import get_agent_prompt


def developer_node(state: AgentState):

    print("--- DEVELOPER AGENT WORKING ---")

    system_prompt = get_agent_prompt("developer_agent")

    messages_to_send = [
        SystemMessage(content=system_prompt)
    ] + state["messages"]

    return {
        "messages": [
            AIMessage(content="Code has been written.")
        ],
        "history": ["developer"],
        "variables": {
            **state.get("variables", {}),
            "current_agent": "developer",
        },
    }


def tester_node(state: AgentState):

    print("--- TESTER AGENT WORKING ---")

    system_prompt = get_agent_prompt(
        "security_tester_agent"
    )

    messages_to_send = [
        SystemMessage(content=system_prompt)
    ] + state["messages"]

    current_count = state.get("iteration_count", 0)

    is_approved = False

    if is_approved:
        return {
            "messages": [
                AIMessage(content="Code approved.")
            ],
            "is_approved": True,
            "iteration_count": 0,
            "history": ["tester"],
            "status": "Completed",
            "variables": {
                **state.get("variables", {}),
                "current_agent": "tester",
            },
        }

    conflict = "Critical: I found a bug!"

    return {
        "messages": [
            AIMessage(content=conflict)
        ],
        "is_approved": False,
        "iteration_count": current_count + 1,
        "conflicts": [conflict],
        "history": ["tester"],
        "variables": {
            **state.get("variables", {}),
            "current_agent": "tester",
        },
    }


def human_mediation_node(state: AgentState):

    return {
        "status": "human_mediation",
        "history": ["human_mediation"],
    }