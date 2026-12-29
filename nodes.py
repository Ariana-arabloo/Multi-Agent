import json
import logging
from pydantic import ValidationError
from schemas import TesterOutput

from langchain_core.messages import AIMessage, SystemMessage
from state import AgentState
from agent_service import get_agent_prompt

logger = logging.getLogger(__name__)

def developer_node(state: AgentState):

    print("--- DEVELOPER AGENT WORKING ---")

    system_prompt = get_agent_prompt("developer_agent")

    messages_to_send = [
        SystemMessage(content=system_prompt)
    ] + state["messages"]

    return {
        "messages": [
        AIMessage(
        content="Code has been written.",
        name="developer",
    )
],
        "history": ["developer"],
        "variables": {
            **state.get("variables", {}),
            "current_agent": "developer",
        },
    }

def demo_review(messages):

    return {
        "is_passed": False,
        "bugs_found": ["Critical bug"],
        "feedback": "Critical: I found a bug!"
    }

def tester_node(state: AgentState, *, llm=demo_review):

    print("--- TESTER AGENT WORKING ---")

    system_prompt = get_agent_prompt(
        "security_tester_agent"
    )

    messages_to_send = [
        SystemMessage(
            content=system_prompt
            + "\nReturn JSON with is_passed, bugs_found and feedback."
        )
    ] + state["messages"]

    current_count = state.get("iteration_count", 0)

    # اعتبارسنجی پاسخ و تلاش مجدد در صورت خطای ساختاری
    for attempt in range(2):

        try:
            response = llm(messages_to_send)

            if isinstance(response, AIMessage):
                response = response.content

            if isinstance(response, str):

                result = TesterOutput.model_validate_json(
                    response,
                    strict=True
                )

            else:

                result = TesterOutput.model_validate(
                    response,
                    strict=True
                )

            break

        except ValidationError as error:

            logger.warning(
                "Invalid tester response. Iteration count: %s",
                current_count
            )

            if attempt == 1:
                raise ValueError(
                    "Invalid tester response after retry"
                ) from error

            messages_to_send = [
                *messages_to_send,
                SystemMessage(
                    content="Invalid response. Return valid JSON."
                )
            ]

    # دریافت نتیجه معتبر تستر
    is_approved = result.is_passed

    # ریست شمارنده هنگام تایید
    # افزایش شمارنده هنگام رد معتبر
    new_count = 0 if is_approved else current_count + 1

    update = {
        "messages": [
    AIMessage(
        content=result.feedback,
        name="tester",
    )
],
        "is_approved": is_approved,
        "iteration_count": new_count,
        "history": ["tester"],
        "status": "Completed" if is_approved else "Running",
        "variables": {
            **state.get("variables", {}),
            "current_agent": "tester",
        },
    }

    # ثبت تعارض فقط هنگام رد شدن
    if not is_approved:
        update["conflicts"] = [result.feedback]

    return update

def human_mediation_node(state: AgentState):

    # اطلاعات مربوط به توقف گراف
    event = {
        "reason": "logical_deadlock_max_iterations",
        "iteration_count": state["iteration_count"],
        "max_iterations": state["max_iterations"],
    }

    # ثبت لاگ ساختاریافته
    logger.warning(
        json.dumps(event),
        extra=event
    )

    # ثبت وضعیت توقف در State
    return {
    "status": "human_mediation",
    "stop_reason": event["reason"],
    "source_node": "1",
    "target_node": "3",
    "history": ["human_mediation"],
    }
    