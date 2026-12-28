import os
import operator

from typing import Annotated, Any, NotRequired, TypedDict
from langchain_core.messages import BaseMessage


class AgentState(TypedDict):

    # پیام‌های ردوبدل‌شده بین عامل‌ها
    messages: Annotated[list[BaseMessage], operator.add]

    # تعداد دفعات رد شدن خروجی
    iteration_count: NotRequired[int]

    # حداکثر تعداد تکرار مجاز
    max_iterations: NotRequired[int]

    # نتیجه بررسی Tester
    is_approved: NotRequired[bool]

    # متغیرهای داخلی عامل‌ها
    variables: NotRequired[dict[str, Any]]

    # پیام‌های تعارض بین عامل‌ها
    conflicts: NotRequired[
        Annotated[list[str], operator.add]
    ]

    # تاریخچه کوتاه‌مدت اجرای گراف
    history: NotRequired[
        Annotated[list[str], operator.add]
    ]

    # وضعیت فعلی اجرای گراف
    status: NotRequired[str]
    # دلیل توقف اجرای گراف
    stop_reason: NotRequired[str | None]

    # تصمیم کاربر انسانی
    mediation_decision: NotRequired[str | dict[str, str]]
    
    source_node: NotRequired[str]
    target_node: NotRequired[str]


def iteration_limit(state: AgentState) -> int:
    if "max_iterations" in state:
        limit = state["max_iterations"]
    else:
        limit = int(os.getenv("MAX_ITERATIONS", "3"))

    if type(limit) is not int or limit < 1:
        raise ValueError(
            "MAX_ITERATIONS must be a positive integer"
        )

    return limit


def initialize(state: AgentState):
    return {
        "iteration_count": state.get("iteration_count", 0),
        "max_iterations": iteration_limit(state),
        "stop_reason": None,
    }