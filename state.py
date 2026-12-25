import operator

from typing import Annotated, Any, NotRequired, TypedDict

from langchain_core.messages import BaseMessage


class AgentState(TypedDict):

    # پیام‌های ردوبدل‌شده بین عامل‌ها
    messages: Annotated[list[BaseMessage], operator.add]

    # تعداد دفعات تلاش
    iteration_count: NotRequired[int]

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

    # تصمیم کاربر انسانی
    mediation_decision: NotRequired[str]