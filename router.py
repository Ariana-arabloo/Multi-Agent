from state import AgentState, iteration_limit


def tester_router(state: AgentState) -> str:

    # پایان موفق در صورت تایید تستر
    if state["is_approved"]:
        return "end_node"

    # دریافت تعداد تکرار و سقف مجاز
    count = state.get("iteration_count", 0)
    max_iterations = iteration_limit(state)

    # توقف در صورت رسیدن به سقف مجاز
    if count >= max_iterations:
        return "human_mediation"

    # بازگشت به توسعه‌دهنده برای اصلاح
    return "developer_node"