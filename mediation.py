from app.schemas import MediationRequest


# اعتبارسنجی و استانداردسازی تصمیم انسان
def normalize_decision(
    decision: str | dict,
) -> str | dict:

    # پشتیبانی از تصمیم‌های متنی قبلی
    if isinstance(decision, str):

        if not decision.strip():
            raise ValueError("Empty mediation decision")

        return decision.strip()

    # استفاده از Schema ساب‌تسک اول
    result = MediationRequest.model_validate(
        decision
    ).model_dump(
        mode="json",
        exclude_none=True,
    )

    # بررسی عامل انتخاب‌شده
    if result["action"] == "force_agent":

        target = result.setdefault(
            "target_agent",
            "security_tester_agent",
        )

        if target not in (
            "developer_agent",
            "security_tester_agent",
        ):
            raise ValueError("Unknown mediation target")

    return result


# آماده‌سازی وضعیت گراف برای ادامه اجرا
def resume_fields(
    decision: str | dict,
) -> tuple[dict, str]:

    decision = normalize_decision(decision)

    # تصمیم متنی قدیمی
    if isinstance(decision, str):

        instruction = decision

    # دستور دستی کاربر
    elif decision["action"] == "manual_prompt":

        instruction = decision["manual_instruction"]

    # پذیرش ریسک
    elif decision["action"] == "accept_risk":

        instruction = "The user accepts the risk for this conflict."

    # پذیرش نظر عامل توسعه‌دهنده
    elif decision["target_agent"] == "developer_agent":

        instruction = "Keep the developer's current solution by human decision."

    # تحمیل نظر عامل امنیتی
    else:

        instruction = "Revise the solution according to the last security review."

    return {
        "mediation_decision": decision,
        "iteration_count": 0,
        "is_approved": False,
        "status": "Running",
    }, instruction


# تعیین مسیر ادامه اجرای گراف
def entry_node(state: dict) -> str:

    decision = state.get("mediation_decision")

    if isinstance(decision, dict):

        if decision["action"] == "accept_risk":
            return "human_resolution"

        if (
            decision["action"] == "force_agent"
            and decision.get("target_agent") == "developer_agent"
        ):
            return "human_resolution"

    return "developer_node"


# پایان تعارض با تصمیم انسان
def human_resolution(state: dict) -> dict:

    return {
        "status": "Completed",
        "history": [
            state["mediation_decision"]["action"]
        ],
    }