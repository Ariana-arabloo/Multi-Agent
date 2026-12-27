import pytest

from workflows import AgenticWorkflow
from activities import run_graph_activity
from mediation import normalize_decision, resume_fields


MANUAL = {
    "action": "manual_prompt",
    "manual_instruction": "Fix the security bug",
}

RISK = {
    "action": "accept_risk",
}

SECURITY = {
    "action": "force_agent",
    "target_agent": "security_tester_agent",
}

DEVELOPER = {
    "action": "force_agent",
    "target_agent": "developer_agent",
}


# آماده‌سازی Workflow در وضعیت انتظار
def frozen_workflow():

    instance = AgenticWorkflow()
    instance.phase = "Waiting_for_Human"
    instance.freeze_seq = 1

    return instance


# دریافت سیگنال معتبر
def test_valid_signal():

    workflow = frozen_workflow()

    workflow.submit_mediation(1, MANUAL)

    assert workflow.mediation_decision == MANUAL


# جلوگیری از سیگنال تکراری
def test_duplicate_signal():

    workflow = frozen_workflow()

    workflow.submit_mediation(1, MANUAL)
    workflow.submit_mediation(1, RISK)

    assert workflow.mediation_decision == MANUAL


# جلوگیری از سیگنال قدیمی
def test_stale_signal():

    workflow = frozen_workflow()

    workflow.submit_mediation(0, RISK)

    assert workflow.mediation_decision is None


# جلوگیری از سیگنال در وضعیت Running
def test_signal_while_running():

    workflow = AgenticWorkflow()

    workflow.submit_mediation(0, RISK)

    assert workflow.mediation_decision is None


# بررسی دستور دستی نامعتبر
def test_invalid_manual_prompt():

    workflow = frozen_workflow()

    workflow.submit_mediation(
        1,
        {"action": "manual_prompt"},
    )

    assert workflow.mediation_decision is None


# بررسی عامل نامعتبر
def test_invalid_target_agent():

    with pytest.raises(ValueError):

        normalize_decision(
            {
                "action": "force_agent",
                "target_agent": "unknown_agent",
            }
        )


# بررسی ریست شمارنده برای تمام تصمیم‌ها
@pytest.mark.parametrize(
    "decision",
    [MANUAL, RISK, SECURITY, DEVELOPER],
)
def test_iteration_reset(decision):

    fields, instruction = resume_fields(decision)

    assert fields["iteration_count"] == 0
    assert fields["status"] == "Running"
    assert fields["mediation_decision"] == decision
    assert instruction.strip()


# بررسی دستور دستی و حفظ پیام‌های قبلی
@pytest.mark.asyncio
async def test_manual_prompt_resume():

    previous_state = await run_graph_activity(
        "Write a calculator"
    )

    old_messages = previous_state["messages"]

    result = await run_graph_activity(
        "Write a calculator",
        previous_state,
        MANUAL,
    )

    assert result["mediation_decision"] == MANUAL

    assert result["messages"][:len(old_messages)] == old_messages

    new_message = result["messages"][len(old_messages)]

    assert new_message["type"] == "human"

    assert new_message["data"]["content"] == MANUAL["manual_instruction"]

    assert result["messages"][len(old_messages) + 1]["type"] == "ai"


# بررسی پذیرش ریسک
@pytest.mark.asyncio
async def test_accept_risk_resume():

    previous_state = await run_graph_activity(
        "Write a calculator"
    )

    result = await run_graph_activity(
        "Write a calculator",
        previous_state,
        RISK,
    )

    assert result["status"] == "Completed"
    assert result["iteration_count"] == 0
    assert result["mediation_decision"] == RISK
    assert result["is_approved"] is False


# بررسی تحمیل نظر عامل امنیتی
@pytest.mark.asyncio
async def test_force_security_agent():

    previous_state = await run_graph_activity(
        "Write a calculator"
    )

    result = await run_graph_activity(
        "Write a calculator",
        previous_state,
        SECURITY,
    )

    assert result["mediation_decision"] == SECURITY

    assert (
        result["history"][len(previous_state["history"])]
        == "developer"
    )


# بررسی پذیرش نظر توسعه‌دهنده
@pytest.mark.asyncio
async def test_force_developer_agent():

    previous_state = await run_graph_activity(
        "Write a calculator"
    )

    result = await run_graph_activity(
        "Write a calculator",
        previous_state,
        DEVELOPER,
    )

    assert result["status"] == "Completed"
    assert result["iteration_count"] == 0
    assert result["mediation_decision"] == DEVELOPER