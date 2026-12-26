import pytest

from pydantic import ValidationError

from app.schemas import (
    MediationAction,
    MediationRequest,
    MediationResponse,
)


# تست پذیرش ریسک
def test_accept_risk():

    request = MediationRequest(
        action="accept_risk",
    )

    assert request.action == MediationAction.ACCEPT_RISK
    assert request.target_agent is None
    assert request.manual_instruction is None


# تست تحمیل نظر عامل
def test_force_agent():

    request = MediationRequest(
        action="force_agent",
        target_agent="security_tester_agent",
    )

    assert request.action == MediationAction.FORCE_AGENT
    assert request.target_agent == "security_tester_agent"


# تست اختیاری بودن نام عامل
def test_force_agent_without_target():

    request = MediationRequest(
        action="force_agent",
    )

    assert request.target_agent is None


# تست دستور دستی معتبر
def test_manual_prompt():

    request = MediationRequest(
        action="manual_prompt",
        manual_instruction="  Fix the security bug  ",
    )

    assert request.action == MediationAction.MANUAL_PROMPT
    assert request.manual_instruction == "Fix the security bug"


# تست دستور دستی بدون متن
def test_manual_prompt_without_instruction():

    with pytest.raises(ValidationError):

        MediationRequest(
            action="manual_prompt",
        )


# تست دستور دستی با متن خالی
@pytest.mark.parametrize(
    "instruction",
    ["", "     "],
)
def test_empty_manual_instruction(instruction):

    with pytest.raises(ValidationError):

        MediationRequest(
            action="manual_prompt",
            manual_instruction=instruction,
        )


# تست تصمیم نامعتبر
def test_invalid_action():

    with pytest.raises(ValidationError):

        MediationRequest(
            action="invalid_action",
        )


# تست ارسال نام عامل برای پذیرش ریسک
def test_invalid_target_agent():

    with pytest.raises(ValidationError):

        MediationRequest(
            action="accept_risk",
            target_agent="developer_agent",
        )


# تست ارسال دستور دستی برای تصمیم نامرتبط
def test_invalid_manual_instruction():

    with pytest.raises(ValidationError):

        MediationRequest(
            action="accept_risk",
            manual_instruction="Fix the bug",
        )


# تست جلوگیری از ارسال فیلد اضافی
def test_extra_field():

    with pytest.raises(ValidationError):

        MediationRequest(
            action="accept_risk",
            workflow_run_id="invalid-run",
        )


# تست ساختار پاسخ داوری انسانی
def test_mediation_response():

    response = MediationResponse(
        project_id=1,
        execution_state_id=10,
        intervention_id=5,
    )

    assert response.project_id == 1
    assert response.execution_state_id == 10
    assert response.intervention_id == 5
    assert response.status == "accepted"