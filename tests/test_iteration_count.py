import pytest

from unittest.mock import Mock
from nodes import tester_node as run_tester


# پاسخ معتبر رد شده
REJECTED = {
    "is_passed": False,
    "bugs_found": ["Logic error"],
    "feedback": "Fix the code"
}


# پاسخ معتبر تایید شده
APPROVED = {
    "is_passed": True,
    "bugs_found": [],
    "feedback": "Code approved"
}


# پاسخ نامعتبر برای شبیه‌سازی خطای Pydantic
INVALID = {
    "is_passed": "invalid"
}


# تست 1 - افزایش شمارنده هنگام رد شدن
def test_rejected_increments_count():

    mock_llm = Mock(return_value=REJECTED)

    state = {
        "messages": [],
        "iteration_count": 0
    }

    result = run_tester(state, llm=mock_llm)

    print("\nRejected Count:", result["iteration_count"])

    assert result["iteration_count"] == 1
    assert result["is_approved"] is False
    assert mock_llm.call_count == 1


# تست 2 - افزایش شمارنده در رد متوالی
def test_multiple_rejections():

    mock_llm = Mock(
        side_effect=[REJECTED, REJECTED]
    )

    state = {
        "messages": [],
        "iteration_count": 0
    }

    first = run_tester(state, llm=mock_llm)

    state.update(first)

    second = run_tester(state, llm=mock_llm)

    print(
        "\nRejection Counts:",
        first["iteration_count"],
        second["iteration_count"]
    )

    assert first["iteration_count"] == 1
    assert second["iteration_count"] == 2
    assert mock_llm.call_count == 2


# تست 3 - ریست شمارنده پس از تایید
def test_approved_resets_count():

    mock_llm = Mock(return_value=APPROVED)

    state = {
        "messages": [],
        "iteration_count": 2
    }

    result = run_tester(state, llm=mock_llm)

    print("\nBefore Approval:", 2)
    print("After Approval:", result["iteration_count"])

    assert result["iteration_count"] == 0
    assert result["is_approved"] is True
    assert result["status"] == "Completed"


# تست 4 - خطای ساختاری سپس رد معتبر
def test_retry_does_not_increment_count():

    mock_llm = Mock(
        side_effect=[INVALID, REJECTED]
    )

    state = {
        "messages": [],
        "iteration_count": 1
    }

    result = run_tester(state, llm=mock_llm)

    print("\nInitial Count:", 1)
    print("LLM Calls:", mock_llm.call_count)
    print("Final Count:", result["iteration_count"])

    assert mock_llm.call_count == 2
    assert result["iteration_count"] == 2
    assert result["is_approved"] is False


# تست 5 - خطای ساختاری سپس تایید
def test_retry_then_approval():

    mock_llm = Mock(
        side_effect=[INVALID, APPROVED]
    )

    state = {
        "messages": [],
        "iteration_count": 2
    }

    result = run_tester(state, llm=mock_llm)

    print("\nLLM Calls:", mock_llm.call_count)
    print("Approved Count:", result["iteration_count"])

    assert mock_llm.call_count == 2
    assert result["iteration_count"] == 0
    assert result["is_approved"] is True


# تست 6 - حفظ شمارنده در خطای ساختاری مداوم
def test_invalid_response_preserves_count():

    mock_llm = Mock(return_value=INVALID)

    state = {
        "messages": [],
        "iteration_count": 1
    }

    with pytest.raises(
        ValueError,
        match="Invalid tester response after retry"
    ):
        run_tester(state, llm=mock_llm)

    print("\nInvalid Response Calls:", mock_llm.call_count)
    print("Preserved Count:", state["iteration_count"])

    assert mock_llm.call_count == 2
    assert state["iteration_count"] == 1