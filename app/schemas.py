from datetime import datetime
from enum import Enum
from typing import Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    model_validator,
)

from schemas import ConflictSummarySchema


# مدل ایجاد پروژه
class ProjectCreate(BaseModel):

    name: str = Field(
        ...,
        description="نام پروژه",
        min_length=3,
    )

    budget: float = Field(
        ...,
        description="سقف بودجه",
        gt=0,
    )


# انواع تصمیم‌های مجاز داوری انسانی
class MediationAction(str, Enum):

    FORCE_AGENT = "force_agent"
    ACCEPT_RISK = "accept_risk"
    MANUAL_PROMPT = "manual_prompt"


# اعتبارسنجی درخواست داوری انسانی
class MediationRequest(BaseModel):

    model_config = ConfigDict(
        extra="forbid",
        str_strip_whitespace=True,
    )

    action: MediationAction

    target_agent: str | None = Field(
        default=None,
        min_length=1,
    )

    manual_instruction: str | None = Field(
        default=None,
        min_length=1,
    )

    @model_validator(mode="after")
    def validate_decision(self):

        # دستور دستی حتما باید متن داشته باشد
        if self.action == MediationAction.MANUAL_PROMPT:

            if not self.manual_instruction:
                raise ValueError(
                    "manual_prompt requires manual_instruction"
                )

        elif self.manual_instruction is not None:

            raise ValueError(
                "manual_instruction is only valid for manual_prompt"
            )

        # نام عامل فقط برای force_agent مجاز است
        if (
            self.target_agent is not None
            and self.action != MediationAction.FORCE_AGENT
        ):

            raise ValueError(
                "target_agent is only valid for force_agent"
            )

        return self


# پاسخ استاندارد درخواست داوری انسانی
class MediationResponse(BaseModel):

    project_id: int = Field(gt=0)

    execution_state_id: int = Field(gt=0)

    intervention_id: int = Field(gt=0)

    status: Literal["accepted"] = "accepted"


# پاسخ استاندارد دریافت خلاصه تعارض
class ConflictSummaryResponse(BaseModel):

    model_config = ConfigDict(
        extra="forbid",
    )

    # شناسه پروژه
    project_id: int = Field(gt=0)

    # شناسه چک‌پوینت فریز شده
    execution_state_id: int = Field(gt=0)

    # شناسه گره‌های درگیر تعارض
    source_node: str = Field(min_length=1)

    target_node: str = Field(min_length=1)

    # زمان توقف پروژه
    paused_at: datetime

    # وضعیت آماده بودن خلاصه
    summary_status: Literal["ready", "pending"]

    # خلاصه ذخیره‌شده تعارض
    conflict_summary: ConflictSummarySchema | None = None

    # اطلاعات خلاصه برای نمایش اختیاری
    logs: list[str] = Field(default_factory=list)