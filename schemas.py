import re
from typing import List

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
)
class ProgrammerOutput(BaseModel):
    code: str = Field(description="The main source code of the program")
    language: str = Field(description="Programming language name (e.g., python)")
    explanation: str = Field(description="A short explanation of how the code works")

class TesterOutput(BaseModel):
    is_passed: bool = Field(description="Indicates if the code works without issues")
    bugs_found: List[str] = Field(description="List of errors or bugs found in the code")
    feedback: str = Field(description="Suggestions for improving the code")
    
class ConflictSummarySchema(BaseModel):
    """Structured output for conflict summarization."""

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        str_strip_whitespace=True,
        str_min_length=1,
    )

    one_line_summary: str = Field(
        max_length=180,
        description="A short, single-line summary of the conflict.",
    )

    conflict_topic: str = Field(
        max_length=100,
        description="The main subject of the disagreement.",
    )

    agent_a_name: str = Field(
        max_length=80,
        description="Name or role of the first agent.",
    )

    agent_a_position: str = Field(
        max_length=300,
        description="First agent's position in one or two sentences.",
    )

    agent_b_name: str = Field(
        max_length=80,
        description="Name or role of the second agent.",
    )

    agent_b_position: str = Field(
        max_length=300,
        description="Second agent's position in one or two sentences.",
    )

    @field_validator("*")
    @classmethod
    def validate_plain_text(cls, value: str) -> str:
        # جلوگیری از متن چندخطی و نشانه‌های رایج کد و JSON
        if len(value.splitlines()) > 1 or any(
            char in value for char in "`{}[]"
        ):
            raise ValueError(
                "Expected single-line plain text"
            )

        return value

    @field_validator(
        "agent_a_position",
        "agent_b_position",
    )
    @classmethod
    def validate_sentence_count(cls, value: str) -> str:
        # شمارش جمله‌ها با پشتیبانی از علائم فارسی و انگلیسی
        parts = re.split(
            r"(?<!\d)\.|\.(?!\d)|[!?؟…۔]+",
            value,
        )

        count = sum(
            bool(part.strip())
            for part in parts
        )

        if not 1 <= count <= 2:
            raise ValueError(
                "Agent position must contain one or two sentences"
            )

        return value