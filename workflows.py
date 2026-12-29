from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import (
    ApplicationError,
    ActivityError,
)

with workflow.unsafe.imports_passed_through():
    from mediation import normalize_decision


RETRY_POLICY = RetryPolicy(
    non_retryable_error_types=[
        "ValueError",
        "TypeError",
        "ForeignKeyViolationError",
    ],
)


@workflow.defn
class AgenticWorkflow:

    def __init__(self):

        self.phase = "Running"
        self.freeze_seq = 0
        self.snapshot_id = None
        self.mediation_decision = None

    @workflow.run
    async def run(
        self,
        project_id: int,
        prompt: str,
    ) -> dict:

        # اجرای اولیه گراف
        state = await workflow.execute_activity(
            "run_graph_activity",
            args=[prompt],
            result_type=dict,
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=RETRY_POLICY,
        )

        # بررسی ورود گراف به مرحله داوری انسانی
        while state.get("status") == "human_mediation":

            self.freeze_seq += 1
            self.snapshot_id = None
            self.mediation_decision = None
            self.phase = "Saving"

                      # ذخیره چک‌پوینت در PostgreSQL
            self.snapshot_id = await workflow.execute_activity(
                "save_freeze",
                args=[
                    project_id,
                    workflow.info().run_id,
                    self.freeze_seq,
                    state,
                ],
                result_type=int,
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=RETRY_POLICY,
            )

            # خلاصه‌سازی خودکار تعارض
            if workflow.patched("summarize-freeze-v1"):

                try:

                    await workflow.execute_activity(
                        "summarize_freeze",
                        args=[self.snapshot_id],
                        start_to_close_timeout=timedelta(
                            seconds=12
                        ),
                        schedule_to_close_timeout=timedelta(
                            seconds=15
                        ),
                        retry_policy=RetryPolicy(
                            maximum_attempts=1
                        ),
                    )

                except ActivityError:

                    workflow.logger.warning(
                        "Conflict summary failed for snapshot %s",
                        self.snapshot_id,
                    )

            self.phase = "Waiting_for_Human"

            # فریز شدن تا دریافت تصمیم انسان
            await workflow.wait_condition(
                lambda: self.mediation_decision is not None
            )
            self.phase = "Resuming"

            # تغییر وضعیت پروژه بعد از دریافت تصمیم
            await workflow.execute_activity(
                "set_project_status",
                args=[
                    project_id,
                    "Running",
                    self.snapshot_id,
                ],
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=RETRY_POLICY,
            )

            # ادامه اجرای گراف با حفظ اطلاعات قبلی
            state = await workflow.execute_activity(
                "run_graph_activity",
                args=[
                    prompt,
                    state,
                    self.mediation_decision,
                ],
                result_type=dict,
                start_to_close_timeout=timedelta(seconds=60),
                retry_policy=RETRY_POLICY,
            )

        if state.get("status") != "Completed":
            raise ApplicationError(
                "Unexpected graph status",
                non_retryable=True,
            )

        await workflow.execute_activity(
            "set_project_status",
            args=[
                project_id,
                "Completed",
                self.snapshot_id,
            ],
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RETRY_POLICY,
        )

        self.phase = "Completed"

        return state

        # دریافت و اعتبارسنجی تصمیم انسان
    @workflow.signal
    def submit_mediation(
        self,
        freeze_seq: int,
        decision: str | dict,
    ):

        if (
            self.phase in ("Saving", "Waiting_for_Human")
            and freeze_seq == self.freeze_seq
            and self.mediation_decision is None
        ):

            try:

                self.mediation_decision = normalize_decision(
                    decision
                )

            except ValueError:

                # نادیده گرفتن تصمیم نامعتبر
                return
    # بررسی وضعیت فعلی Workflow
    @workflow.query
    def freeze_status(self) -> dict:

        return {
            "phase": self.phase,
            "frozen": self.phase == "Waiting_for_Human",
            "freeze_seq": self.freeze_seq,
            "snapshot_id": self.snapshot_id,
            "decision_received": self.mediation_decision is not None,
        }