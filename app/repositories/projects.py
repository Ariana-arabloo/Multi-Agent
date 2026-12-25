import asyncpg


# وضعیت پروژه در زمان انتظار برای تصمیم انسان
WAITING_FOR_HUMAN = "Waiting_for_Human"


async def mark_project_waiting_for_human(
    conn: asyncpg.Connection,
    project_id: int,
) -> None:

    updated_id = await conn.fetchval(
        """
        UPDATE projects
        SET
            status = $1,
            paused_at = CURRENT_TIMESTAMP
        WHERE id = $2
        RETURNING id
        """,
        WAITING_FOR_HUMAN,
        project_id,
    )

    if updated_id is None:
        raise ValueError(
            f"Project {project_id} not found"
        )