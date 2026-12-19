import os
from pathlib import Path
from typing import Literal
from uuid import UUID, uuid4

import psycopg
from psycopg import Connection, sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .contracts import Message

Service = Literal["api", "worker"]


def connect(service: Service) -> Connection:
    # Each service owns its schema. A connection context commits or rolls back one unit of work.
    return psycopg.connect(
        os.environ["DATABASE_URL"], row_factory=dict_row, connect_timeout=3,
        options=f"-c search_path={service}",
    )


def initialize(service: Service) -> None:
    with connect(service) as db:
        db.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (service,))
        db.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(service)))

        for script in ("schema.sql", f"{service}.sql"):
            db.execute(Path(__file__).with_name(script).read_text(encoding="utf-8"))

        if service == "api":
            db.execute(
                "INSERT INTO quota(capacity) VALUES (%s) ON CONFLICT DO NOTHING",
                (int(os.getenv("JOB_QUOTA", "100")),),
            )


def enqueue(db: Connection, destination: str, message: Message) -> UUID:
    event_id = uuid4()

    db.execute(
        """INSERT INTO outbox(id, job_id, event_type, destination, payload)
           VALUES (%s, %s, %s, %s, %s)""",
        (event_id, message.id, type(message).__name__, destination,
         Jsonb(message.model_dump(mode="json", by_alias=True))),
    )

    return event_id


def claim(db: Connection, consumer: Service, event_id: UUID, message: Message) -> bool:
    return db.execute(
        """INSERT INTO processed(consumer, event_id, job_id, event_type)
           VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING""",
        (consumer, event_id, message.id, type(message).__name__),
    ).rowcount == 1
