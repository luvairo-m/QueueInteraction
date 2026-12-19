from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.types.json import Jsonb

from .broker import RESULTS, TASKS
from .contracts import (
    CancellationRequested, JobAccepted, JobCancelled, JobCompleted, JobCreated, JobDone,
    JobFailed, JobRejected, JobState, Message, QuotaReserved, ReportInvalidated,
    ReportPublished, ReportReady,
)
from .db import enqueue

EVENTS = (JobCreated, JobCompleted, JobFailed, ReportReady, ReportInvalidated,
          ReportPublished, JobCancelled, JobRejected)


def register(db: Connection, csv: str) -> JobAccepted:
    job = JobAccepted(id=uuid4())

    db.execute("INSERT INTO jobs(id, status, csv) VALUES (%s, 'ACCEPTED', %s)", (job.id, csv))
    enqueue(db, RESULTS, JobCreated(id=job.id))

    return job


def get(db: Connection, job_id: UUID) -> JobState | JobDone | None:
    job = db.execute("SELECT * FROM jobs WHERE id = %s", (job_id,)).fetchone()

    if not job:
        return None

    if job["status"] == "DONE":
        return JobDone(id=job_id, result=job["result"], completed_at=job["completed_at"])

    return JobState(id=job_id, status=job["status"], error=job["error"])


def lock_job(db: Connection, job_id: UUID) -> dict | None:
    return db.execute("SELECT * FROM jobs WHERE id = %s FOR UPDATE", (job_id,)).fetchone()


def reserve(db: Connection, job: dict) -> None:
    job_id = job["id"]

    if db.execute("UPDATE quota SET reserved = reserved + 1 WHERE reserved + spent < capacity").rowcount:
        db.execute("UPDATE jobs SET status = 'RESERVED', csv = NULL WHERE id = %s", (job_id,))
        enqueue(db, TASKS, QuotaReserved(id=job_id, csv=job["csv"]))
    else:
        reject(db, job_id, "Quota exhausted")


def reject(db: Connection, job_id: UUID, error: str) -> None:
    db.execute("UPDATE jobs SET status = 'FAILED', csv = NULL, error = %s WHERE id = %s", (error, job_id))
    enqueue(db, RESULTS, JobRejected(id=job_id, error=error))


def compensate(db: Connection, job: dict, error: str | None = None) -> None:
    # Called with the job locked. Only RESERVED, PROCESSED and DONE own quota.
    job_id = job["id"]

    if job["status"] == "ACCEPTED":
        db.execute("UPDATE jobs SET status = 'CANCELLED', csv = NULL WHERE id = %s", (job_id,))
        enqueue(db, RESULTS, JobCancelled(id=job_id))

        return

    if job["status"] not in ("RESERVED", "PROCESSED", "DONE"):
        return

    if job["status"] == "DONE":
        db.execute("UPDATE quota SET spent = spent - 1, reserved = reserved + 1")

    db.execute(
        """UPDATE jobs SET status = 'COMPENSATING', result = NULL, completed_at = NULL,
           error = %s WHERE id = %s""", (error, job_id),
    )
    enqueue(db, TASKS, CancellationRequested(id=job_id))


def handle(db: Connection, event: Message) -> None:
    # Terminal notifications only leave an audit entry in processed.
    if isinstance(event, (ReportPublished, JobCancelled, JobRejected)):
        return

    job = lock_job(db, event.id)

    if not job:
        return

    state = job["status"]

    if isinstance(event, JobCreated) and state == "ACCEPTED":
        reserve(db, job)

    elif isinstance(event, JobFailed) and state == "RESERVED":
        compensate(db, job, event.error)

    elif isinstance(event, JobCompleted) and state == "RESERVED":
        db.execute(
            """UPDATE jobs SET status = 'PROCESSED', result = %s, completed_at = %s
               WHERE id = %s""",
            (Jsonb(event.result.model_dump(by_alias=True)), event.completed_at, event.id),
        )
        enqueue(db, RESULTS, ReportReady(id=event.id))

    elif isinstance(event, ReportReady) and state == "PROCESSED":
        db.execute("UPDATE quota SET reserved = reserved - 1, spent = spent + 1")
        db.execute("UPDATE jobs SET status = 'DONE' WHERE id = %s", (event.id,))
        enqueue(db, RESULTS, ReportPublished(id=event.id))

    elif isinstance(event, ReportInvalidated) and state == "COMPENSATING":
        db.execute("UPDATE quota SET reserved = reserved - 1")

        if job["error"] is not None:
            reject(db, event.id, job["error"])
        else:
            db.execute("UPDATE jobs SET status = 'CANCELLED' WHERE id = %s", (event.id,))
            enqueue(db, RESULTS, JobCancelled(id=event.id))
