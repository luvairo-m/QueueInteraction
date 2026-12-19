import logging
import signal
import time
from datetime import datetime, timezone
from threading import Event

from psycopg import Connection
from psycopg.types.json import Jsonb

from . import broker, db
from .contracts import (
    CancellationRequested, JobCompleted, JobFailed, Message, QuotaReserved, ReportInvalidated,
)
from .csv_check import CsvFormatError, check_csv


def handle(database: Connection, message: Message) -> None:
    if isinstance(message, CancellationRequested):
        # A cancellation may overtake the original task. Keep a tombstone in that case.
        changed = database.execute(
            """INSERT INTO reports(job_id, status) VALUES (%s, 'INVALIDATED')
               ON CONFLICT (job_id) DO UPDATE SET
                 status = 'INVALIDATED', result = NULL, completed_at = NULL, error = NULL
               WHERE reports.status <> 'INVALIDATED'""",
            (message.id,),
        ).rowcount

        if changed:
            db.enqueue(database, broker.RESULTS, ReportInvalidated(id=message.id))

        return

    if not isinstance(message, QuotaReserved):
        raise ValueError("Unexpected worker message")

    if database.execute("SELECT 1 FROM reports WHERE job_id = %s", (message.id,)).fetchone():
        return

    try:
        result = check_csv(message.csv)

        if not result.rows:
            raise CsvFormatError("CSV has no data rows")
    except CsvFormatError as error:
        event = JobFailed(id=message.id, error=str(error))

        changed = database.execute(
            """INSERT INTO reports(job_id, status, error) VALUES (%s, 'FAILED', %s)
               ON CONFLICT DO NOTHING""",
            (message.id, event.error),
        ).rowcount
    else:
        time.sleep(2.5)  # Simulate the original long-running CSV check.

        event = JobCompleted(id=message.id, result=result, completed_at=datetime.now(timezone.utc))

        changed = database.execute(
            """INSERT INTO reports(job_id, status, result, completed_at)
               VALUES (%s, 'PREPARED', %s, %s) ON CONFLICT DO NOTHING""",
            (message.id, Jsonb(result.model_dump(by_alias=True)), event.completed_at),
        ).rowcount

    if changed:
        db.enqueue(database, broker.RESULTS, event)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)

    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    db.initialize("worker")
    broker.run("worker", broker.TASKS, (QuotaReserved, CancellationRequested), handle, stop)


if __name__ == "__main__":
    main()
