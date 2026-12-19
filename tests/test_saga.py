import json
import multiprocessing
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from unittest.mock import patch
from uuid import UUID, uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from queue_interaction import broker, db, saga, worker
from queue_interaction.contracts import (
    CancellationRequested, JobCompleted, JobCreated, JobFailed, QuotaReserved,
    ReportInvalidated, ReportReady,
)
from queue_interaction.csv_check import check_csv

CSV = "a,b\n1,2\n"


def crash_after_confirm():
    publish = broker.publish

    def publish_then_exit(*args):
        publish(*args)
        os._exit(17)  # No context-manager cleanup and no UPDATE published_at.

    with broker.connect() as connection, db.connect("worker") as database:
        channel = connection.channel()
        channel.confirm_delivery()

        with patch.object(broker, "publish", publish_then_exit):
            broker.relay_once(database, channel)


class SagaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        name = "test_" + uuid4().hex
        admin = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
        cls.addClassCleanup(admin.close)

        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        cls.addClassCleanup(admin.execute, sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))

        env = patch.dict(os.environ, {
            "DATABASE_URL": make_conninfo(os.environ["DATABASE_URL"], dbname=name),
            "JOB_QUOTA": "1",
        })
        env.start()
        cls.addClassCleanup(env.stop)

        db.initialize("api")
        db.initialize("worker")

    def setUp(self):
        with db.connect("api") as conn:
            conn.execute("TRUNCATE jobs, outbox, processed, worker.reports, worker.outbox, worker.processed")
            conn.execute("UPDATE quota SET spent = 0, reserved = 0")

            self.job = saga.register(conn, CSV).id

    def row(self, query, *args):
        with db.connect("api") as conn:
            return conn.execute(query, args).fetchone()

    def status(self):
        with db.connect("api") as conn:
            return saga.get(conn, self.job)

    def quota(self, reserved, spent):
        self.assertEqual(self.row("SELECT reserved, spent FROM quota"), dict(reserved=reserved, spent=spent))

    def twice(self, message, service="api"):
        event_id = uuid4()

        for _ in range(2):
            broker.dispatch(service, saga.handle if service == "api" else worker.handle, event_id, message)

    def reserve(self):
        self.twice(JobCreated(id=self.job))

        self.quota(1, 0)
        self.assertEqual(self.status().status, "RESERVED")

    def cancel(self):
        with db.connect("api") as conn:
            saga.compensate(conn, saga.lock_job(conn, self.job))

    def test_completed_twice_one_charge_and_revocation(self):
        self.reserve()
        event = JobCompleted(id=self.job, result=check_csv(CSV), completed_at=datetime.now(timezone.utc))

        self.twice(event)
        self.assertEqual(self.status().status, "PROCESSED")

        self.twice(ReportReady(id=self.job))
        original = self.status()
        self.assertEqual(original.status, "DONE")
        self.assertEqual(original.completed_at, event.completed_at)

        self.twice(event)  # Same business event even with another message_id.
        self.assertEqual(self.status(), original)
        self.quota(0, 1)
        self.assertEqual(self.row("SELECT count(*) AS n FROM outbox WHERE event_type='ReportPublished'")["n"], 1)

        self.cancel()
        self.cancel()
        self.assertEqual(self.status().status, "COMPENSATING")
        self.quota(1, 0)

        self.twice(ReportInvalidated(id=self.job))
        self.assertEqual(self.status().status, "CANCELLED")
        self.quota(0, 0)

    def test_failed_twice_one_refund(self):
        self.reserve()

        self.twice(JobFailed(id=self.job, error="No rows"))
        self.assertEqual(self.status().status, "COMPENSATING")
        self.assertEqual(self.row("SELECT count(*) AS n FROM outbox WHERE event_type='CancellationRequested'")["n"], 1)

        self.twice(ReportInvalidated(id=self.job))
        self.assertEqual(self.status().status, "FAILED")
        self.assertEqual(self.status().error, "No rows")
        self.quota(0, 0)

    def test_last_slot_is_reserved_once(self):
        with db.connect("api") as conn:
            other = saga.register(conn, CSV).id

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(self.twice, [JobCreated(id=self.job), JobCreated(id=other)]))

        self.quota(1, 0)
        self.assertEqual(self.row("SELECT count(*) AS n FROM jobs WHERE status='FAILED'")["n"], 1)
        self.assertEqual(self.row("SELECT count(*) AS n FROM outbox WHERE event_type='QuotaReserved'")["n"], 1)

    def test_early_cancellation_and_late_task(self):
        self.cancel()
        self.twice(JobCreated(id=self.job))

        self.quota(0, 0)
        self.assertEqual(self.status().status, "CANCELLED")

        self.twice(CancellationRequested(id=self.job), "worker")
        self.twice(QuotaReserved(id=self.job, csv=CSV), "worker")

        self.assertEqual(self.row("SELECT status FROM worker.reports")["status"], "INVALIDATED")
        self.assertEqual(self.row("SELECT count(*) AS n FROM worker.outbox")["n"], 1)

    def test_cancel_before_publication_ignores_late_results(self):
        self.reserve()
        completed = JobCompleted(id=self.job, result=check_csv(CSV), completed_at=datetime.now(timezone.utc))

        self.twice(completed)
        self.assertEqual(self.status().status, "PROCESSED")

        self.cancel()
        self.twice(ReportReady(id=self.job))
        self.twice(JobFailed(id=self.job, error="late failure"))

        self.assertEqual(self.status().status, "COMPENSATING")
        self.quota(1, 0)

        self.twice(ReportInvalidated(id=self.job))
        self.twice(completed)
        self.twice(ReportReady(id=self.job))

        self.assertEqual(self.status().status, "CANCELLED")
        self.quota(0, 0)
        self.assertIsNone(self.row("SELECT result FROM jobs WHERE id = %s", self.job)["result"])
        self.assertIsNone(self.row("SELECT 1 FROM outbox WHERE event_type = 'ReportPublished'"))

    def test_invalid_deliveries_do_not_block_next_message(self):
        self.reserve()
        bad_result = {
            "id": str(self.job), "completedAt": "2026-01-01T00:00:00Z",
            "result": {"rows": 1, "duplicateRows": 0, "missingByColumn": {"a\x00b": 0}},
        }

        with broker.connect() as connection:
            channel = connection.channel()
            channel.confirm_delivery()
            queue = channel.queue_declare(queue="", exclusive=True).method.queue

            for service, types, handler, invalid, valid in (
                ("api", saga.EVENTS, saga.handle,
                 [("JobCompleted", bad_result), ("JobFailed", {"error": "bad\x00error"})],
                 JobFailed(id=self.job, error="No rows")),
                ("worker", (QuotaReserved, CancellationRequested), worker.handle,
                 [("QuotaReserved", {"csv": "a\x00b\n1"})], CancellationRequested(id=self.job)),
            ):
                receive = broker.make_receiver(service, queue, types, handler)

                for kind, payload in invalid:
                    body = json.dumps({**payload, "id": str(self.job)})
                    broker.publish(channel, queue, body, uuid4(), kind)

                broker.publish(channel, queue, valid.model_dump_json(), uuid4(), type(valid).__name__)

                for _ in range(len(invalid) + 1):
                    delivery, props, body = channel.basic_get(queue)
                    self.assertIsNotNone(delivery)
                    receive(channel, delivery, props, body)

            # Closing the channel would requeue any unacknowledged deliveries.
            channel.close()
            self.assertIsNone(connection.channel().basic_get(queue)[0])

        self.assertEqual(self.status().status, "COMPENSATING")
        self.assertEqual(self.status().error, "No rows")
        self.assertEqual(self.row("SELECT status FROM worker.reports")["status"], "INVALIDATED")
        self.assertEqual(self.row("SELECT count(*) AS n FROM processed")["n"], 2)
        self.assertEqual(self.row("SELECT count(*) AS n FROM worker.processed")["n"], 1)

    def test_rollback_includes_processed_and_outbox(self):
        event_id, event = uuid4(), JobCreated(id=self.job)

        def fail(conn, message):
            saga.handle(conn, message)
            raise RuntimeError("before commit")

        with self.assertRaises(RuntimeError):
            broker.dispatch("api", fail, event_id, event)

        self.assertEqual(self.status().status, "ACCEPTED")
        self.quota(0, 0)
        self.assertEqual(self.row("SELECT count(*) AS n FROM processed")["n"], 0)
        self.assertEqual(self.row("SELECT count(*) AS n FROM outbox")["n"], 1)

        broker.dispatch("api", saga.handle, event_id, event)
        self.quota(1, 0)

    def test_relay_crash_after_publish_before_mark(self):
        self.reserve()
        self.twice(QuotaReserved(id=self.job, csv=CSV), "worker")
        self.assertEqual(self.row("SELECT count(*) AS n FROM worker.outbox")["n"], 1)

        with broker.connect() as connection:
            channel = connection.channel()
            channel.confirm_delivery()
            queue = channel.queue_declare(queue="", exclusive=True).method.queue

            with db.connect("worker") as conn:
                conn.execute("UPDATE outbox SET destination = %s", (queue,))

            child = multiprocessing.get_context("spawn").Process(target=crash_after_confirm)
            child.start()
            child.join(15)

            if child.is_alive():
                child.kill()
                child.join()

            self.assertEqual(child.exitcode, 17)
            self.assertIsNone(self.row("SELECT published_at FROM worker.outbox")["published_at"])

            with db.connect("worker") as conn:
                before_publish = conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"]
                self.assertTrue(broker.relay_once(conn, channel))
                self.assertFalse(broker.relay_once(conn, channel))

            outbox = self.row("SELECT id, published_at FROM worker.outbox")
            self.assertGreaterEqual(outbox["published_at"], before_publish)

            receive = broker.make_receiver("api", queue, saga.EVENTS, saga.handle)

            for _ in range(2):
                delivery, props, body = channel.basic_get(queue)
                self.assertIsNotNone(delivery)
                self.assertEqual(UUID(props.message_id), outbox["id"])
                self.assertEqual(props.type, "JobCompleted")

                receive(channel, delivery, props, body)
                self.assertEqual(self.status().status, "PROCESSED")

            self.assertIsNone(channel.basic_get(queue)[0])

        self.assertEqual(self.row("SELECT count(*) AS n FROM processed WHERE event_type='JobCompleted'")["n"], 1)
        self.assertEqual(self.row("SELECT count(*) AS n FROM outbox WHERE event_type='ReportReady'")["n"], 1)

        self.twice(ReportReady(id=self.job))
        self.quota(0, 1)
