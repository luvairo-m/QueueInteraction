import json
import logging
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from threading import Event, Thread
from uuid import UUID

import pika
import psycopg
from pika.adapters.blocking_connection import BlockingChannel
from psycopg import Connection

from . import db
from .contracts import Message

TASKS = "tasks"
RESULTS = "results"

log = logging.getLogger(__name__)


@contextmanager
def connect() -> Iterator[pika.BlockingConnection]:
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=os.environ.get("RABBITMQ_HOST", "rabbitmq"),
            credentials=pika.PlainCredentials(
                os.environ.get("RABBITMQ_DEFAULT_USER", "queue_demo"),
                os.environ.get("RABBITMQ_DEFAULT_PASS", "queue_demo"),
            ),
            heartbeat=15,
            socket_timeout=2,
            stack_timeout=4,
            blocked_connection_timeout=4,
        )
    )

    try:
        yield connection
    finally:
        if connection.is_open:
            with suppress(pika.exceptions.AMQPError, OSError):
                connection.close()


def declare_queues(channel: BlockingChannel) -> None:
    for queue in (TASKS, RESULTS):
        channel.queue_declare(queue=queue, durable=True, arguments={"x-queue-type": "classic"})


def publish(channel: BlockingChannel, queue: str, body: str, event_id: UUID, kind: str) -> None:
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=body.encode("utf-8"),
        mandatory=True,
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            message_id=str(event_id),
            type=kind,
        ),
    )


def relay_once(database: Connection, channel: BlockingChannel) -> bool:
    # Keep the row locked through the broker confirm. A crash rolls back only the mark.
    with database.transaction():
        row = database.execute(
            """SELECT * FROM outbox WHERE published_at IS NULL
               ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED"""
        ).fetchone()

        if row is None:
            return False

        publish(channel, row["destination"], json.dumps(row["payload"]), row["id"], row["event_type"])
        database.execute("UPDATE outbox SET published_at = clock_timestamp() WHERE id = %s", (row["id"],))

        return True


def relay(service: db.Service, stop: Event) -> None:
    while not stop.is_set():
        try:
            with connect() as connection, db.connect(service) as database:
                database.autocommit = True

                channel = connection.channel()
                declare_queues(channel)
                channel.confirm_delivery()

                while not stop.is_set():
                    if not relay_once(database, channel):
                        connection.sleep(0.25)
        except (pika.exceptions.AMQPError, psycopg.Error, OSError):
            log.exception("Relay disconnected for %s", service)
            stop.wait(1)


Handler = Callable[[Connection, Message], None]


def dispatch(service: db.Service, handler: Handler, event_id: UUID, message: Message) -> None:
    with db.connect(service) as database:
        if db.claim(database, service, event_id, message):
            handler(database, message)
        else:
            log.info("Duplicate %s for %s", event_id, message.id)


def make_receiver(service: db.Service, queue: str, types: tuple[type[Message], ...], handler: Handler):
    contracts = {model.__name__: model for model in types}

    def receive(channel, delivery, properties, body):
        try:
            model = contracts[properties.type]
            event_id = UUID(str(properties.message_id))
            message = model.model_validate_json(body)
        except (KeyError, ValueError):
            log.warning("Discarding invalid message on %s", queue)
            channel.basic_reject(delivery.delivery_tag, requeue=False)
            return

        dispatch(service, handler, event_id, message)
        channel.basic_ack(delivery.delivery_tag)

    return receive


def run(service: db.Service, queue: str, types: tuple[type[Message], ...],
        handler: Handler, stop: Event) -> None:
    receive = make_receiver(service, queue, types, handler)

    publisher = Thread(target=relay, args=(service, stop), daemon=True)
    publisher.start()

    try:
        while not stop.is_set():
            try:
                with connect() as connection:
                    channel = connection.channel()
                    declare_queues(channel)

                    channel.basic_qos(prefetch_count=1)
                    channel.basic_consume(queue, receive, auto_ack=False)
                    log.info("Consuming %s", queue)

                    while not stop.is_set() and channel.is_open and channel.consumer_tags:
                        connection.process_data_events(time_limit=0.5)
            except (pika.exceptions.AMQPError, psycopg.Error, OSError):
                # Closing the connection requeues deliveries without an ACK.
                log.exception("Consumer disconnected for %s", queue)

            stop.wait(1)
    finally:
        stop.set()
        publisher.join(6)
