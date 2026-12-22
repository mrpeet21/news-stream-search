import json
import logging
from pathlib import Path
import signal
import socket
import time

from confluent_kafka import Consumer, KafkaError, TopicPartition

from .config import Settings
from .embedding import Embedder
from .kafka_io import make_producer
from .schema import now_utc, validate_event
from .storage import SearchStore

LOG = logging.getLogger('worker')
READY = Path('/tmp/news-worker-ready')


def process_batch(messages, consumer, dead_letters, embedder, store, worker_id):
    events = []
    invalid = []
    positions = {}
    for message in messages:
        if message.error():
            if message.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise RuntimeError(str(message.error()))
        positions[(message.topic(), message.partition())] = max(
            positions.get((message.topic(), message.partition()), 0), message.offset() + 1,
        )
        try:
            value = message.value()
            if value is None:
                raise ValueError('Пустое сообщение')
            if len(value) > 512_000:
                raise ValueError('Слишком большое сообщение')
            events.append(validate_event(json.loads(value)))
        except (ValueError, TypeError, UnicodeDecodeError) as error:
            invalid.append({
                'reason': str(error), 'received_at': now_utc(),
                'source_topic': message.topic(), 'partition': message.partition(),
                'offset': message.offset(),
                'raw': (message.value() or b'').decode('utf-8', errors='replace')[:2000],
            })
    if events:
        store.upsert(events, embedder.documents(events), worker_id)
    for bad_event in invalid:
        dead_letters(bad_event)  # must acknowledge publication before advancing offsets
    if positions:
        consumer.commit(
            offsets=[TopicPartition(topic, partition, offset) for (topic, partition), offset in positions.items()],
            asynchronous=False,
        )
    return len(events), len(invalid)


def main():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    READY.unlink(missing_ok=True)
    settings = Settings.from_env()
    embedder = Embedder(settings)
    store = SearchStore.connect(settings)
    for attempt in range(6):
        try:
            store.ensure(embedder.dimension)
            break
        except ValueError:
            raise  # configuration errors need a corrected model or collection
        except Exception:
            if attempt == 5:
                raise
            LOG.exception('Qdrant пока недоступен, повтор подключения')
            time.sleep(min(2 ** attempt, 10))
    producer = make_producer(settings)
    consumer = Consumer({
        'bootstrap.servers': settings.kafka, 'group.id': settings.group,
        'auto.offset.reset': 'earliest', 'enable.auto.commit': False,
        'enable.auto.offset.store': False, 'max.poll.interval.ms': 600_000,
        'partition.assignment.strategy': 'cooperative-sticky',
        'client.id': socket.gethostname(),
    })
    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        stopping = True

    def assigned(client, partitions):
        LOG.info('Assigned partitions: %s', [(p.topic, p.partition) for p in partitions])
        READY.touch()

    def revoked(client, partitions):
        revoked_keys = {(partition.topic, partition.partition) for partition in partitions}
        remaining = [
            partition for partition in client.assignment()
            if (partition.topic, partition.partition) not in revoked_keys
        ]
        if not remaining:
            READY.unlink(missing_ok=True)
        LOG.info('Revoked partitions: %s', [(p.topic, p.partition) for p in partitions])

    def dead_letters(event):
        errors = []
        producer.produce(
            settings.dead_letter_topic, value=json.dumps(event, ensure_ascii=False).encode(),
            on_delivery=lambda error, message: errors.append(str(error)) if error else None,
        )
        pending = producer.flush(35)
        if errors or pending:
            raise RuntimeError('Не удалось сохранить сообщение в dead-letter topic')

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    consumer.subscribe([settings.topic], on_assign=assigned, on_revoke=revoked)
    try:
        while not stopping:
            messages = consumer.consume(num_messages=settings.batch_size, timeout=1)
            if not messages:
                continue
            started = time.monotonic()
            # If processing fails, exit without committing. Docker restarts the
            # worker; Qdrant safely overwrites already-written document IDs.
            count, invalid = process_batch(messages, consumer, dead_letters, embedder, store, socket.gethostname())
            elapsed = time.monotonic() - started
            LOG.info(json.dumps({
                'worker': socket.gethostname(), 'indexed_events': count,
                'invalid_events': invalid, 'batch_seconds': round(elapsed, 3),
                'events_per_second': round(count / max(elapsed, 0.0001), 2),
            }))
    finally:
        READY.unlink(missing_ok=True)
        consumer.close()
        producer.flush(10)


if __name__ == '__main__':
    main()
