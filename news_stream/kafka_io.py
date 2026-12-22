import json
import time

from confluent_kafka import Consumer, Producer, TopicPartition


def make_producer(settings):
    return Producer({
        'bootstrap.servers': settings.kafka,
        'enable.idempotence': True, 'acks': 'all',
        'delivery.timeout.ms': 30_000,
        'client.id': 'news-publisher',
    })


def publish_documents(settings, documents, rate=0, repeat=1, run_id='demo'):
    if rate < 0 or repeat < 1:
        raise ValueError('rate >= 0, repeat >= 1')
    producer = make_producer(settings)
    failures = []
    sent = 0

    def delivered(error, message):
        if error:
            failures.append(str(error))

    try:
        for _ in range(repeat):
            for document in documents:
                if failures:
                    raise RuntimeError(f'Kafka не приняла сообщение: {failures[0]}')
                event = document.event(run_id)
                while True:
                    try:
                        producer.produce(
                            settings.topic, key=document.id,
                            value=json.dumps(event, ensure_ascii=False).encode(),
                            on_delivery=delivered,
                        )
                        break
                    except BufferError:
                        producer.poll(0.1)
                producer.poll(0)
                sent += 1
                if rate:
                    time.sleep(1 / rate)
    finally:
        pending = producer.flush(35)
    if failures or pending:
        raise RuntimeError(f'Ошибка доставки в Kafka: {failures[:1]}, не доставлено: {pending}')
    return sent


def consumer_lag(settings):
    # Do not subscribe: this observer does not join or rebalance the worker group.
    consumer = Consumer({
        'bootstrap.servers': settings.kafka, 'group.id': settings.group,
        'enable.auto.commit': False, 'socket.timeout.ms': 3000,
    })
    try:
        metadata = consumer.list_topics(settings.topic, timeout=3)
        topic = metadata.topics.get(settings.topic)
        if topic is None or topic.error:
            raise RuntimeError('Топик недоступен')
        partitions = [TopicPartition(settings.topic, number) for number in topic.partitions]
        committed = consumer.committed(partitions, timeout=3)
        rows = []
        for partition in committed:
            low, high = consumer.get_watermark_offsets(partition, timeout=3, cached=False)
            offset = partition.offset if partition.offset >= 0 else low
            rows.append({'partition': partition.partition, 'committed': offset, 'end': high, 'lag': max(0, high - offset)})
        return rows
    finally:
        consumer.close()
