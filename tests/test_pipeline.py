import json

import pytest
from qdrant_client import QdrantClient

from news_stream.schema import News
from news_stream.storage import SearchStore
from news_stream.worker import process_batch


@pytest.fixture
def store():
    client = QdrantClient(':memory:')
    store = SearchStore(client, 'test_news', 'test-embedding')
    store.ensure(3)
    yield store
    client.close()


class Message:
    def __init__(self, value, offset=0, partition=0):
        self.payload = value
        self.position = offset
        self.number = partition

    def error(self):
        return None

    def value(self):
        return self.payload

    def topic(self):
        return 'news.raw'

    def partition(self):
        return self.number

    def offset(self):
        return self.position


class Consumer:
    def __init__(self):
        self.commits = []

    def commit(self, **kwargs):
        self.commits.append(kwargs)


class TestEmbedder:
    __test__ = False

    def documents(self, events):
        return [[1.0, 0.0, 0.0] for event in events]


def message(title='Новость', offset=0, partition=0):
    event = News.from_dict({'title': title, 'text': 'Описание', 'category': 'science'}).event('test-run')
    return Message(json.dumps(event).encode(), offset, partition)


def test_duplicate_delivery_and_commit_boundaries(store):
    consumer = Consumer()
    messages = [message(offset=10), message(offset=11), message('Другая', 7, 1)]
    assert process_batch(messages, consumer, lambda event: None, TestEmbedder(), store, 'worker-1') == (3, 0)
    assert store.count() == 2
    assert store.count(run_id='test-run') == 2
    offsets = consumer.commits[0]['offsets']
    assert {(p.partition, p.offset) for p in offsets} == {(0, 12), (1, 8)}
    assert consumer.commits[0]['asynchronous'] is False
    process_batch(messages, consumer, lambda event: None, TestEmbedder(), store, 'worker-1')
    assert store.count() == 2


def test_failed_storage_does_not_commit():
    class BrokenStore:
        def upsert(self, *args):
            raise RuntimeError('storage unavailable')

    consumer = Consumer()
    with pytest.raises(RuntimeError, match='storage unavailable'):
        process_batch([message()], consumer, lambda event: None, TestEmbedder(), BrokenStore(), 'worker')
    assert consumer.commits == []


def test_bad_message_goes_to_dlq_before_commit(store):
    consumer = Consumer()
    dead_letters = []
    result = process_batch([Message(b'{not json}', 5)], consumer, dead_letters.append, TestEmbedder(), store, 'worker')
    assert result == (0, 1)
    assert dead_letters[0]['offset'] == 5
    assert dead_letters[0]['raw'] == '{not json}'
    assert consumer.commits[0]['offsets'][0].offset == 6


def test_failed_dlq_publish_does_not_commit(store):
    def broken(event):
        raise RuntimeError('DLQ unavailable')

    consumer = Consumer()
    with pytest.raises(RuntimeError, match='DLQ unavailable'):
        process_batch([Message(b'bad')], consumer, broken, TestEmbedder(), store, 'worker')
    assert consumer.commits == []


def test_filtered_search_and_model_compatibility(store):
    events = [
        News.from_dict({'id': 'first', 'title': 'Экономика', 'category': 'economics'}).event(),
        News.from_dict({'id': 'second', 'title': 'Спорт', 'category': 'sport'}).event(),
    ]
    store.upsert(events, [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0]], 'worker')
    assert store.search([1.0, 0.0, 0.0], 1)[0]['title'] == 'Экономика'
    assert store.search([1.0, 0.0, 0.0], 2, 'sport')[0]['title'] == 'Спорт'
    assert len(store.latest()) == 2
    assert store.count(updated_seconds=60) == 2
    with pytest.raises(ValueError, match='другая модель'):
        SearchStore(store.client, store.collection, 'different-model').ensure(3)
    with pytest.raises(ValueError, match='Параметры коллекции'):
        store.ensure(5)
