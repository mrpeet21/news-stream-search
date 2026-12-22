from pathlib import Path

from qdrant_client import QdrantClient
from streamlit.testing.v1 import AppTest

from news_stream.schema import News
from news_stream.storage import SearchStore

ROOT = Path(__file__).resolve().parents[1]


def test_ui_search_and_publish(monkeypatch):
    store = SearchStore(QdrantClient(':memory:'), 'ui_news', 'test-model')
    store.ensure(3)
    event = News.from_dict({'title': 'Продукты стали дороже', 'text': 'Цены на еду выросли', 'category': 'economics'}).event()
    store.upsert([event], [[1.0, 0.0, 0.0]], 'worker-test')

    class Embedder:
        dimension = 3

        def __init__(self, settings):
            pass

        def encode(self, texts):
            return [[1.0, 0.0, 0.0] for text in texts]

    published = []
    monkeypatch.setattr('news_stream.embedding.Embedder', Embedder)
    monkeypatch.setattr(SearchStore, 'connect', classmethod(lambda cls, settings: store))
    monkeypatch.setattr('news_stream.kafka_io.consumer_lag', lambda settings: [{'lag': 0}])
    monkeypatch.setattr('news_stream.kafka_io.publish_documents', lambda settings, documents, **kwargs: published.extend(documents))

    app = AppTest.from_file(str(ROOT / 'app.py')).run(timeout=20)
    assert not app.exception
    next(button for button in app.button if button.label == 'Найти').click().run(timeout=20)
    assert not app.exception
    assert any('Продукты стали дороже' in heading.value for heading in app.subheader)
    next(field for field in app.text_input if field.label == 'Заголовок').set_value('Новая публикация')
    next(button for button in app.button if button.label == 'Отправить в поток').click().run(timeout=20)
    assert not app.exception
    assert published[0].title == 'Новая публикация'
    assert any('принята' in success.value for success in app.success)
    store.client.close()
