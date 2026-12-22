import os
from pathlib import Path

import pytest
from qdrant_client import QdrantClient

from news_stream.config import Settings
from news_stream.embedding import Embedder
from news_stream.source import iter_news
from news_stream.storage import SearchStore

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.skipif(os.getenv('RUN_MODEL_TESTS') != '1', reason='Requires the actual downloaded multilingual model')
def test_real_model_retrieval():
    settings = Settings.from_env()
    model = Embedder(settings)
    store = SearchStore(QdrantClient(':memory:'), 'semantic', model.name)
    store.ensure(model.dimension)
    events = [news.event() for news in iter_news(ROOT / 'data/demo.jsonl')]
    store.upsert(events, model.documents(events), 'test-real-model')
    hits = store.search(model.encode(['увеличение стоимости продуктовой корзины'])[0], 3)
    assert any(hit['title'] in ['Продукты в магазинах стали дороже', 'Исследование семейного бюджета'] for hit in hits)
    assert model.dimension == 384
    store.client.close()
