import gzip
import json
from pathlib import Path

import pytest

from news_stream.schema import News, point_id, validate_event
from news_stream.source import iter_news

ROOT = Path(__file__).resolve().parents[1]


def test_demo_is_valid_and_ids_are_stable():
    first = list(iter_news(ROOT / 'data/demo.jsonl'))
    second = list(iter_news(ROOT / 'data/demo.jsonl'))
    assert len(first) == 24
    assert first == second
    assert len({news.id for news in first}) == 24
    assert first[0].id == point_id('demo-001')
    assert validate_event(first[0].event())['id'] == first[0].id


def test_gzip_tsv_header_unicode_limit(tmp_path):
    source = tmp_path / 'news.txt.gz'
    with gzip.open(source, 'wt', encoding='utf-8-sig') as output:
        output.write('category\ttitle\ttext\nscience\tЗаголовок\tРусский текст\neconomics\tЦены\tМагазин\n')
    rows = list(iter_news(source, limit=1))
    assert len(rows) == 1
    assert rows[0].title == 'Заголовок'
    assert rows[0].text == 'Русский текст'


def test_jsonl_error_includes_line_number(tmp_path):
    source = tmp_path / 'bad.jsonl'
    source.write_text(json.dumps({'title': 'Valid'}) + '\n{"title": 123}\n')
    with pytest.raises(ValueError, match='bad.jsonl:2'):
        list(iter_news(source))


@pytest.mark.parametrize('bad', [{}, {'text': 12}, {'title': 'x', 'category': None}, {'title': 'a' * 501}])
def test_bad_documents_rejected(bad):
    with pytest.raises(ValueError):
        News.from_dict(bad)


def test_events_require_timezone():
    event = News.from_dict({'title': 'News'}).event()
    event['emitted_at'] = '2026-01-01T10:00:00'
    with pytest.raises(ValueError, match='часовой пояс'):
        validate_event(event)


def test_duplicate_text_gets_same_id_but_events_are_distinct():
    news = News.from_dict({'title': 'Повтор', 'text': 'Текст'})
    assert news.id == News.from_dict({'title': 'Повтор', 'text': 'Текст'}).id
    assert news.event()['event_id'] != news.event()['event_id']
