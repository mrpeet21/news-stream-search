from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import uuid


def now_utc():
    return datetime.now(timezone.utc).isoformat()


def point_id(value):
    """Use stable Qdrant-compatible IDs, including for non-UUID source IDs."""
    try:
        return str(uuid.UUID(str(value)))
    except ValueError:
        return str(uuid.uuid5(uuid.NAMESPACE_URL, 'news-stream:' + str(value)))


@dataclass(frozen=True)
class News:
    id: str
    category: str
    title: str
    text: str

    @classmethod
    def from_dict(cls, data):
        if not isinstance(data, dict):
            raise ValueError('Новость должна быть JSON-объектом')
        for key in ['title', 'text', 'category']:
            if key in data and not isinstance(data[key], str):
                raise ValueError(f'Поле {key} должно быть строкой')
        title = data.get('title', '').strip()
        text = data.get('text', '').strip()
        category = data.get('category', 'other').strip() or 'other'
        if not title and not text:
            raise ValueError('Пустой заголовок и текст')
        title = title or text[:80]
        if len(title) > 500 or len(text) > 50_000 or len(category) > 64:
            raise ValueError('Превышен размер полей новости')
        source_id = data.get('id')
        if source_id is None:
            source_id = category + '\n' + title + '\n' + text
        return cls(point_id(source_id), category, title, text)

    def event(self, run_id='demo'):
        return {
            **asdict(self), 'emitted_at': now_utc(),
            'event_id': str(uuid.uuid4()), 'run_id': str(run_id),
        }


def validate_event(data):
    document = News.from_dict(data)
    for key in ['emitted_at', 'run_id', 'event_id']:
        if not isinstance(data.get(key), str) or not data[key]:
            raise ValueError(f'Не заполнено поле {key}')
    timestamp = datetime.fromisoformat(data['emitted_at'].replace('Z', '+00:00'))
    if timestamp.tzinfo is None:
        raise ValueError('emitted_at должен содержать часовой пояс')
    if len(data['run_id']) > 200 or len(data['event_id']) > 200:
        raise ValueError('Слишком длинный идентификатор события')
    return {
        **asdict(document), 'emitted_at': timestamp.astimezone(timezone.utc).isoformat(),
        'run_id': data['run_id'], 'event_id': data['event_id'],
    }
