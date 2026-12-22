import gzip
import json
from pathlib import Path

from .schema import News


def iter_news(path, limit=None):
    path = Path(path)
    if limit is not None and limit < 1:
        raise ValueError('limit должен быть положительным')
    opener = gzip.open if path.suffix == '.gz' else open
    count = 0
    with opener(path, 'rt', encoding='utf-8-sig') as source:
        for line_number, line in enumerate(source, 1):
            line = line.strip()
            if not line:
                continue
            try:
                if line.startswith('{'):
                    data = json.loads(line)
                else:
                    columns = line.split('\t', 2)
                    if len(columns) != 3:
                        raise ValueError('Ожидается JSONL или category<TAB>title<TAB>text')
                    if columns[0].lower() in {'category', 'rubric', 'label'} and columns[1].lower() in {'title', 'headline'}:
                        continue
                    data = dict(zip(['category', 'title', 'text'], columns))
                yield News.from_dict(data)
            except (ValueError, TypeError) as error:
                raise ValueError(f'{path}:{line_number}: {error}') from error
            count += 1
            if limit is not None and count >= limit:
                break
