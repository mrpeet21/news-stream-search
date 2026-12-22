import argparse
import json

from news_stream.cli_utils import run
from news_stream.config import Settings
from news_stream.embedding import Embedder
from news_stream.storage import SearchStore


def main():
    parser = argparse.ArgumentParser(description='Семантический поиск по новостям')
    parser.add_argument('query')
    parser.add_argument('--top-k', type=int, default=5)
    parser.add_argument('--category')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args()
    if not args.query.strip() or not 1 <= args.top_k <= 100:
        parser.error('Нужны непустой запрос и --top-k от 1 до 100')
    settings = Settings.from_env()
    embedder = Embedder(settings)
    store = SearchStore.connect(settings)
    if not store.count():
        raise ValueError('Индекс пуст. Сначала запустите поток или index.py.')
    store.ensure(embedder.dimension)
    results = store.search(embedder.encode([args.query])[0], args.top_k, args.category)
    if args.json:
        print(json.dumps(results, ensure_ascii=False, indent=2))
    else:
        for index, result in enumerate(results, 1):
            print(f"{index}. [{result['category']}] {result['title']} (cosine={result['score']:.3f})")
            print(result['text'][:250] + '\n')
        if not results:
            print('Документов по выбранному фильтру нет')


if __name__ == '__main__':
    run(main)
