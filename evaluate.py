import argparse
import json

from news_stream.cli_utils import run
from news_stream.config import Settings
from news_stream.embedding import Embedder
from news_stream.schema import point_id
from news_stream.storage import SearchStore


def main():
    parser = argparse.ArgumentParser(description='Мини-проверка качества поиска на размеченных запросах')
    parser.add_argument('--queries', default='data/relevance.json')
    parser.add_argument('--top-k', type=int, default=3)
    args = parser.parse_args()
    if args.top_k < 1:
        parser.error('--top-k должен быть положительным')
    settings = Settings.from_env()
    embedder = Embedder(settings)
    store = SearchStore.connect(settings)
    store.ensure(embedder.dimension)
    with open(args.queries, encoding='utf-8') as source:
        queries = json.load(source)
    if not queries:
        raise ValueError('Нет запросов для оценки')
    precisions, recalls, reciprocal_ranks = [], [], []
    for item in queries:
        relevant = {point_id(value) for value in item['relevant_ids']}
        if not relevant:
            raise ValueError('Для каждого запроса нужны релевантные документы')
        # A missing evaluation corpus must fail, rather than producing misleading metrics.
        present = store.client.retrieve(store.collection, ids=list(relevant), with_payload=False)
        if len(present) != len(relevant):
            raise ValueError('В индексе нет всех размеченных документов. Сначала загрузите demo.jsonl.')
        hits = store.search(embedder.encode([item['query']])[0], args.top_k)
        positions = [index for index, hit in enumerate(hits, 1) if hit['id'] in relevant]
        precisions.append(len(positions) / args.top_k)
        recalls.append(len(positions) / len(relevant))
        reciprocal_ranks.append(1 / positions[0] if positions else 0)
        print(json.dumps({'query': item['query'], 'titles': [hit['title'] for hit in hits]}, ensure_ascii=False))
    print(json.dumps({
        'queries': len(queries), f'precision@{args.top_k}': sum(precisions) / len(queries),
        f'recall@{args.top_k}': sum(recalls) / len(queries),
        f'mrr@{args.top_k}': sum(reciprocal_ranks) / len(queries),
        'note': 'Небольшой искусственный набор: эти значения не оценивают качество на реальных новостях.',
    }, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    run(main)
