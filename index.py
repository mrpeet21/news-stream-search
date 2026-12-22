"""Standalone NLP indexing CLI; the streaming pipeline uses produce.py instead."""
import argparse
from itertools import islice

from news_stream.cli_utils import run
from news_stream.config import Settings
from news_stream.embedding import Embedder
from news_stream.source import iter_news
from news_stream.storage import SearchStore


def main():
    parser = argparse.ArgumentParser(description='Индексировать документы напрямую в Qdrant (NLP CLI)')
    parser.add_argument('--file', required=True)
    parser.add_argument('--limit', type=int, default=1000)
    parser.add_argument('--batch-size', type=int, default=16)
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error('--batch-size должен быть положительным')
    settings = Settings.from_env()
    embedder = Embedder(settings)
    store = SearchStore.connect(settings)
    store.ensure(embedder.dimension)
    source = iter(iter_news(args.file, args.limit))
    total = 0
    while batch := list(islice(source, args.batch_size)):
        events = [document.event('nlp-cli') for document in batch]
        store.upsert(events, embedder.documents(events), 'index-cli')
        total += len(events)
        print(f'Проиндексировано записей: {total}', flush=True)
    if not total:
        raise ValueError('Файл не содержит новостей')


if __name__ == '__main__':
    run(main)
