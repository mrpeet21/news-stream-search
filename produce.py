"""Replay a finite dataset through Kafka. Each repeat preserves document IDs."""
import argparse

from news_stream.cli_utils import run
from news_stream.config import Settings
from news_stream.kafka_io import publish_documents
from news_stream.source import iter_news


def main():
    parser = argparse.ArgumentParser(description='Отправить новости в Kafka')
    parser.add_argument('--file', default='data/demo.jsonl')
    parser.add_argument('--limit', type=int, default=1000)
    parser.add_argument('--rate', type=float, default=2, help='Событий в секунду, 0 = без задержки')
    parser.add_argument('--repeat', type=int, default=1)
    parser.add_argument('--run-id', default='demo')
    args = parser.parse_args()
    documents = list(iter_news(args.file, args.limit))
    if not documents:
        parser.error('Файл не содержит новостей')
    count = publish_documents(Settings.from_env(), documents, args.rate, args.repeat, args.run_id)
    print(f'Kafka подтвердила {count} сообщений; уникальных документов: {len({d.id for d in documents})}')


if __name__ == '__main__':
    run(main)
