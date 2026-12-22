"""Measure warm end-to-end ingestion. Scale workers in Compose before a run."""
import argparse
import csv
import json
from pathlib import Path
import time
import uuid

from news_stream.cli_utils import run
from news_stream.config import Settings
from news_stream.kafka_io import consumer_lag, publish_documents
from news_stream.source import iter_news
from news_stream.storage import SearchStore


def main():
    parser = argparse.ArgumentParser(description='Замер сквозной обработки с заранее запущенными workers')
    parser.add_argument('--file', default='data/demo.jsonl')
    parser.add_argument('--limit', type=int, default=1000)
    parser.add_argument('--label', required=True, help='Например workers_1_run_1')
    parser.add_argument('--timeout', type=float, default=300)
    parser.add_argument('--output', default='results/benchmark.csv')
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error('--timeout должен быть положительным')
    settings = Settings.from_env()
    store = SearchStore.connect(settings)
    documents = list(iter_news(args.file, args.limit))
    expected = len({document.id for document in documents})
    if not expected:
        parser.error('Нет документов для измерения')
    if sum(row['lag'] for row in consumer_lag(settings)):
        raise RuntimeError('Перед замером дождитесь нулевого Kafka lag')
    run_id = 'bench-' + str(uuid.uuid4())
    started = time.monotonic()
    sent = publish_documents(settings, documents, rate=0, run_id=run_id)
    while True:
        indexed = store.count(run_id=run_id)
        if indexed >= expected:
            break
        if time.monotonic() - started > args.timeout:
            raise TimeoutError(f'За {args.timeout} с обработано {indexed} из {expected} документов')
        time.sleep(0.1)
    elapsed = time.monotonic() - started
    row = {
        'label': args.label, 'run_id': run_id, 'sent_events': sent,
        'unique_documents': expected, 'elapsed_seconds': round(elapsed, 3),
        'documents_per_second': round(expected / elapsed, 3),
    }
    target = Path(args.output)
    target.parent.mkdir(parents=True, exist_ok=True)
    add_header = not target.exists() or target.stat().st_size == 0
    with target.open('a', encoding='utf-8', newline='') as output:
        writer = csv.DictWriter(output, fieldnames=list(row))
        if add_header:
            writer.writeheader()
        writer.writerow(row)
    print(json.dumps(row, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    run(main)
