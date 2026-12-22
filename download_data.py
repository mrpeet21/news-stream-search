"""Download the course's actual news.txt.gz, preserving its original format."""
import argparse
from pathlib import Path
import shutil
from urllib.request import urlopen

from news_stream.cli_utils import run
from news_stream.source import iter_news

URL = 'https://raw.githubusercontent.com/alexmk7/nlp-2026/main/data/news.txt.gz'


def main():
    parser = argparse.ArgumentParser(description='Скачать архив новостей NLP-курса')
    parser.add_argument('--output', default='data/course_news.txt.gz')
    args = parser.parse_args()
    target = Path(args.output)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(target.stem + '.part.gz')
    try:
        with urlopen(URL, timeout=60) as response, temporary.open('wb') as output:
            shutil.copyfileobj(response, output)
        if temporary.stat().st_size == 0:
            raise ValueError('Скачан пустой файл')
        next(iter_news(temporary, limit=1))
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)
    print(f'Сохранено: {target} ({target.stat().st_size} байт)')


if __name__ == '__main__':
    run(main)
