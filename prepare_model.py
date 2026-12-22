from news_stream.cli_utils import run
from news_stream.config import Settings
from news_stream.embedding import Embedder


def main():
    model = Embedder(Settings.from_env())
    model.encode(['Проверка модели поиска'])
    print(f'Модель готова: {model.name}; размерность: {model.dimension}')


if __name__ == '__main__':
    run(main)
