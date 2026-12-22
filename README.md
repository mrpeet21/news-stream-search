# Семантический поиск по потоку новостей

Учебный проект по потоковой обработке данных и NLP. Новости поступают в Kafka,
Python-обработчики добавляют их в векторный индекс Qdrant. В Streamlit можно
искать публикации по смыслу, выбирать рубрику, смотреть ленту и добавлять новости.

## Как работает

```mermaid
flowchart TD
  S["Файл с новостями"] --> K["Kafka: 3 партиции"]
  U["Streamlit: добавление новости"] --> K
  K --> W["Python workers"]
  W --> Q["Qdrant: тексты и векторы"]
  W --> D["news.invalid: ошибочные события"]
  Q --> V["Streamlit и CLI: поиск"]
```

Модель — [multilingual MiniLM](https://huggingface.co/sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2):
384 измерения, работа на CPU. Векторизуются заголовок и начало статьи,
полный текст сохраняется в Qdrant. Запрос кодируется той же моделью;
документы ранжируются по cosine similarity.

## Быстрый запуск

Нужны Docker с Compose v2 и интернет для первой загрузки образов и модели.
Ориентир для Docker — 4 CPU и 6 ГБ RAM. Команды выполняются из папки с
`compose.yaml`; файл `.env` необязателен.

```bash
docker compose build worker
docker compose up -d --no-build
docker compose run --rm producer
```

Откройте **http://localhost:8501** и попробуйте запрос
«увеличение стоимости продуктовой корзины».

При первом запуске дождитесь загрузки модели. Сервисы `model` и `topics`
завершаются с кодом 0, а `worker` и `ui` продолжают работать.
Состояние и логи: `docker compose ps -a`, `docker compose logs --tail 50 worker`.

## Данные и CLI

В комплекте — `data/demo.jsonl`: 24 искусственные новости для демонстрации.
Архив [новостей курса](https://github.com/alexmk7/nlp-2026/blob/main/data/news.txt.gz)
можно воспроизвести как поток с заданной скоростью:

```bash
docker compose run --rm cli python download_data.py
docker compose run --rm producer --file data/course_news.txt.gz --limit 1000 --rate 5
```

Поддерживаются JSONL и TSV (`category<TAB>title<TAB>text`), в том числе gzip.
Повторная отправка документа с тем же ID обновляет его запись в индексе.

Отдельные команды индексации и поиска для NLP:

```bash
docker compose run --rm cli python index.py --file data/demo.jsonl
docker compose run --rm cli python search.py "подорожание продуктов" --top-k 5
```

`index.py` пишет напрямую в Qdrant. Для потоковой обработки используйте `producer`.
У `search.py` также есть параметры `--category` и `--json`.

## Масштабирование и доставка

Несколько workers одной consumer group распределяют между собой партиции:

```bash
docker compose up -d --no-build --no-deps --scale worker=2 worker
```

При трёх партициях одновременно читать поток могут до трёх workers группы.
Доставка — **at-least-once**: offsets подтверждаются после записи в Qdrant,
а повторно доставленный документ обновляется по постоянному ID.
Некорректные сообщения отправляются в `news.invalid`.

Проверено восстановление: при остановленном worker накопились 24 сообщения,
после запуска очередь вернулась к 0, число документов сохранилось.
В проекте один Kafka broker и один Qdrant; масштабируются обработчики.

## Результаты

На одном ноутбуке с Windows и Docker Desktop выполнены по три запуска
на 1000 архивных документов. Модель была загружена заранее.

| Workers | Медиана времени, с | Медиана документов/с |
|---|---:|---:|
| 1 | 50,922 | 19,638 |
| 2 | 39,607 | 25,248 |

Ускорение — **1,29 раза**, время уменьшилось на **22,2%**.
Исходные измерения: [results/benchmark.csv](results/benchmark.csv).
Результат относится к этой конфигурации; в повторных запусках документы
обновлялись по прежним ID.

Для нового замера дождитесь готовности workers и нулевой очереди в интерфейсе:

```bash
docker compose run --rm --no-deps cli python benchmark.py --file data/course_news.txt.gz --limit 1000 --label workers_2_run_1 --output results/benchmark_repeated.csv
```

На 24 искусственных новостях и 8 размеченных запросах получены
**Precision@3 = 0,5**, **Recall@3 = 1**, **MRR@3 = 1**.
Для повторной оценки используйте `python evaluate.py` через сервис `cli`
на коллекции только с `demo.jsonl`. Качество на реальных новостях требует
отдельного набора с разметкой.

## Разработка

Для локальной разработки нужен Python 3.11/3.12. В активированном
виртуальном окружении:

```bash
python -m pip install torch==2.6.0 --index-url https://download.pytorch.org/whl/cpu
python -m pip install -r requirements.txt -r requirements-dev.txt
python -m pytest -q
```

Тесты проверяют чтение данных, повторную доставку, ошибки, поиск и интерфейс.
Проверка настоящей модели включается переменной `RUN_MODEL_TESTS=1`.

Настройки — в `.env.example`. Остановка: `docker compose down`;
данные Kafka, Qdrant и модель сохраняются в Docker volumes.
