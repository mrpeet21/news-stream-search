from dataclasses import dataclass
import os


@dataclass(frozen=True)
class Settings:
    kafka: str = 'localhost:19092'
    topic: str = 'news.raw'
    dead_letter_topic: str = 'news.invalid'
    group: str = 'news-indexers'
    qdrant_url: str = 'http://localhost:6333'
    collection: str = 'news'
    model: str = 'sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2'
    batch_size: int = 16
    cpu_threads: int = 2

    @classmethod
    def from_env(cls):
        return cls(
            kafka=os.getenv('KAFKA_BOOTSTRAP_SERVERS', cls.kafka),
            topic=os.getenv('KAFKA_TOPIC', cls.topic),
            dead_letter_topic=os.getenv('KAFKA_DLQ_TOPIC', cls.dead_letter_topic),
            group=os.getenv('KAFKA_GROUP_ID', cls.group),
            qdrant_url=os.getenv('QDRANT_URL', cls.qdrant_url),
            collection=os.getenv('COLLECTION_NAME', cls.collection),
            model=os.getenv('MODEL_NAME', cls.model),
            batch_size=int(os.getenv('BATCH_SIZE', cls.batch_size)),
            cpu_threads=int(os.getenv('CPU_THREADS', cls.cpu_threads)),
        )

    def __post_init__(self):
        if self.batch_size < 1 or self.cpu_threads < 1:
            raise ValueError('BATCH_SIZE и CPU_THREADS должны быть положительными')
