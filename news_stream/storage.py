from datetime import datetime, timedelta, timezone

from qdrant_client import QdrantClient, models
from qdrant_client.http.exceptions import UnexpectedResponse

from .schema import now_utc


class SearchStore:
    def __init__(self, client, collection, model_name):
        self.client = client
        self.collection = collection
        self.model_name = model_name

    @classmethod
    def connect(cls, settings):
        # Qdrant is a local service; do not route its traffic through shell proxies.
        return cls(QdrantClient(url=settings.qdrant_url, timeout=15, trust_env=False), settings.collection, settings.model)

    def ensure(self, dimension):
        if not self.client.collection_exists(self.collection):
            try:
                self.client.create_collection(
                    self.collection,
                    vectors_config=models.VectorParams(size=dimension, distance=models.Distance.COSINE),
                )
            except UnexpectedResponse as error:
                # Another worker may create the collection between check and create.
                if error.status_code != 409:
                    raise
        config = self.client.get_collection(self.collection).config.params.vectors
        if not isinstance(config, models.VectorParams) or config.size != dimension or config.distance != models.Distance.COSINE:
            raise ValueError('Параметры коллекции не совпадают с моделью. Задайте другое COLLECTION_NAME.')
        sample, _ = self.client.scroll(self.collection, limit=1, with_payload=True, with_vectors=False)
        if sample and sample[0].payload.get('model_name') != self.model_name:
            raise ValueError('В коллекции другая модель. Задайте другое COLLECTION_NAME.')
        for key, schema in [
            ('category', models.PayloadSchemaType.KEYWORD),
            ('run_id', models.PayloadSchemaType.KEYWORD),
            ('processed_at', models.PayloadSchemaType.DATETIME),
        ]:
            self.client.create_payload_index(self.collection, key, field_schema=schema, wait=True)

    def upsert(self, events, vectors, worker_id):
        if len(events) != len(vectors):
            raise ValueError('Количество векторов не совпадает с количеством событий')
        processed_at = now_utc()
        processed = datetime.fromisoformat(processed_at)
        points = []
        for event, vector in zip(events, vectors):
            emitted = datetime.fromisoformat(event['emitted_at'])
            payload = {
                **event, 'processed_at': processed_at, 'worker_id': worker_id,
                'model_name': self.model_name,
                'latency_ms': round(max(0, (processed - emitted).total_seconds() * 1000), 2),
            }
            points.append(models.PointStruct(id=event['id'], vector=vector, payload=payload))
        if points:
            # wait=True ensures the update completed before Kafka offsets are committed.
            self.client.upsert(self.collection, points=points, wait=True)

    def count(self, run_id=None, updated_seconds=None):
        if not self.client.collection_exists(self.collection):
            return 0
        conditions = []
        if run_id is not None:
            conditions.append(models.FieldCondition(key='run_id', match=models.MatchValue(value=run_id)))
        if updated_seconds is not None:
            start = datetime.now(timezone.utc) - timedelta(seconds=updated_seconds)
            conditions.append(models.FieldCondition(key='processed_at', range=models.DatetimeRange(gte=start)))
        return self.client.count(
            self.collection, exact=True,
            count_filter=models.Filter(must=conditions) if conditions else None,
        ).count

    def search(self, vector, limit=5, category=None):
        conditions = []
        if category:
            conditions.append(models.FieldCondition(key='category', match=models.MatchValue(value=category)))
        result = self.client.query_points(
            collection_name=self.collection, query=vector, limit=limit,
            query_filter=models.Filter(must=conditions) if conditions else None,
            with_payload=True,
        )
        return [{'id': str(point.id), 'score': point.score, **point.payload} for point in result.points]

    def latest(self, limit=20):
        if not self.client.collection_exists(self.collection):
            return []
        points, _ = self.client.scroll(
            self.collection, limit=limit, with_payload=True, with_vectors=False,
            order_by=models.OrderBy(key='processed_at', direction=models.Direction.DESC),
        )
        return [point.payload for point in points]
