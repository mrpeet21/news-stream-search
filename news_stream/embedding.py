from .config import Settings


class Embedder:
    def __init__(self, settings: Settings):
        # Lazy import lets source tools and unit tests run without downloading ML weights.
        import torch
        from sentence_transformers import SentenceTransformer

        torch.set_num_threads(settings.cpu_threads)
        self.name = settings.model
        self.model = SentenceTransformer(self.name, device='cpu', trust_remote_code=False)
        self.dimension = self.model.get_sentence_embedding_dimension()

    def documents(self, events):
        # MiniLM has a short context. Index the title and beginning of the article;
        # keep the full input text in the payload for viewing.
        texts = [event['title'] + '. ' + event['text'][:600] for event in events]
        return self.encode(texts)

    def encode(self, texts):
        return self.model.encode(
            texts, batch_size=16, normalize_embeddings=True,
            convert_to_numpy=True, show_progress_bar=False,
        ).tolist()
