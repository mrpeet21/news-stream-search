FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HF_HOME=/models TOKENIZERS_PARALLELISM=false
WORKDIR /app
RUN python -m pip install --no-cache-dir torch==2.6.0 --index-url https://download.pytorch.org/whl/cpu
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt
RUN useradd --create-home --uid 1000 appuser && mkdir -p /models /app/results && chown -R appuser:appuser /models /app
COPY --chown=appuser:appuser . .
USER appuser
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501"]
