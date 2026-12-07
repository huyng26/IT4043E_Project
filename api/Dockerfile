# Build from the repository root: docker build -f api/Dockerfile -t urban-air-quality-api:local .
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY pyproject.toml models.py ./
# collectors/ and streaming/ are used only by the opt-in demo and the report builder.
COPY api ./api
COPY collectors ./collectors
COPY database ./database
COPY streaming ./streaming
RUN pip install '.[api]' && useradd --create-home --uid 10001 api
USER 10001
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health/live', timeout=3)"]
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
