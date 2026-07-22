FROM python:3.12-slim

WORKDIR /app

# System dependencies for tree-sitter (C compiler) and git operations
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    git \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies first (layer caching)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application source
COPY . ./parp/

# FAISS index directory (mounted as volume in docker-compose)
RUN mkdir -p /tmp/parp-index /tmp/parp-repos

ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1

EXPOSE 8000

CMD ["python", "-m", "parp.main"]
