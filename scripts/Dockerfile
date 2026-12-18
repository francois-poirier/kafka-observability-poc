FROM python:3.12-slim

WORKDIR /app

COPY scripts/requirements.txt .
RUN pip install --no-cache-dir --requirement requirements.txt

COPY scripts/*.py ./
