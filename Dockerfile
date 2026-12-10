FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY pyproject.toml README.md ./
COPY gfs ./gfs
RUN pip install --no-cache-dir .

EXPOSE 50052 50061 50062 50063

COPY ui ./ui
