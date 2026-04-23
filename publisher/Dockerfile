# ─── Publisher Dockerfile ─────────────────────────────────────────────────────
FROM python:3.11-slim

WORKDIR /app

RUN adduser --disabled-password --gecos '' appuser \
    && chown -R appuser:appuser /app

COPY publisher/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY publisher/simulator.py ./

RUN chown -R appuser:appuser /app
USER appuser

# ENV variable untuk URL aggregator (override via docker-compose environment)
ENV AGGREGATOR_URL=http://aggregator:8080

CMD ["python", "simulator.py", "--url", "http://aggregator:8080", "--events", "5000", "--dup-rate", "0.2"]
