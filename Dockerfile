FROM python:3.12-slim

# Фиксированные UID/GID 1000, чтобы не было PermissionError на Linux-серверах
RUN groupadd -g 1000 momento && useradd -u 1000 -g 1000 -m -d /app -s /sbin/nologin momento
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config.json catalog.json bot.py db.py ./
COPY docs/ ./docs/
COPY scripts/ ./scripts/

RUN mkdir -p /app/data /app/backups && chown -R 1000:1000 /app
USER momento

EXPOSE 8080
CMD ["python", "bot.py"]
