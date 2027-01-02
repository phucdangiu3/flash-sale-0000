FROM python:3.12-slim-bookworm
RUN pip install --no-cache-dir 'psycopg[binary]==3.3.11' 'confluent-kafka==2.12.2'
COPY exporter.py /app/exporter.py
USER 65534:65534
CMD ["python", "-Bu", "/app/exporter.py"]
