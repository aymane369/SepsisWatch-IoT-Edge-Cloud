FROM python:3.10-slim
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka "psycopg[binary]" requests
COPY pont.py ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "pont.py"]