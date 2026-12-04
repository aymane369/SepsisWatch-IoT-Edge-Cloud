FROM python:3.10-slim
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka
COPY pont.py ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "pont.py"]