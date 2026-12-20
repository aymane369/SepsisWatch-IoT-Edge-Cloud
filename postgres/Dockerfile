FROM python:3.10-slim
WORKDIR /app
RUN pip install --no-cache-dir "psycopg[binary]"
COPY charger_patients.py ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "charger_patients.py"]