FROM python:3.10-slim
WORKDIR /app
RUN pip install --no-cache-dir fastapi uvicorn
COPY labo.py ./
ENV PYTHONUNBUFFERED=1
CMD ["uvicorn", "labo:app", "--host", "0.0.0.0", "--port", "8000"]