FROM mirror.gcr.io/library/python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV PYTHONPATH=/app
RUN mkdir -p /app/state

EXPOSE 5300
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "5300"]
