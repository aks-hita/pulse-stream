FROM python:3.11-slim

WORKDIR /app
COPY producer/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY common /app/common
COPY producer /app/producer

ENV PYTHONPATH=/app
CMD ["python", "-u", "producer/main.py"]
