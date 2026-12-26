FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY producer/requirements.txt /app/requirements.txt

RUN python -m pip install \
    --no-cache-dir \
    -r /app/requirements.txt

COPY producer/live_producer.py /app/live_producer.py
COPY producer/replay_producer.py /app/replay_producer.py
COPY config/cities.csv /app/config/cities.csv

CMD ["python", "live_producer.py", "--once"]
