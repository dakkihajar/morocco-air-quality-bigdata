FROM apache/spark:4.2.0-python3

USER root

COPY requirements.txt /tmp/requirements.txt

RUN python3 -m pip install \
    --no-cache-dir \
    -r /tmp/requirements.txt

USER 185
