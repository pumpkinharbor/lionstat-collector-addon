ARG BUILD_FROM=ghcr.io/home-assistant/amd64-base-python:3.12-alpine3.20
FROM ${BUILD_FROM}

# The collector uses only the Python 3 standard library; jq reads /data/options.json.
RUN apk add --no-cache bash jq python3

COPY ha-collector.py /app/ha-collector.py
COPY run.sh /run.sh
RUN chmod 0755 /run.sh /app/ha-collector.py

WORKDIR /app
CMD ["/run.sh"]
