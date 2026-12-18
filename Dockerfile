FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY . .
RUN pip install . \
    && mkdir -p /app/data \
    && if [ -f /app/custom_symbols.json ]; then cp /app/custom_symbols.json /app/data/custom_symbols.json; fi \
    && groupadd --gid 10001 lidy \
    && useradd --uid 10001 --gid 10001 --home-dir /app --no-create-home lidy \
    && chown -R lidy:lidy /app \
    && chmod -R a+rX /app /usr/local/lib/python*/site-packages/kis_us_trader /usr/local/lib/python*/site-packages/kiwoom_trader

USER 10001:10001
