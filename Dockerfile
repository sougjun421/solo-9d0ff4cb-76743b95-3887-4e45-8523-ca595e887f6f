FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install -r /app/requirements.txt

COPY app/ /app/

# APP_MODULE selects center_app or station_app; compose sets it per service.
ENV APP_MODULE=center_app \
    PORT=8000

EXPOSE 8000

# shell form so APP_MODULE expands at container start
CMD python -m ${APP_MODULE}
