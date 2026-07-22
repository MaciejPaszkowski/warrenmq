FROM python:3.13-slim AS common
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN groupadd --gid 10001 app && useradd --uid 10001 --gid app --no-create-home app \
    && mkdir /data && chown app:app /data
COPY --chown=app:app . .
ENV PYTHONUNBUFFERED=1
USER app
CMD ["gunicorn", "--bind=0.0.0.0:8000", "--workers=1", "--threads=4", "web:app"]

FROM common AS qualification
ENV WARRENMQ_QUALIFICATION=1

FROM common AS production
USER root
RUN rm /app/qualification_tasks.py
USER app
