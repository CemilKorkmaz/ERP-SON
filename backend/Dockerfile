FROM python:3.11.11-slim
WORKDIR /app
COPY backend/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY backend/app ./app
COPY backend/alembic ./backend/alembic
COPY alembic.ini ./alembic.ini
COPY backend/worker.py ./worker.py
COPY mqtt_protocol.py ./mqtt_protocol.py
COPY mqtt_runtime.py ./mqtt_runtime.py
ENV PYTHONUNBUFFERED=1
EXPOSE 8000
CMD ["uvicorn","app.main:app","--host","0.0.0.0","--port","8000"]
