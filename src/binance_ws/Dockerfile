FROM python:3.11-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

# System deps for aiokafka (librdkafka via wheels usually ok; keep minimal)
RUN pip install --no-cache-dir --upgrade pip

# Copy minimal project files (install as editable later if you package)
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY src /app/src
ENV PYTHONPATH=/app

CMD ["python", "src/binance_ws/app.py"]
