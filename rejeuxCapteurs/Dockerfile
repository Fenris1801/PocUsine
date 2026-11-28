FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY simulator.py config.yaml test_client.py ./

ENV PYTHONUNBUFFERED=1 \
    DATA_DIR=/data \
    CONFIG=/app/config.yaml

# 5000 = contrôle, 5001-5005 = capteurs
EXPOSE 5000 5001 5002 5003 5004 5005
CMD ["python", "simulator.py"]
