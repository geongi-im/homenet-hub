FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ .
# compose 에서는 ./app 을 /app 에 바인드 마운트해서 위 복사본 대신 쓴다. 로그는 ./data/logs -> /logs
CMD ["python", "-u", "main.py"]
