FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ .
# 패킷 추적 로그는 compose 에서 ./logs 를 /app/logs 에 붙인다
CMD ["python", "-u", "main.py"]
