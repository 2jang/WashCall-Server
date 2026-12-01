FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Seoul

WORKDIR /app

# 의존성을 먼저 설치해 소스만 바뀔 때는 이 단계를 다시 하지 않는다.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8000

# 워커는 1개로 고정한다. 실시간 연결 목록(WebSocket)과 타이머 동기화가 프로세스 메모리에 있어
# 워커를 늘리면 상태 변경이 일부 접속자에게만 전달된다.
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--proxy-headers", "--forwarded-allow-ips", "*"]
