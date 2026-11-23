FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    AWS_EC2_METADATA_DISABLED=true \
    AWS_STS_REGIONAL_ENDPOINTS=regional

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY main.py .

# 컨테이너 실행에는 루트 권한이 필요하지 않음
USER 10001:10001
EXPOSE 8080
CMD ["python", "main.py"]
