FROM python:3.11-slim

# default-jre-headless creates /usr/lib/jvm/default-java symlink (arch-agnostic)
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jre-headless procps && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["python", "stream_to_iceberg.py"]
