FROM python:3.15-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt && \
    useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin bridge

COPY bridge ./bridge
USER bridge

# Health and status: GET / returns aggregate health (or per-user details with Bearer token)
EXPOSE 8080
CMD ["python", "-m", "bridge.main"]
