# ===== Stage 1: Build Vue frontend =====
FROM node:22-slim AS frontend-builder

WORKDIR /build

# Copy dependency manifests first for layer caching
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci

# Copy source and build
COPY frontend/ .
RUN npm run build

# ===== Stage 2: Install Python dependencies =====
# 独立阶段安装依赖，运行时镜像不携带 pip
FROM python:3.11-slim AS python-builder

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --default-timeout=120 --retries=10 \
        --prefix=/install -r /tmp/requirements.txt

# ===== Stage 3: Python runtime =====
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# 只拷贝依赖，并移除 pip（运行时用不到）
COPY --from=python-builder /install/lib/python3.11/site-packages \
     /usr/local/lib/python3.11/site-packages
RUN rm -rf /usr/local/lib/python3.11/site-packages/pip \
           /usr/local/lib/python3.11/site-packages/pip-*.dist-info \
           /usr/local/bin/pip /usr/local/bin/pip3 /usr/local/bin/pip3.11

# Copy backend code (entry + app package)
COPY main.py /app/main.py
COPY app /app/app

# Copy static assets from repo (set.png, etc.)
COPY static /app/static

# Copy built frontend from builder stage
COPY --from=frontend-builder /static/dist /app/static/dist

# 默认以 root 启动以兼容已有部署；设置 PUID / PGID 后 main.py 会整理权限并切换到该用户
EXPOSE 2617

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:2617/health', timeout=4)"]

CMD ["python", "main.py"]
