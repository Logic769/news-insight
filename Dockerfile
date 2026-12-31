# 分析服务镜像：只跑 news-insight，不碰爬虫进程，也不共享 SQLite 文件
# 基础镜像按 digest 固定（python:3.12-slim 多架构索引 digest；linux/amd64 manifest
# sha256:1148dbb014615300fa7e713b2f94f550c0d1c69780c0805f84f093ceee34dd0b）。
# 升级前先审阅上游变更，再同步更新本行 digest（CI 会检查 FROM 必须带 @sha256）。
FROM python:3.12-slim@sha256:aa943ce411423c7582288f18707ff66eddcbaeb510502d747a72aeb34f30d159

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DATA_DIR=/app/data

WORKDIR /app

# 模型下载源：国内构建走 hf-mirror（build-arg 可覆盖）
ARG HF_ENDPOINT=https://hf-mirror.com
ARG LOCAL_EMBED_REVISION=""
ARG LOCAL_RERANK_REVISION=""
ARG LOCAL_EMBED_SHA256=""
ARG LOCAL_RERANK_SHA256=""
ENV LOCAL_EMBED_REVISION=${LOCAL_EMBED_REVISION} \
    LOCAL_RERANK_REVISION=${LOCAL_RERANK_REVISION} \
    LOCAL_EMBED_SHA256=${LOCAL_EMBED_SHA256} \
    LOCAL_RERANK_SHA256=${LOCAL_RERANK_SHA256}
ENV LOCAL_MODEL_CACHE=/app/models

# 运行依赖锁定：requirements.lock 由 uv pip compile 生成（Python 3.12，含全部
# 传递依赖与 --hash=sha256）。--require-hashes 强制每个包版本与哈希都匹配锁定值，
# 任一漂移或索引返回非预期制品都会让构建失败。项目源码直接从 WORKDIR 导入，
# 不再 pip install .，避免引入未锁定的构建后端。
COPY requirements.lock ./
RUN pip install --no-cache-dir --require-hashes -r requirements.lock

COPY pyproject.toml README.md ./
COPY app ./app
# 语义检索的 fastembed + onnxruntime 只在镜像里装；模型权重烘进镜像（/app/models），
# 运行时完全离线，不需要外网，也不需要宿主机 Python。
# 受信清单在下载前放入缓存目录：download-models 发现完整清单后不会覆盖它，下载完
# 逐文件校验 size + sha256；随后 verify-models 再显式校验一次（失败即构建失败）。
COPY MODEL_MANIFEST.json /app/models/MODEL_MANIFEST.json
RUN HF_ENDPOINT="${HF_ENDPOINT}" python -m app download-models \
 && python -m app verify-models

COPY fixtures ./fixtures
RUN useradd --create-home --uid 10001 insight \
 && chmod -R a+rX /app/models \
 && mkdir -p /app/data \
 && chown -R insight:insight /app/data
USER insight

EXPOSE 8020

HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD python -c "import urllib.request,sys;sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8020/health',timeout=3).status==200 else 1)"

# 读接口是 CPU/IO 混合型，多 worker 才能把并发 p95 压到 3 秒内；
# 分析批次本身由跨进程文件锁保护，多个 worker 不会重复跑 analyze。
CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port 8020 --workers ${INSIGHT_API_WORKERS:-1}"]
