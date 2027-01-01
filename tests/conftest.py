"""pytest 公共环境：默认不在测试进程加载真实本地模型。

Docker 镜像内置 fastembed 与 /app/models；每个 TestClient 的 lifespan 都会
加载嵌入 + 重排模型。CI 容器测试在同一 pytest 进程里跑上千个用例，累积的
模型实例会把容器 OOM（进程被 SIGKILL）。开发环境 CI 未安装 fastembed，
模型加载本来就会失败降级，因此这里把默认缓存指向不存在的目录，保持与
[dev] CI 相同的“模型不可用 → keyword 回退”语义。

需要真实模型权重的测试应自行构造 ModelManifest/缓存路径或注入 fake runtime，
不要依赖运行器宿主环境里恰好存在的 /app/models。
"""

import os

# 镜像 Dockerfile 固定 ENV LOCAL_MODEL_CACHE=/app/models，setdefault 无法覆盖；
# 仅当为空或仍是镜像默认值 /app/models 时改为不存在的路径，
# 显式传入其他缓存目录（真实模型验收）时保留。
if os.environ.get("LOCAL_MODEL_CACHE", "") in ("", "/app/models"):
    os.environ["LOCAL_MODEL_CACHE"] = "/nonexistent/news-insight-test-models"
