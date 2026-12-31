# news-insight 运行依赖许可证清单（linux/amd64 镜像）

- 生成时间（UTC）：2026-12-31T18:31:08Z
- 依赖来源：E:/news-insight/requirements.lock（SHA-256 db2595899915655fe9f834a6db20986b6210610a39cdd48718f40c5ba2487b31）；对应镜像目标平台 linux/amd64、CPython 3.12。
- SBOM：docs/supply-chain/insight-sbom.cdx.json（同文件副本 E:/news/docs/implementation-reports/wp10-insight-sbom.cdx.json）。
- 包数量：45（requirements.lock 共 48 个包，win32/emscripten 专属的 3 个包不进入 linux 镜像）。
- 许可证来源：PyPI JSON info.license_expression（优先）→ info.license → Trove classifier；py-rust-stemmers 在 PyPI 无许可证字段，改取其 wheel 内 dist-info/licenses/LICENSE（MIT）。
- 这是元数据证据清单，不是法律意见；上游 LICENSE/NOTICE 原文未随镜像分发（构建期只装 wheel），发布前需法务复核。

## 许可证分布

| 许可证表达式 | 包数 |
| --- | ---: |
| Apache-2.0 | 7 |
| Apache-2.0 OR BSD-2-Clause | 1 |
| BSD-3-Clause | 11 |
| BSD-3-Clause AND 0BSD AND MIT AND CC0-1.0 | 1 |
| BSD-3-Clause AND MIT | 1 |
| MIT | 20 |
| MIT-CMU | 1 |
| MPL-2.0 | 1 |
| MPL-2.0 AND MIT | 1 |
| PSF-2.0 | 1 |

## 逐包清单

| 包 | 版本 | 许可证 | 来源 | 制品 SHA-256（前 16 位） |
| --- | --- | --- | --- | --- |
| annotated-doc | 0.0.7 | MIT | pypi:license_expression | 6bc31bbbec6dfaae |
| annotated-types | 0.9.0 | MIT | pypi:license_expression | aaec44242fa1ca64 |
| anyio | 4.17.0 | MIT | pypi:license_expression | 211f4001d0faeb9c |
| certifi | 2026.11.20 | MPL-2.0 | pypi:license | 7422df25243767b9 |
| charset-normalizer | 3.5.3 | MIT | pypi:license | e5e4785d8a0adead |
| click | 8.5.1 | BSD-3-Clause | pypi:license_expression | 8bb5376d20069503 |
| fastapi | 0.170.9 | MIT | pypi:license_expression | b2bf329442b4689c |
| fastembed | 0.10.0 | Apache-2.0 | pypi:license_expression | 441aac5bd639e9d2 |
| filelock | 4.7.0 | MIT | pypi:license_expression | 4683ff145006a0a5 |
| flatbuffers | 26.12.11 | Apache-2.0 | pypi:license | d66fbef33012bcb8 |
| fsspec | 2026.9.0 | BSD-3-Clause | pypi:license_expression | 8dd6e646e99ea382 |
| h11 | 0.16.0 | MIT | pypi:license | 63cf8bbe7522de3b |
| hf-xet | 1.8.2 | Apache-2.0 | pypi:license_expression | 37ca99065226ae17 |
| httpcore | 1.0.9 | BSD-3-Clause | pypi:license_expression | 2d400746a40668fc |
| httpcore2 | 2.18.4 | BSD-3-Clause | pypi:license_expression | e9f94085143ae194 |
| httptools | 0.9.0 | MIT | pypi:license_expression | 3e3201fe4d46e0d1 |
| httpx | 0.29.0 | BSD-3-Clause | pypi:license_expression | 6734dcf742ced6e8 |
| httpx2 | 2.18.4 | BSD-3-Clause AND MIT | pypi:license_expression | 4927c24567c854a0 |
| huggingface-hub | 2.9.0 | Apache-2.0 | pypi:license | ef7a99c29ce9320f |
| idna | 3.22 | BSD-3-Clause | pypi:license_expression | 31a31af1332d7100 |
| loguru | 0.8.0 | MIT | pypi:classifier | e0fba09d6f76ba2d |
| mmh3 | 5.3.2 | MIT | pypi:classifier | feda757639269f27 |
| numpy | 2.6.0 | BSD-3-Clause AND 0BSD AND MIT AND CC0-1.0 | pypi:license_expression | 9c1737987e8ec612 |
| onnxruntime | 1.32.0 | MIT | pypi:license | 99e1074c4b2197ac |
| opentelemetry-api | 1.46.2 | Apache-2.0 | pypi:license_expression | fabde235081afc2c |
| packaging | 26.4 | Apache-2.0 OR BSD-2-Clause | pypi:license_expression | 81383611a09c1bc0 |
| pillow | 13.0.0 | MIT-CMU | pypi:license_expression | 42d63be3af4f9b95 |
| protobuf | 7.37.1 | BSD-3-Clause | pypi:license | bd78ca54d30a0569 |
| py-rust-stemmers | 0.1.8 | MIT | wheel:dist-info/licenses/LICENSE | fa42f5f8feb694aa |
| pydantic | 2.14.4 | MIT | pypi:license_expression | 653a2ad9f6d88585 |
| pydantic-core | 2.50.5 | MIT | pypi:license_expression | 470bbc2495367f60 |
| python-dotenv | 1.2.5 | BSD-3-Clause | pypi:license_expression | 073c49d7fb901a48 |
| pyyaml | 6.0.5 | MIT | pypi:license | 16aa9de7f6e3f719 |
| requests | 2.34.2 | Apache-2.0 | pypi:license | 2a0d60c172f83ac6 |
| starlette | 1.11.2 | BSD-3-Clause | pypi:license_expression | 90b90d0111f9dee1 |
| tokenizers | 0.23.3 | Apache-2.0 | pypi:classifier | 376851d22bcf9d65 |
| tqdm | 4.70.2 | MPL-2.0 AND MIT | pypi:license | 5420da0446299e28 |
| truststore | 0.10.5 | MIT | pypi:license_expression | 9aaaedaefaf06d8b |
| typing-extensions | 4.16.0 | PSF-2.0 | pypi:license_expression | 481caa481374e813 |
| typing-inspection | 0.4.5 | MIT | pypi:license_expression | bc210535442b39e1 |
| urllib3 | 2.8.1 | MIT | pypi:license_expression | 12e17a1ecf5a4b92 |
| uvicorn | 0.58.0 | BSD-3-Clause | pypi:license_expression | 438461e63406d4d7 |
| uvloop | 0.24.0 | MIT | pypi:license | d4b46b9b381bdab5 |
| watchfiles | 1.3.0 | MIT | pypi:license | b5768b49e426fd5b |
| websockets | 17.4 | BSD-3-Clause | pypi:license_expression | 9ae1429ee9e52b13 |

## 需关注项

- compound / copyleft：certifi、tqdm（MPL-2.0）、httpx2（BSD-3-Clause AND MIT）、numpy（BSD-3-Clause AND 0BSD AND MIT AND CC0-1.0）、packaging（Apache-2.0 OR BSD-2-Clause）为复合表达式；MPL-2.0 为文件级 copyleft，分发未修改的 wheel 时保留许可证/来源声明即可，修改其文件需履行源码披露。
- 自定义许可：pillow 为 MIT-CMU；typing-extensions 为 PSF-2.0。
- UNKNOWN：无（py-rust-stemmers 已由 wheel 内嵌 LICENSE 确认 MIT）。
- 未评估部署环境中额外安装的 dev/test 依赖（pytest/ruff/mypy）与系统层 Debian 包许可证；仅覆盖镜像运行依赖锁文件。
