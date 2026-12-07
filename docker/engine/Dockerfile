FROM public.ecr.aws/docker/library/python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple

# ATP Proxy gateway is pure Python/ZeroMQ. Install the engine's portable
# runtime dependencies without the optional native CTP/TAP libraries.
RUN pip install --no-cache-dir \
    "fastapi>=0.136.1" \
    "python-dotenv>=1.2.2" \
    "uvicorn[standard]>=0.46.0" \
    "importlib-metadata>=9.0.0" \
    "loguru>=0.7.3" \
    "pyzmq>=25.1.0" \
    "pandas>=2.3.3"

COPY run_engine.py ./
COPY src ./src

RUN mkdir -p logs output

CMD ["python", "run_engine.py", "--config", "config.ini"]
