FROM python:3.12-slim

WORKDIR /app

# Use PyPI mirror for China
ENV PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple

# Install dependencies
COPY pyproject.toml uv.lock ./
RUN pip install --no-cache-dir 'uvicorn[standard]' fastapi

# Copy application code
COPY src/ src/

EXPOSE 8000

CMD ["uvicorn", "src.app.web_server:app", "--host", "0.0.0.0", "--port", "8000"]
