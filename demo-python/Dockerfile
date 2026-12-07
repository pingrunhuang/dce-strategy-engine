FROM --platform=linux/amd64 python:3.10-slim

# Set working directory
WORKDIR /workspace

# Install system dependencies
# CTP requires specific locales for Chinese characters and sometimes libnsl
RUN apt-get update && apt-get install -y \
    build-essential \
    locales \
    libnsl2 \
    && rm -rf /var/lib/apt/lists/*

# Generate zh_CN.GB18030 locale (Mandatory for CTP)
RUN sed -i -e 's/# zh_CN.GB18030 GB18030/zh_CN.GB18030 GB18030/' /etc/locale.gen && \
    locale-gen

ENV LANG=zh_CN.GB18030
ENV LC_ALL=zh_CN.GB18030

# Install openctp-ctp
RUN pip install --no-cache-dir openctp-ctp

# Set environment variables
ENV PYTHONUNBUFFERED=1

# Keep the container running
CMD ["tail", "-f", "/dev/null"]
