#!/bin/sh
set -e

export BACKEND_HOST="${BACKEND_HOST:-backend}"

envsubst '${BACKEND_HOST}' \
  < /etc/nginx/conf.d/default.conf \
  > /tmp/nginx.conf

cat /tmp/nginx.conf > /etc/nginx/conf.d/default.conf

exec "$@"
