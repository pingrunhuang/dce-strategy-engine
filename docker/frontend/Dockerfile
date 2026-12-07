FROM nginx:alpine

COPY docker/frontend/nginx-main.conf /etc/nginx/nginx.conf
COPY docker/frontend/nginx.conf /etc/nginx/conf.d/default.conf
COPY docker/frontend/nginx-entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

COPY src/app/static /usr/share/nginx/html/

ENTRYPOINT ["/entrypoint.sh"]
CMD ["nginx", "-g", "daemon off;"]
