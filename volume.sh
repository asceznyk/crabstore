#!/bin/bash -e

VOLUME=${1:?Usage: $0 <volume_directory> [port]}
PORT=${2:-3001}

export VOLUME
export TYPE=volume
export PORT

mkdir -p "$VOLUME"
chmod 777 "$VOLUME"

CONF=$(mktemp)

cat > "$CONF" <<EOF
daemon off;
worker_processes auto;
pcre_jit on;

error_log /dev/stderr;
pid $VOLUME/nginx.pid;

events {
  worker_connections 4096;
}

http {
  sendfile on;
  sendfile_max_chunk 1024k;
  tcp_nopush on;
  tcp_nodelay on;
  open_file_cache off;
  types_hash_max_size 2048;
  server_tokens off;
  default_type application/octet-stream;
  error_log /dev/stderr error;
  server {
    listen $PORT default_server backlog=4096;
    client_body_buffer_size 256k;
    location / {
      root $VOLUME;
      disable_symlinks off;
      client_body_temp_path /tmp/nginx_body_temp;
      client_max_body_size 0;
      dav_methods PUT DELETE;
      dav_access group:rw all:r;
      create_full_put_path on;
      autoindex on;
      autoindex_format json;
    }
  }
}
EOF

echo "Starting nginx on port $PORT"
nginx -c "$CONF" -p "$VOLUME/tmp"

