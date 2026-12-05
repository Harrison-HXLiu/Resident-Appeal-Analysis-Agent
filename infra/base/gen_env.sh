cp .env.example .env && chmod 600 .env

sed -i \
  -e "s|^POSTGRES_PASSWORD=.*|POSTGRES_PASSWORD=$(openssl rand -hex 24)|" \
  -e "s|^POSTGRES_APP_PASSWORD=.*|POSTGRES_APP_PASSWORD=$(openssl rand -hex 24)|" \
  -e "s|^MINIO_ROOT_PASSWORD=.*|MINIO_ROOT_PASSWORD=$(openssl rand -hex 24)|" \
  -e "s|^MINIO_APP_SECRET_KEY=.*|MINIO_APP_SECRET_KEY=$(openssl rand -hex 24)|" \
  .env