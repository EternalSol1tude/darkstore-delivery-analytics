# Драйвер ClickHouse для Metabase

Metabase из коробки НЕ умеет ClickHouse — нужен community-драйвер.

Скачай jar и положи рядом с этим файлом (в `metabase/plugins/`):

```bash
curl -L -o metabase/plugins/clickhouse.metabase-driver.jar \
  https://github.com/ClickHouse/metabase-clickhouse-driver/releases/latest/download/clickhouse.metabase-driver.jar
```

После этого пересоздай контейнер Metabase:

```bash
docker compose up -d --force-recreate metabase
```

Подключение в Metabase (Admin → Databases → Add):
- Тип: **ClickHouse**
- Host: `clickhouse`, Port: `8123`
- Database: `analytics`
- User: `default`, без пароля
