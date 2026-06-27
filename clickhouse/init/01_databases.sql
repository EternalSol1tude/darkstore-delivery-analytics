-- Базы DWH:
--   raw       — сырьё как есть (append-only, точка восстановления для реплея)
--   analytics — слои staging/core/marts, которые строит dbt
CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS analytics;
