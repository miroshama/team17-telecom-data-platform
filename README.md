# Telecom Data Platform (DE Track)

Воспроизводимый ETL/ELT-конвейер обработки синтетических телеком-данных (сетевые KPI, события оборудования, справочник инфраструктуры) с контролем качества данных и построением аналитических витрин в PostgreSQL.

## Команда и распределение ролей

| Участник | Роль в проекте | Зона ответственности |
| --- | --- | --- |
| Сергей Овсянников | TeamLead | Руководство и ведение проекта |
| Евгения Перцева | ? | ? |
| Зоя Минюшкина | ?| ? |
| Светлана Костенко | ? | ? |
| Михаил Романов | DataOps | GitFlow, CI/CD, Docker Compose, PostgreSQL, оркестрация пайплайнов, документация |
| Денис Никулин | ? | ? |

## Архитектура и слои данных

- **bronze** — сырые данные из источников (`CSV`, `JSON`);
- **quarantine** — записи, не прошедшие проверки качества, с указанием нарушенного правила;
- **silver** — очищенные, нормализованные и дедуплицированные данные;
- **gold** — аналитические и ML-ready витрины;
- **meta** — журнал запусков пайплайна (`meta.pipeline_runs`).

## Быстрый запуск (воспроизведение)

Требования: **Docker** и **Docker Compose**.

### Через Makefile

```bash
make up          # поднять PostgreSQL
make run-full    # первичная загрузка (batch)
make run-inc     # инкрементальная дозагрузка
make test        # запуск тестов
```

### Напрямую через Docker Compose (в т.ч. на Windows)

```bash
cp .env.example .env
docker compose up -d --build db
docker compose run --rm app python -m src.main --mode full
docker compose run --rm app python -m src.main --mode incremental
docker compose run --rm app pytest -v
```

Подключение к PostgreSQL с хоста (например, через DBeaver): `localhost:5439`, БД `telecom_db`, логин/пароль из `.env`.

## Используемые технологии и лицензии

| Инструмент | Назначение | Лицензия |
| --- | --- | --- |
| Python 3.11 | Язык разработки ETL и оркестратора | PSF License |
| PostgreSQL 16 | Хранилище слоёв данных и витрин | PostgreSQL License |
| Docker / Docker Compose | Контейнеризация и воспроизводимость | Apache-2.0 |
| pandas | Обработка табличных данных | BSD-3-Clause |
| SQLAlchemy | Работа с БД | MIT |
| psycopg2-binary | Драйвер PostgreSQL | LGPL-3.0 |
| pydantic | Валидация данных | MIT |
| pytest | Тестирование | MIT |
| ruff | Линтер кода | MIT |
