# Telecom Data Platform (DE Track)

Воспроизводимый ETL/ELT-конвейер обработки синтетических телеком-данных (сетевые KPI, события оборудования, справочник инфраструктуры) с контролем качества данных и построением аналитических витрин в PostgreSQL.

## Команда и распределение ролей

| Участник | Роль в проекте | Зона ответственности |
| --- | --- | --- |
| Сергей Овсянников | TeamLead | Руководство и ведение проекта, ингест данных в бронозовый слой, транспорт по слоям, SQL скрипты |
| Евгения Перцева | QA | встроенные проверки качества данных, логирование ошибок |
| Зоя Минюшкина | ?| схемы данных, проектирование витрин и синтетических источников |
| Светлана Костенко | ? | визуализации витрин, описание графиков|
| Михаил Романов | DataOps | GitFlow, CI/CD, Docker Compose, PostgreSQL, оркестрация пайплайнов, документация |
| Денис Никулин | ? | генерация и получение данных, подготовка источников,  документация проекта |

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

## Подготовка источников S2–S4

- **S2, погода.** Пайплайн читает `weather_hourly.csv` из `DATA_DIR` или использует выгрузку из `data/sample`. При первом прогоне создаётся `bronze.weather_hourly`. Повторный запуск обновляет строки по ключу `(location, timestamp)`. В файле 744 часа января 2025 года по Москве. Время хранится в MSK, давление приведено к уровню моря (hPa), `weather_code` содержит числовой код Meteostat.
- **S3, сессии, и S4, биллинг.** Генератор записывает `subscriber_sessions.json` (4 000 записей) и `billing.csv` (3 000 записей) в `DATA_DIR`. Оба источника используют общий набор абонентов за январь–март 2025 года. В сессиях предусмотрены 8 повторов, в счетах 6, и в каждом файле по 5 записей на каждый сценарий ошибки из `src/generate_sources.py`. Файлы в `data/raw` создаются локально.

```bash
docker compose run --rm --no-deps app python -m src.generate_sources --seed 42
docker compose run --rm --no-deps app python -m src.weather
```

Вторая команда обновляет локальную копию погоды через архивную выгрузку. Обычный прогон использует сохранённый CSV.

Источник погоды — [Meteostat, станция Москва-ВДНХ № 27612](https://meteostat.net/en/station/27612) и [Deutscher Wetterdienst](https://www.dwd.de/) (POI, MOSMIX), лицензия [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Из архива выбран январь, время переведено из UTC в MSK, поля переименованы по ТЗ. [Описание кодов погоды Meteostat](https://meteostat.net/docs/formats).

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
