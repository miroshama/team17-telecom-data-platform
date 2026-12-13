"""Общие проверки структуры файлов до загрузки в Bronze."""

import csv
from collections.abc import Iterable, Iterator
from pathlib import Path


class MissingColumns(ValueError):
    """В источнике отсутствуют обязательные столбцы."""


def require_columns(path: Path, actual: Iterable[str], required: Iterable[str]) -> None:
    missing = set(required).difference(actual)
    if missing:
        raise MissingColumns(f"{path.name} — отсутствуют поля {', '.join(sorted(missing))}")


def csv_rows(path: Path, columns: tuple[str, ...], *, exact: bool = False) -> Iterator[dict[str, str]]:
    """Отличаем пустые значения в строке от неправильного числа полей."""
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source, strict=True)
        header = reader.fieldnames
        if not header or not any(name.strip() for name in header):
            raise EOFError(f"{path.name} — пустой файл")
        require_columns(path, header, columns)
        if len(set(header)) != len(header):
            raise ValueError(f"{path.name} — повторяющиеся заголовки")
        if exact and tuple(header) != columns:
            raise ValueError(f"{path.name} — состав или порядок столбцов отличается от ожидаемого")
        for row in reader:
            if None in row or None in row.values():
                raise ValueError(f"{path.name}, строка {reader.line_num} — неверное число полей")
            yield row
