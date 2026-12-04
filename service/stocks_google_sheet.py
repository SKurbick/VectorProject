"""Единый снимок старых/WMS остатков и готовые значения для MAIN."""

from __future__ import annotations

import asyncio
import math
from time import perf_counter
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from loguru import logger

from service.wms_stocks_google_sheet import PROJECT_ROOT, merge_stock_rows, _column_label

LEGACY_HEADERS = (
    "wild", "Физ остаток\n(сервис)", "Свободный остаток\n(сервис)",
    "Резерв ФБС\n(сервис)", "Резерв ФБО\n(сервис)",
)
MAIN_HEADERS = (
    "Физ остаток\n(сервис)1", "Свободный остаток\n(сервис)1",
    "Резерв ФБС\n(сервис)1", "Резерв ФБО\n(сервис)1",
)
WMS_FIELDS = (
    "PUSHKINO-ПРИЁМКА", "PUSHKINO-ФБС", "PUSHKINO-ХРАНЕНИЕ-ТЕСТ",
    "Резервы СЗ", "PUSHKINO-ФБО",
)


def _key(value: Any) -> str:
    # Как XLOOKUP/COUNTIFS: регистр не важен, пробелы не удаляются.
    return "" if value is None else str(value).casefold()


def _cell(row: list[Any], index: int) -> Any:
    return row[index] if len(row) > index else ""


def _quantity(value: Any) -> int | float:
    if value in (None, ""):
        return 0
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"Некорректное количество: {value!r}")
    return value


def _indices(headers, required):
    result = []
    for name in required:
        matches = [i for i, header in enumerate(headers) if header == name]
        if len(matches) != 1:
            raise ValueError(f"Ожидается один заголовок {name!r}, найдено {len(matches)}")
        result.append(matches[0])
    return result


def main_columns(headers):
    wild_col = _indices(headers, ["wild"])[0]
    columns = _indices(headers, MAIN_HEADERS)
    if columns != list(range(columns[0], columns[0] + 4)):
        raise ValueError("Четыре колонки остатков MAIN должны идти подряд в установленном порядке")
    return wild_col, columns


def _first_rows(rows):
    result = {}
    for row in rows:
        if row and _key(row[0]):
            # XLOOKUP использует первое совпадение.
            result.setdefault(_key(row[0]), row)
    return result


def merge_legacy_rows(existing_rows, collected):
    """Как старая вставка: обновить найденные, сохранить отсутствующие, добавить новые."""
    incoming = {}
    for wild, fields in collected.items():
        if not _key(wild):
            raise ValueError("Пустой wild в ответе старого сервиса")
        row = [wild, *(_quantity(fields[h]) for h in LEGACY_HEADERS[1:])]
        if _key(wild) in incoming:
            raise ValueError(f"Повторяющийся wild в ответе старого сервиса: {wild}")
        incoming[_key(wild)] = row
    result, seen = [], set()
    for row in existing_rows:
        if not row or not _key(row[0]):
            raise ValueError("Разрыв внутри списка wild старых остатков")
        key = _key(row[0])
        seen.add(key)
        source = incoming.get(key)
        result.append([row[0], *(source[1:] if source else [_cell(row, i) for i in range(1, 5)])])
    result.extend(row for key, row in incoming.items() if key not in seen)
    return result


def build_main_updates(headers, wild_rows, wms_matrix, legacy_rows, selection_rows):
    """Рассчитать числа; строки без источника оставить вне диапазонов записи."""
    _, columns = main_columns(headers)
    wms_columns = _indices(wms_matrix[0], WMS_FIELDS)
    wms = _first_rows(wms_matrix[1:])
    legacy = _first_rows(legacy_rows)
    counts = Counter(_key(row[0]) for row in selection_rows if row and _key(row[0]))
    stats = {"wms_rows": 0, "legacy_rows": 0, "missing_rows": 0, "blank_rows": 0}
    updates = []
    run_start, run_values = None, []
    start_col, end_col = _column_label(columns[0] + 1), _column_label(columns[-1] + 1)

    def finish_run():
        nonlocal run_start, run_values
        if run_values:
            updates.append({"range": f"{start_col}{run_start}:{end_col}{run_start + len(run_values) - 1}",
                            "values": run_values})
        run_start, run_values = None, []

    for row_number, row in enumerate(wild_rows, 2):
        key = _key(row[0]) if row else ""
        if not key:
            stats["blank_rows"] += 1
            finish_run()
            continue
        if counts[key] == 1 and key in wms:
            values = [_quantity(_cell(wms[key], col)) for col in wms_columns]
            reception, fbs_zone, storage, fbs, fbo = values
            physical = reception + fbs_zone + storage
            stats["wms_rows"] += 1
        elif key in legacy:
            source = legacy[key]
            physical, fbs, fbo = (_quantity(_cell(source, col)) for col in (1, 3, 4))
            stats["legacy_rows"] += 1
        else:
            stats["missing_rows"] += 1
            finish_run()
            continue
        if run_start is None:
            run_start = row_number
        run_values.append([physical, physical - fbs - fbo, fbs, fbo])
    finish_run()
    return updates, stats


@dataclass
class SourcePlan:
    sheet: Any
    rows: list
    column_count: int

    def publish(self):
        needed = len(self.rows) + 1
        if self.sheet.row_count < needed:
            self.sheet.resize(rows=needed, cols=self.sheet.col_count)
        if self.rows:
            self.sheet.update(values=self.rows,
                              range_name=f"A2:{_column_label(self.column_count)}{needed}",
                              value_input_option="RAW")


def _trim_rows(rows):
    rows = list(rows)
    while rows and not any(rows[-1]):
        rows.pop()
    return rows


def build_db_updates(headers, article_rows, db_data):
    """Подготовить только известные ячейки БД; отсутствующие записи не трогать."""
    updates = []
    matched_rows = set()
    target_headers = set().union(*(fields.keys() for fields in db_data.values()))
    for col, header in enumerate(headers, 1):
        if header == "ФБО" or header not in target_headers:
            continue
        label = _column_label(col)
        start, values = None, []

        def finish():
            nonlocal start, values
            if values:
                updates.append({"range": f"{label}{start}:{label}{start + len(values) - 1}",
                                "values": values})
            start, values = None, []

        for row_number, row in enumerate(article_rows, 2):
            article = str(row[0]) if row else ""
            fields = db_data.get(article, {})
            if header not in fields:
                finish()
                continue
            if start is None:
                start = row_number
            value = fields[header]
            values.append(["" if value is None else value])
            matched_rows.add(row_number)
        finish()
    return updates, len(matched_rows)


def _prepare_service_plans(*, wms_snapshot, legacy_data, spreadsheet, wms_destinations,
                           book, headers, wild_rows):
    """Сервисные расчёты и планы исходных листов без записи."""
    _, _, matrix = wms_snapshot
    _indices(matrix[0], WMS_FIELDS)
    main_book = book(spreadsheet)
    old = main_book.worksheet("остатки старой версии")
    old_values = old.get("A1:E", value_render_option="UNFORMATTED_VALUE")
    if not old_values or list(old_values[0]) != list(LEGACY_HEADERS):
        raise ValueError("Изменилась структура листа старых остатков")
    legacy_rows = merge_legacy_rows(_trim_rows(old_values[1:]), legacy_data)
    old_plan = SourcePlan(old, legacy_rows, 5)
    wms_plans = []
    unit_rows, selection, unit_sheet = None, None, None
    destinations = list(dict.fromkeys([*wms_destinations, (spreadsheet, "WMS остатки")]))
    for title, worksheet in destinations:
        sheet = book(title).worksheet(worksheet)
        last_col = _column_label(len(matrix[0]))
        current = sheet.get(f"A1:{last_col}", value_render_option="UNFORMATTED_VALUE")
        if not current or current[0] != matrix[0]:
            raise ValueError(f"Изменились зоны/заголовки WMS: {title!r}/{worksheet!r}")
        rows, _ = merge_stock_rows(_trim_rows(current[1:]), matrix)
        wms_plans.append(SourcePlan(sheet, rows, len(matrix[0])))
        if (title, worksheet) == (spreadsheet, "WMS остатки"):
            # N не переписываем и не используем: считаем вхождения непосредственно по O.
            if len(matrix[0]) >= 14:
                raise ValueError("Служебные зоны WMS пересекаются с пользовательскими N/O")
            unit_rows, unit_sheet = rows, sheet
            selection = sheet.get("O2:O", value_render_option="UNFORMATTED_VALUE")
    updates, stats = build_main_updates(headers, wild_rows, [matrix[0], *unit_rows], legacy_rows, selection)
    plans = [(spreadsheet, "остатки старой версии", old_plan)]
    plans.extend((title, worksheet, plan) for (title, worksheet), plan in zip(destinations, wms_plans))
    return updates, stats, plans, unit_sheet, selection


def publish_collected_stocks(*, wms_snapshot, legacy_data, spreadsheet, main_worksheet,
                             credentials, wms_destinations, dry_run=False, client=None,
                             db_data=None):
    """Подготовить независимые блоки и записать их одним batch_update MAIN."""
    if client is None:
        import gspread
        path = Path(credentials)
        if not path.is_absolute():
            path = PROJECT_ROOT / path
        client = gspread.service_account(filename=str(path))
    books = {}

    def book(title):
        if title not in books:
            books[title] = client.open(title)
        return books[title]

    main = book(spreadsheet).worksheet(main_worksheet)
    headers = main.row_values(1)
    wild_col = _indices(headers, ["wild"])[0]
    wild_label = _column_label(wild_col + 1)
    wild_range = f"{wild_label}2:{wild_label}"
    wild_rows = main.get(wild_range, value_render_option="UNFORMATTED_VALUE")
    updates, plans = [], []
    unit_sheet, selection = None, None
    stats = dict(wms_rows=0, legacy_rows=0, missing_rows=0, blank_rows=0,
                 db_rows=0, service_updated=False, db_updated=False)
    article_range, article_rows = None, None
    if db_data is not None:
        article_cols = [i for i, h in enumerate(headers) if h.strip().casefold() == "артикул"]
        if len(article_cols) != 1:
            raise ValueError("Ожидается одна колонка Артикул: запись MAIN отменена")
        label = _column_label(article_cols[0] + 1)
        article_range = f"{label}2:{label}"
        article_rows = main.get(article_range, value_render_option="FORMATTED_VALUE")
        try:
            db_updates, stats["db_rows"] = build_db_updates(headers, article_rows, db_data)
            stats["db_updated"] = True
        except Exception:
            logger.exception("Данные БД не подготовлены; обновляем только сервисные остатки")
            db_updates, db_data = [], None
    else:
        db_updates = []
    if wms_snapshot is not None and legacy_data is not None:
        try:
            updates, service_stats, plans, unit_sheet, selection = _prepare_service_plans(
                wms_snapshot=wms_snapshot, legacy_data=legacy_data, spreadsheet=spreadsheet,
                wms_destinations=wms_destinations, book=book, headers=headers, wild_rows=wild_rows)
            stats.update(service_stats)
            stats["service_updated"] = True
        except Exception:
            if db_data is None:
                raise
            logger.exception("Сервисные остатки не подготовлены; обновляем только данные БД")
    if not stats["service_updated"] and db_data is None:
        raise RuntimeError("Нет подготовленных блоков остатков для MAIN")
    if not dry_run and stats["service_updated"]:
        try:
            for title, worksheet, plan in plans:
                logger.info("Записываем {!r} / {!r}: {} строк", title, worksheet, len(plan.rows))
                plan.publish()
        except Exception:
            if db_data is None:
                raise
            logger.exception("Ошибка записи сервисных источников; в MAIN обновляем только БД")
            updates = []
            stats["service_updated"] = False
    updates.extend(db_updates)
    updated_rows = set()
    for update in updates:
        start = int("".join(c for c in update["range"].split(":")[0] if c.isdigit()))
        updated_rows.update(range(start, start + len(update["values"])))
    stats.update(main_ranges=[u["range"] for u in updates], wms_destinations=max(0, len(plans) - 1),
                 dry_run=dry_run, updated_rows=len(updated_rows))
    logger.info(
        "MAIN рассчитан: WMS={} строк, старый склад={}, без источника={}, пустой wild={}; диапазонов={}",
        stats["wms_rows"], stats["legacy_rows"], stats["missing_rows"], stats["blank_rows"], len(updates),
    )
    if dry_run:
        logger.info("Проверка завершена без записи (dry_run)")
        return stats
    # Пользователь мог переставить строки или изменить переключатель во время выгрузки.
    if (main.row_values(1) != headers
            or main.get(wild_range, value_render_option="UNFORMATTED_VALUE") != wild_rows
            or (article_range is not None and main.get(article_range, value_render_option="FORMATTED_VALUE") != article_rows)
            or (stats["service_updated"] and unit_sheet is not None
                and unit_sheet.get("O2:O", value_render_option="UNFORMATTED_VALUE") != selection)):
        raise ValueError("Структура MAIN или список O изменились: запись MAIN отменена")
    if updates:
        logger.info("Записываем MAIN: {} строк, {} диапазонов (первые: {})",
                    stats["updated_rows"], len(updates), stats["main_ranges"][:3])
        write_started = perf_counter()
        main.batch_update(updates, value_input_option="RAW")
        logger.info("MAIN записан за {:.1f} с", perf_counter() - write_started)
    return stats


async def sync_service_stocks(*, wms_service, legacy_collect, db_collect=None, **kwargs):
    logger.info("Остатки: получаем данные WMS и старого склада")

    async def collect(label, collector, count):
        started = perf_counter()
        try:
            data = await collector()
        except Exception:
            logger.exception("Не удалось получить {}: значения этого блока в MAIN будут сохранены", label)
            raise
        logger.info("Получены {}: {} товаров за {:.1f} с", label, count(data), perf_counter() - started)
        return data

    collectors = [
        collect("WMS", wms_service.collect, lambda data: max(0, len(data[2]) - 1)),
        collect("остатки старого склада", legacy_collect, len),
    ]
    if db_collect is not None:
        collectors.append(collect("ФБС/регионы из БД", db_collect, len))
    results = await asyncio.gather(*collectors, return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException) and not isinstance(result, Exception):
            raise result
    if db_collect is None:
        for result in results:
            if isinstance(result, BaseException):
                raise result
    service_ok = not any(isinstance(result, BaseException) for result in results[:2])
    db_ok = db_collect is not None and not isinstance(results[2], BaseException)
    if not service_ok and not db_ok:
        raise RuntimeError("Не удалось собрать ни сервисные остатки, ни данные БД")
    if db_collect is not None and not (service_ok and db_ok):
        logger.warning("Частичное обновление: сервисные остатки доступны={}, БД доступна={}", service_ok, db_ok)
    publication_kwargs = dict(kwargs)
    if db_collect is not None:
        publication_kwargs["db_data"] = results[2] if db_ok else None
    wms_snapshot, legacy_data = results[:2] if service_ok else (None, None)
    return await asyncio.to_thread(publish_collected_stocks,
                                   wms_snapshot=wms_snapshot, legacy_data=legacy_data, **publication_kwargs)
