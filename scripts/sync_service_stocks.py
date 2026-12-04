#!/usr/bin/env python3
"""Проверка/ручной запуск объединённой выгрузки остатков; по умолчанию без записи.

Для теста укажите --spreadsheet с названием копии таблицы. Флаг --apply
обновит в ней исходные листы, сервисные и ФБС/региональные остатки MAIN.
Другие назначения штатного scheduler ручной запуск не затрагивает.
"""

import argparse
import asyncio
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))


async def run(args):
    from settings import settings
    from database.postgresql.database import Database1
    from service.gs_service import ServiceGoogleSheet
    from service.wms_stocks_google_sheet import WMSStocksGoogleSheetService
    from service.stocks_google_sheet import sync_service_stocks

    target = args.spreadsheet or settings.SPREADSHEET
    wms = WMSStocksGoogleSheetService(
        wms_url=settings.WMS_BASE_URL, spreadsheet=target, worksheet="WMS остатки",
        credentials=settings.CREEDS_FILE_NAME,
    )
    # Ручной тест ограничен выбранной таблицей, без дополнительных назначений scheduler.
    try:
        result = await sync_service_stocks(
            wms_service=wms, legacy_collect=ServiceGoogleSheet.collect_stock_data,
            db_collect=ServiceGoogleSheet.collect_stocks_from_db,
            spreadsheet=target, main_worksheet=args.worksheet or settings.SHEET,
            credentials=settings.CREEDS_FILE_NAME,
            wms_destinations=[(target, "WMS остатки")], dry_run=not args.apply,
        )
        print(json.dumps(result, ensure_ascii=False, indent=2))
    finally:
        await Database1.close_pools()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spreadsheet")
    parser.add_argument("--worksheet")
    parser.add_argument("--apply", action="store_true", help="Записать в выбранную таблицу")
    asyncio.run(run(parser.parse_args()))
