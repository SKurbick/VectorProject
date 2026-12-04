import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from service.stocks_google_sheet import (
    LEGACY_HEADERS, MAIN_HEADERS, WMS_FIELDS, build_main_updates, build_db_updates,
    merge_legacy_rows, publish_collected_stocks, sync_service_stocks,
)


WMS_HEADERS = ["wild", "PUSHKINO-ПРИЁМКА", "PUSHKINO-УПАКОВКА", "PUSHKINO-КАРАНТИН",
               "PUSHKINO-ФБС", "PUSHKINO-ФБО", "PUSHKINO-ВОЗВРАТ",
               "PUSHKINO-ХРАНЕНИЕ-ТЕСТ", "PUSHKINO-ОФИС", "Резервы СЗ"]
HEADERS = ["Артикул", "ЛК", "wild", *MAIN_HEADERS]


def wms_row(wild="wild1", reception=5, fbs=10, storage=20, reserved=3, fbo=7):
    return [wild, reception, 0, 0, fbs, fbo, 999, storage, 0, reserved]


def old_fields(physical=80, available=900, fbs=11, fbo=2):
    return dict(zip(LEGACY_HEADERS[1:], (physical, available, fbs, fbo)))


class CalculationTest(unittest.TestCase):
    def calculate(self, wilds, selection, wms=None, old=None, headers=HEADERS):
        return build_main_updates(headers, [[wild] for wild in wilds],
            [WMS_HEADERS, *(wms if wms is not None else [wms_row()])],
            old if old is not None else [["wild1", 80, 900, 11, 2]], [[v] for v in selection])

    def test_wms_physical_includes_reception_fbs_storage_but_not_returns(self):
        updates, stats = self.calculate(["wild1"], ["wild1"])
        self.assertEqual(updates, [{"range": "D2:G2", "values": [[35, 25, 3, 7]]}])
        self.assertEqual(stats["wms_rows"], 1)

    def test_zero_or_two_occurrences_select_old_case_insensitively(self):
        for selection in ([], ["wild1", "WILD1"]):
            with self.subTest(selection=selection):
                updates, stats = self.calculate(["wild1"], selection)
                self.assertEqual(updates[0]["values"], [[80, 67, 11, 2]])
                self.assertEqual(stats["legacy_rows"], 1)

    def test_one_occurrence_and_lookup_are_case_insensitive(self):
        updates, _ = self.calculate(["WILD1"], ["WiLd1"])
        self.assertEqual(updates[0]["values"], [[35, 25, 3, 7]])

    def test_spaces_in_selection_are_not_silently_trimmed(self):
        updates, _ = self.calculate(["wild1"], ["wild1 "])
        self.assertEqual(updates[0]["values"], [[80, 67, 11, 2]])

    def test_selected_but_missing_wms_falls_back_to_old(self):
        updates, stats = self.calculate(["wild1"], ["wild1"], wms=[])
        self.assertEqual(updates[0]["values"], [[80, 67, 11, 2]])
        self.assertEqual(stats["legacy_rows"], 1)

    def test_missing_sources_and_blank_wild_are_outside_written_ranges(self):
        updates, stats = self.calculate(["wild1", "missing", "", "wild1"], ["wild1"])
        self.assertEqual([u["range"] for u in updates], ["D2:G2", "D5:G5"])
        self.assertEqual(stats["missing_rows"], 1)
        self.assertEqual(stats["blank_rows"], 1)

    def test_repeated_main_wilds_are_all_written(self):
        updates, stats = self.calculate(["wild1", "wild1"], ["wild1"])
        self.assertEqual(updates[0]["values"], [[35, 25, 3, 7]] * 2)
        self.assertEqual(stats["wms_rows"], 2)

    def test_negative_free_stock_is_not_clamped(self):
        updates, _ = self.calculate(["wild1"], [], old=[["wild1", 2, 999, 3, 7]])
        self.assertEqual(updates[0]["values"], [[2, -8, 3, 7]])

    def test_first_lookup_match_wins(self):
        updates, _ = self.calculate(["wild1"], [], old=[
            ["wild1", 80, 900, 11, 2], ["WILD1", 999, 900, 0, 0]])
        self.assertEqual(updates[0]["values"], [[80, 67, 11, 2]])

    def test_column_positions_are_resolved_by_headers(self):
        headers = ["wild", *[f"other{i}" for i in range(49)], *MAIN_HEADERS]
        updates, _ = self.calculate(["wild1"], ["wild1"], headers=headers)
        self.assertEqual(updates[0]["range"], "AY2:BB2")

    def test_invalid_quantity_and_schema_abort_preparation(self):
        for value in ("error", float("nan"), float("inf"), True):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.calculate(["wild1"], ["wild1"], wms=[wms_row(reserved=value)])
        with self.assertRaises(ValueError):
            self.calculate(["wild1"], ["wild1"], headers=["wild", *reversed(MAIN_HEADERS)])

    def test_legacy_merge_retains_missing_rows_and_adds_products(self):
        rows = merge_legacy_rows([["wild1", 1, 2, 3, 4], ["keep", 7, 8, 9, 10]],
                                 {"wild1": old_fields(), "new": old_fields(physical=0)})
        self.assertEqual(rows, [["wild1", 80, 900, 11, 2], ["keep", 7, 8, 9, 10],
                                ["new", 0, 900, 11, 2]])


class FakeSheet:
    def __init__(self, values, selection=None):
        self.values = values
        self.selection = selection or []
        self.row_count = 100
        self.col_count = 20
        self.writes = []
        self.on_update = lambda: None

    def row_values(self, row):
        assert row == 1
        return self.values[0]

    def get(self, cell_range, **kwargs):
        if cell_range == "O2:O":
            return self.selection
        if cell_range == "C2:C":
            return [[row[2]] for row in self.values[1:]]
        if cell_range == "A2:A":
            return [[str(row[0])] for row in self.values[1:]]
        if cell_range.startswith("A1:"):
            return self.values
        raise AssertionError(cell_range)

    def update(self, **kwargs):
        self.writes.append(kwargs)
        self.on_update()

    def batch_update(self, values, **kwargs):
        self.writes.append({"data": values, **kwargs})

    def resize(self, **kwargs):
        self.row_count = kwargs["rows"]


class PublicationTest(unittest.TestCase):
    def setUp(self):
        self.main = FakeSheet([HEADERS, [123, "ЛК", "wild1"]])
        self.wms = FakeSheet([WMS_HEADERS, wms_row()], [["wild1"]])
        self.old = FakeSheet([list(LEGACY_HEADERS), ["wild1", 1, 2, 3, 4]])
        self.extra = FakeSheet([WMS_HEADERS, wms_row()])
        sheets = {"MAIN": self.main, "WMS остатки": self.wms, "остатки старой версии": self.old}
        books = {"unit": SimpleNamespace(worksheet=sheets.__getitem__),
                 "other": SimpleNamespace(worksheet=lambda _: self.extra)}
        self.client = SimpleNamespace(open=books.__getitem__)
        self.kwargs = dict(wms_snapshot=([], {}, [WMS_HEADERS, wms_row()]),
            legacy_data={"wild1": old_fields()}, spreadsheet="unit", main_worksheet="MAIN",
            credentials="unused", wms_destinations=[("other", "source"), ("unit", "WMS остатки")],
            client=self.client)

    def test_one_raw_main_request_and_both_wms_destinations(self):
        result = publish_collected_stocks(**self.kwargs)
        self.assertEqual(result["updated_rows"], 1)
        self.assertEqual(result["wms_destinations"], 2)
        self.assertEqual(self.main.writes, [{"data": [{"range": "D2:G2", "values": [[35, 25, 3, 7]]}],
                                           "value_input_option": "RAW"}])
        self.assertEqual(self.wms.writes[0]["range_name"], "A2:J2")
        self.assertEqual(self.extra.writes[0]["range_name"], "A2:J2")
        self.assertEqual(self.wms.selection, [["wild1"]])
        self.assertEqual(self.old.writes[0]["values"], [["wild1", 80, 900, 11, 2]])

    def test_dry_run_writes_nothing(self):
        result = publish_collected_stocks(**self.kwargs, dry_run=True)
        self.assertTrue(result["dry_run"])
        self.assertFalse(any(s.writes for s in (self.main, self.wms, self.old, self.extra)))

    def test_all_destinations_validate_before_first_write(self):
        self.extra.values[0] = ["bad schema"]
        with self.assertRaises(ValueError):
            publish_collected_stocks(**self.kwargs)
        self.assertFalse(any(s.writes for s in (self.main, self.wms, self.old, self.extra)))

    def test_changed_selection_cancels_main_write(self):
        self.old.on_update = lambda: setattr(self.wms, "selection", [["wild1"], ["wild1"]])
        with self.assertRaisesRegex(ValueError, "список O изменились"):
            publish_collected_stocks(**self.kwargs)
        self.assertFalse(self.main.writes)

    def test_disappeared_wms_product_uses_merged_zero_row(self):
        self.kwargs["wms_snapshot"] = ([], {}, [WMS_HEADERS])
        publish_collected_stocks(**self.kwargs)
        self.assertEqual(self.main.writes[0]["data"][0]["values"], [[0, 0, 0, 0]])

    def test_db_and_service_use_different_keys_in_one_raw_request(self):
        self.main.values = [[*HEADERS, "ФБС", "Центральный", "ФБО"],
                            [971955708, "ЛК", "wild1"], [123, "ЛК", "missing"]]
        self.kwargs["db_data"] = {"971955708": {"ФБС": 45, "Центральный": "", "ФБО": 99},
                                  "123": {"ФБС": 0}}
        result = publish_collected_stocks(**self.kwargs)
        self.assertEqual(len(self.main.writes), 1)
        self.assertEqual(self.main.writes[0], {"value_input_option": "RAW", "data": [
            {"range": "D2:G2", "values": [[35, 25, 3, 7]]},
            {"range": "H2:H3", "values": [[45], [0]]},
            {"range": "I2:I2", "values": [[""]]},
        ]})
        self.assertEqual(result["updated_rows"], 2)
        self.assertEqual(result["db_rows"], 2)

    def test_db_only_does_not_read_or_write_service_sources(self):
        self.main.values[0] = [*HEADERS, "ФБС"]
        self.kwargs.update(wms_snapshot=None, legacy_data=None, db_data={"123": {"ФБС": 45}})
        result = publish_collected_stocks(**self.kwargs)
        self.assertEqual(self.main.writes[0]["data"], [{"range": "H2:H2", "values": [[45]]}])
        self.assertFalse(any(s.writes for s in (self.old, self.wms, self.extra)))
        self.assertFalse(result["service_updated"])

    def test_source_schema_error_keeps_service_columns_and_updates_db(self):
        self.main.values[0] = [*HEADERS, "ФБС"]
        self.extra.values[0] = ["bad schema"]
        self.kwargs["db_data"] = {"123": {"ФБС": 45}}
        result = publish_collected_stocks(**self.kwargs)
        self.assertEqual(self.main.writes[0]["data"], [{"range": "H2:H2", "values": [[45]]}])
        self.assertFalse(result["service_updated"])

    def test_source_write_failure_keeps_service_main_and_updates_db(self):
        self.main.values[0] = [*HEADERS, "ФБС"]
        self.kwargs["db_data"] = {"123": {"ФБС": 45}}
        self.old.on_update = lambda: (_ for _ in ()).throw(RuntimeError("source unavailable"))
        result = publish_collected_stocks(**self.kwargs)
        self.assertFalse(result["service_updated"])
        self.assertEqual(self.main.writes[0]["data"], [{"range": "H2:H2", "values": [[45]]}])

    def test_article_changed_before_write_cancels_both_blocks(self):
        self.main.values[0] = [*HEADERS, "ФБС"]
        self.kwargs["db_data"] = {"123": {"ФБС": 45}}
        self.old.on_update = lambda: self.main.values[1].__setitem__(0, 456)
        with self.assertRaisesRegex(ValueError, "запись MAIN отменена"):
            publish_collected_stocks(**self.kwargs)
        self.assertFalse(self.main.writes)

    def test_combined_dry_run_writes_nothing(self):
        self.main.values[0] = [*HEADERS, "ФБС"]
        self.kwargs["db_data"] = {"123": {"ФБС": 45}}
        result = publish_collected_stocks(**self.kwargs, dry_run=True)
        self.assertEqual(result["db_rows"], 1)
        self.assertFalse(any(s.writes for s in (self.main, self.old, self.wms, self.extra)))

    def test_main_write_failure_is_not_swallowed_or_retried_per_block(self):
        self.main.values[0] = [*HEADERS, "ФБС"]
        self.kwargs["db_data"] = {"123": {"ФБС": 45}}
        self.main.batch_update = Mock(side_effect=RuntimeError("write failed"))
        with self.assertRaisesRegex(RuntimeError, "write failed"):
            publish_collected_stocks(**self.kwargs)
        self.main.batch_update.assert_called_once()

    def test_service_main_columns_missing_still_allows_db(self):
        self.main.values[0] = ["Артикул", "ЛК", "wild", "ФБС"]
        self.kwargs["db_data"] = {"123": {"ФБС": 45}}
        result = publish_collected_stocks(**self.kwargs)
        self.assertFalse(result["service_updated"])
        self.assertEqual(self.main.writes[0]["data"], [{"range": "D2:D2", "values": [[45]]}])


class DBUpdatesTest(unittest.TestCase):
    def test_missing_records_and_fields_leave_cells_outside_ranges(self):
        updates, count = build_db_updates(["Артикул", "ФБС", "Центральный", "ФБО"],
            [["123"], ["missing"], ["123"], [""]],
            {"123": {"ФБС": 0, "Центральный": None, "ФБО": 55}})
        self.assertEqual(updates, [
            {"range": "B2:B2", "values": [[0]]}, {"range": "B4:B4", "values": [[0]]},
            {"range": "C2:C2", "values": [[""]]}, {"range": "C4:C4", "values": [[""]]},
        ])
        self.assertEqual(count, 2)


class CollectionTest(unittest.IsolatedAsyncioTestCase):
    async def test_combined_sources_collected_once(self):
        wms = SimpleNamespace(collect=AsyncMock(return_value=([], {}, [])))
        old = AsyncMock(return_value={})
        db = AsyncMock(return_value={"123": {"ФБС": 45}})
        with patch("service.stocks_google_sheet.publish_collected_stocks", return_value={}) as publish:
            await sync_service_stocks(wms_service=wms, legacy_collect=old, db_collect=db)
        wms.collect.assert_awaited_once()
        old.assert_awaited_once()
        db.assert_awaited_once()
        publish.assert_called_once_with(wms_snapshot=([], {}, []), legacy_data={},
                                       db_data={"123": {"ФБС": 45}})

    async def test_failed_service_source_still_publishes_db(self):
        for failed in ("wms", "old"):
            with self.subTest(failed=failed):
                wms = SimpleNamespace(collect=AsyncMock(return_value=([], {}, [])))
                old = AsyncMock(return_value={})
                db = AsyncMock(return_value={"123": {"ФБС": 45}})
                (wms.collect if failed == "wms" else old).side_effect = RuntimeError("API unavailable")
                with patch("service.stocks_google_sheet.publish_collected_stocks") as publish:
                    await sync_service_stocks(wms_service=wms, legacy_collect=old, db_collect=db)
                publish.assert_called_once_with(wms_snapshot=None, legacy_data=None,
                                                db_data={"123": {"ФБС": 45}})

    async def test_failed_db_still_publishes_service(self):
        wms = SimpleNamespace(collect=AsyncMock(return_value=([], {}, [])))
        old = AsyncMock(return_value={})
        with patch("service.stocks_google_sheet.publish_collected_stocks") as publish:
            await sync_service_stocks(wms_service=wms, legacy_collect=old,
                                      db_collect=AsyncMock(side_effect=RuntimeError("DB unavailable")))
        publish.assert_called_once_with(wms_snapshot=([], {}, []), legacy_data={}, db_data=None)

    async def test_both_blocks_failed_never_publish(self):
        wms = SimpleNamespace(collect=AsyncMock(side_effect=RuntimeError("WMS unavailable")))
        with patch("service.stocks_google_sheet.publish_collected_stocks") as publish:
            with self.assertRaisesRegex(RuntimeError, "ни сервисные остатки"):
                await sync_service_stocks(wms_service=wms, legacy_collect=AsyncMock(return_value={}),
                                          db_collect=AsyncMock(side_effect=RuntimeError("DB unavailable")))
        publish.assert_not_called()

    async def test_sources_collected_once_before_publication(self):
        wms = SimpleNamespace(collect=AsyncMock(return_value=([], {}, [])))
        old = AsyncMock(return_value={})
        with patch("service.stocks_google_sheet.publish_collected_stocks", return_value={"ok": True}) as publish:
            result = await sync_service_stocks(wms_service=wms, legacy_collect=old, spreadsheet="unit")
        self.assertTrue(result["ok"])
        wms.collect.assert_awaited_once()
        old.assert_awaited_once()
        publish.assert_called_once_with(wms_snapshot=([], {}, []), legacy_data={}, spreadsheet="unit")

    async def test_source_failure_never_publishes_or_replaces_values_with_zeros(self):
        for failed in ("wms", "old"):
            with self.subTest(failed=failed):
                wms = SimpleNamespace(collect=AsyncMock(return_value=([], {}, [])))
                old = AsyncMock(return_value={})
                (wms.collect if failed == "wms" else old).side_effect = RuntimeError("API unavailable")
                with patch("service.stocks_google_sheet.publish_collected_stocks") as publish:
                    with self.assertRaises(RuntimeError):
                        await sync_service_stocks(wms_service=wms, legacy_collect=old)
                    publish.assert_not_called()
