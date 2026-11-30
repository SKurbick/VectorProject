import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from service import gs_service


def async_context(value):
    context = MagicMock()
    context.__aenter__ = AsyncMock(return_value=value)
    context.__aexit__ = AsyncMock(return_value=False)
    return context


class LegacyCollectionTest(unittest.IsolatedAsyncioTestCase):
    async def collect(self, *, bad_http=False, reserve_payload=None):
        reserve = MagicMock()
        reserve.json = AsyncMock(return_value=reserve_payload if reserve_payload is not None else [
            {'product_id': 'wild1', 'delivery_type_data': [
                {'reserve_type': 'ФБС', 'current_reserve': 5},
                {'reserve_type': 'ФБО', 'current_reserve': 2},
            ]},
        ])
        if bad_http:
            reserve.raise_for_status.side_effect = RuntimeError('HTTP 503')
        stock = MagicMock()
        stock.json = AsyncMock(return_value=[
            {'product_id': 'wild1', 'warehouse_id': 1, 'physical_quantity': 10, 'available_quantity': 7},
            {'product_id': 'wild1', 'warehouse_id': 4, 'physical_quantity': 99, 'available_quantity': 99},
        ])
        session = MagicMock()
        session.get.side_effect = [async_context(reserve), async_context(stock)]
        repo = SimpleNamespace(get_order_status_counts_by_vendor=AsyncMock(return_value=[
            {'local_vendor_code': 'wild1', 'new_count': 3},
        ]))
        with (
            patch.object(gs_service, 'Database1', return_value=async_context(object())),
            patch.object(gs_service, 'AssemblyTask', return_value=repo),
            patch.object(gs_service.aiohttp, 'ClientSession', return_value=async_context(session)),
        ):
            result = await gs_service.ServiceGoogleSheet.collect_stock_data()
        reserve.raise_for_status.assert_called_once()
        stock.raise_for_status.assert_called_once()
        return result

    async def test_preserves_old_api_and_assembly_reserve_calculation(self):
        self.assertEqual(await self.collect(), {'wild1': {
            'Физ остаток\n(сервис)': 10,
            'Свободный остаток\n(сервис)': 4,
            'Резерв ФБС\n(сервис)': 8,
            'Резерв ФБО\n(сервис)': 2,
        }})

    async def test_http_error_aborts_collection(self):
        with self.assertRaisesRegex(RuntimeError, '503'):
            await self.collect(bad_http=True)

    async def test_error_object_is_not_accepted_as_empty_stock(self):
        with self.assertRaisesRegex(ValueError, 'не список'):
            await self.collect(reserve_payload={'error': 'not ready'})

    async def test_other_existing_exports_still_use_legacy_writer(self):
        service = object.__new__(gs_service.ServiceGoogleSheet)
        service.collect_stock_data = AsyncMock(return_value={'wild1': {'test': 1}})
        service.gs_connect = MagicMock()
        await service.get_stock_data_on_api(warehouse_ids=[2, 4], add_missing=True)
        service.collect_stock_data.assert_awaited_once_with([2, 4])
        service.gs_connect.insert_wild_data_correct_preinsert.assert_called_once_with(
            data_dict={'wild1': {'test': 1}}, corrected_to_int=False)
