import asyncio
import unittest
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import requests

from APIWildberries.read_requests import read_request
from APIWildberries.marketplace import LeftoversMarketplace, WarehouseMarketplaceWB
from service.gs_service import ServiceGoogleSheet


class ReadRequestTests(unittest.TestCase):
    def test_timeout_retries_read_with_explicit_timeout(self):
        response = Mock(status_code=200)
        request = Mock(side_effect=[requests.ConnectTimeout(), response])
        with patch('APIWildberries.read_requests.time.sleep'):
            self.assertIs(read_request(request, 'test-url'), response)
        self.assertEqual(request.call_count, 2)
        self.assertEqual(request.call_args.kwargs['timeout'], (10, 30))

    def test_timeout_attempts_are_bounded(self):
        request = Mock(side_effect=requests.ConnectTimeout())
        with patch('APIWildberries.read_requests.time.sleep'), self.assertRaises(requests.ConnectTimeout):
            read_request(request, 'test-url')
        self.assertEqual(request.call_count, 3)

    def test_permanent_http_error_is_not_retried(self):
        response = Mock(status_code=401)
        response.raise_for_status.side_effect = requests.HTTPError(response=response)
        request = Mock(return_value=response)
        with self.assertRaises(requests.HTTPError):
            read_request(request, 'test-url')
        request.assert_called_once()

    def test_transient_http_error_is_retried(self):
        failed = Mock(status_code=503)
        failed.raise_for_status.side_effect = requests.HTTPError(response=failed)
        success = Mock(status_code=200)
        request = Mock(side_effect=[failed, success])
        with patch('APIWildberries.read_requests.time.sleep'):
            self.assertIs(read_request(request, 'test-url'), success)

    def test_failed_stock_read_does_not_return_zero(self):
        with patch('APIWildberries.marketplace.requests.post', side_effect=requests.ReadTimeout()), \
                patch('APIWildberries.read_requests.time.sleep'), self.assertRaises(requests.ReadTimeout):
            LeftoversMarketplace('fake-token').get_amount_from_warehouses(123, ['barcode'])

    def test_invalid_warehouse_response_is_rejected(self):
        response = Mock(status_code=200)
        response.json.return_value = {'error': 'bad response'}
        with patch('APIWildberries.marketplace.requests.get', return_value=response), \
                self.assertRaises(ValueError):
            WarehouseMarketplaceWB('fake-token').get_account_warehouse()

    def test_control_read_uses_chrt_ids_and_preserves_zero(self):
        response = Mock(status_code=200)
        response.json.return_value = {'stocks': [{'chrtId': 11, 'amount': 0}]}
        with patch('APIWildberries.marketplace.requests.post', return_value=response) as post:
            amounts = LeftoversMarketplace('fake').get_amount_by_chrt_ids(123, [11, 22])
        self.assertEqual(amounts, {11: 0})
        self.assertEqual(post.call_args.kwargs['json'], {'chrtIds': [11, 22]})

    def test_control_read_rejects_malformed_response(self):
        response = Mock(status_code=200)
        response.json.return_value = {'stocks': [{'chrtId': 11, 'amount': None}]}
        with patch('APIWildberries.marketplace.requests.post', return_value=response), \
                self.assertRaises(ValueError):
            LeftoversMarketplace('fake').get_amount_by_chrt_ids(123, [11])

    def test_sender_has_correct_body_and_accepts_only_204(self):
        client = LeftoversMarketplace('fake')
        payload = [{'chrtId': 3298182485, 'amount': 500}]
        response = Mock(status_code=204)
        with patch('APIWildberries.marketplace.requests.put', return_value=response) as put:
            self.assertEqual(client.edit_amount_from_warehouses(1660871, payload)['successful'], payload)
        self.assertEqual(put.call_args.kwargs['url'],
                         'https://marketplace-api.wildberries.ru/api/v3/stocks/1660871')
        self.assertEqual(put.call_args.kwargs['json'], {'stocks': payload})
        response.status_code = 302
        response.json.return_value = {}
        with patch('APIWildberries.marketplace.requests.put', return_value=response):
            self.assertEqual(client.edit_amount_from_warehouses(1660871, payload)['failed'], payload)


class QuantityFlagTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.service = object.__new__(ServiceGoogleSheet)
        self.service.gs_connect = MagicMock()
        self.service.gs_connect.get_data_quantity_limit.return_value = {
            'first': {'qty': [{'wild': 'wild1'}], 'nm_ids': [1]},
            'second': {'qty': [{'wild': 'wild2'}], 'nm_ids': [2]},
        }
        self.service._replenish_account = Mock(side_effect=[([1], []), ([2], [])])
        self.service.add_new_data_from_table = AsyncMock(side_effect=[
            {1: {'Артикул': 1, 'ФБС': 100}}, {2: {'Артикул': 2, 'ФБС': 200}}])
        self.patches = [
            patch.object(ServiceGoogleSheet, 'check_status', return_value={
                'ВКЛ - 1 /ВЫКЛ - 0': 1, 'Добавить если': 1}),
            patch('service.gs_service.is_fbs_stocks_disabled', return_value=False),
            patch('service.gs_service.GoogleSheetSopostTable'),
            patch('service.gs_service.Database1'),
            patch('service.gs_service.CardData'),
        ]
        mocks = [p.start() for p in self.patches]
        for p in self.patches:
            self.addCleanup(p.stop)
        mocks[-1].return_value.get_chrt_ids_by_article_ids = AsyncMock(return_value=[])

    async def test_success_uses_existing_writer_and_flags(self):
        await self.service.check_quantity_flag()
        calls = self.service.gs_connect.update_rows.call_args_list
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0].kwargs, {
            'data_json': {1: {'Артикул': 1, 'ФБС': 100}},
            'edit_column_clean': {'qty': False, 'price_discount': False, 'dimensions': False}})

    async def test_refresh_failure_does_not_resend_and_other_account_continues(self):
        self.service.add_new_data_from_table.side_effect = [
            requests.ConnectTimeout(), {2: {'Артикул': 2, 'ФБС': 200}}]
        with self.assertRaisesRegex(RuntimeError, 'Таблица first: WB принял'):
            await self.service.check_quantity_flag()
        self.assertEqual(self.service._replenish_account.call_count, 2)
        self.service.gs_connect.update_rows.assert_called_once()
        self.assertEqual(self.service.gs_connect.update_rows.call_args.kwargs['data_json'],
                         {2: {'Артикул': 2, 'ФБС': 200}})

    async def test_write_failure_does_not_skip_other_account(self):
        self.service._replenish_account.side_effect = [requests.ConnectTimeout(), ([2], [])]
        self.service.add_new_data_from_table.side_effect = [{2: {'Артикул': 2, 'ФБС': 200}}]
        with self.assertRaisesRegex(RuntimeError, 'WB first'):
            await self.service.check_quantity_flag()
        self.assertEqual(self.service._replenish_account.call_count, 2)
        self.service.add_new_data_from_table.assert_awaited_once()

    async def test_incomplete_read_never_writes_empty_cells(self):
        self.service.add_new_data_from_table.side_effect = [{1: {'Артикул': 1}}, {}]
        with self.assertRaisesRegex(RuntimeError, 'обновление не завершено'):
            await self.service.check_quantity_flag()
        self.service.gs_connect.update_rows.assert_not_called()

    async def test_table_write_failure_is_not_reported_as_wb_failure(self):
        self.service.gs_connect.update_rows.side_effect = [RuntimeError('sheet failure'), None]
        with self.assertRaisesRegex(RuntimeError, 'Таблица first: WB принял'):
            await self.service.check_quantity_flag()
        self.assertEqual(self.service.gs_connect.update_rows.call_count, 2)
        self.assertEqual(self.service._replenish_account.call_count, 2)

    async def test_writer_returning_false_is_reported_as_refresh_failure(self):
        self.service.gs_connect.update_rows.return_value = False
        with self.assertRaisesRegex(RuntimeError, 'Таблица first: WB принял'):
            await self.service.check_quantity_flag()

    async def test_mismatch_refreshes_actual_amount_instead_of_expected_amount(self):
        # A request accepted by WB may still differ at control read (e.g. orders).
        self.service._replenish_account.side_effect = [([1], [1]), ([2], [])]
        with self.assertRaisesRegex(RuntimeError, 'WB first: не подтверждены'):
            await self.service.check_quantity_flag()
        self.assertEqual(self.service.gs_connect.update_rows.call_args_list[0].kwargs['data_json'],
                         {1: {'Артикул': 1, 'ФБС': 100}})
        self.assertEqual(self.service._replenish_account.call_count, 2)

    async def test_blocking_write_runs_outside_event_loop(self):
        def send(*args):
            with self.assertRaises(RuntimeError):
                asyncio.get_running_loop()
            return [], []
        self.service._replenish_account.side_effect = send
        await self.service.check_quantity_flag()


class ReplenishAccountTests(unittest.TestCase):
    def test_partial_rejection_refreshes_only_successful_positions(self):
        service = object.__new__(ServiceGoogleSheet)
        with patch('service.gs_service._get_token_for_batch', return_value='fake'), \
                patch('service.gs_service.WarehouseMarketplaceWB') as warehouses, \
                patch('service.gs_service.LeftoversMarketplace') as stocks, \
                patch('service.gs_service.time.sleep'):
            warehouses.return_value.get_account_warehouse.return_value = [{'id': 1}, {'id': 2}]
            stocks.return_value.edit_amount_from_warehouses.side_effect = [
                {'successful': [{'chrtId': 11, 'amount': 100}, {'chrtId': 22, 'amount': 200}], 'failed': []},
                {'successful': [{'chrtId': 11, 'amount': 100}], 'failed': [{'chrtId': 22}]},
            ]
            stocks.return_value.get_amount_by_chrt_ids.side_effect = [{11: 100, 22: 200}, {11: 100}]
            accepted, failed = service._replenish_account(
                'account', {'qty': [{'wild': 'w1'}, {'wild': 'w2'}], 'nm_ids': [1, 2]},
                {'w1': 100, 'w2': 200}, {1: 11, 2: 22})
        self.assertEqual(accepted, [1])
        self.assertEqual(failed, [2])

    def test_verification_retries_only_read_and_only_unmatched_items(self):
        service = object.__new__(ServiceGoogleSheet)
        api = Mock()
        api.get_amount_by_chrt_ids.side_effect = [{11: 100, 22: 100}, {22: 200}]
        with patch('service.gs_service.time.sleep'):
            failed = service._verify_replenishment(api, 'account', 123,
                [{'chrtId': 11, 'amount': 100}, {'chrtId': 22, 'amount': 200}], {11: 1, 22: 2})
        self.assertEqual(failed, set())
        self.assertEqual(api.get_amount_by_chrt_ids.call_args_list[1].args, (123, [22]))
        api.edit_amount_from_warehouses.assert_not_called()

    def test_mismatch_and_missing_stock_are_not_confirmation(self):
        service = object.__new__(ServiceGoogleSheet)
        for responses in [[{11: 100}, {11: 100}], [{}, {}],
                          [requests.ConnectTimeout(), requests.ConnectTimeout()]]:
            api = Mock()
            api.get_amount_by_chrt_ids.side_effect = responses
            with patch('service.gs_service.time.sleep'):
                failed = service._verify_replenishment(api, 'account', 123,
                    [{'chrtId': 11, 'amount': 500}], {11: 1})
            self.assertEqual(failed, {11})
            self.assertEqual(api.get_amount_by_chrt_ids.call_count, 2)
            api.edit_amount_from_warehouses.assert_not_called()


class RefreshCollectionTests(unittest.IsolatedAsyncioTestCase):
    async def _check_refresh(self, modern):
        service = object.__new__(ServiceGoogleSheet)
        service.gs_connect = MagicMock()
        card = {'Артикул': 1, 'account': 'account', 'wild': 'wild1',
                'Предмет': 'item', 'Баркод': 'barcode'}
        with patch('service.gs_service._get_token_for_batch', return_value='fake'), \
                patch('service.gs_service.ListOfCardsContent') as cards, \
                patch('service.gs_service.ListOfGoodsPricesAndDiscounts') as prices, \
                patch('service.gs_service.WarehouseMarketplaceWB') as warehouses, \
                patch('service.gs_service.LeftoversMarketplace') as stocks, \
                patch('service.gs_service.CommissionTariffs') as tariffs, \
                patch('service.gs_service.Database1'), \
                patch('service.gs_service.ArticleTable') as articles:
            cards.return_value.get_list_of_cards.return_value = {1: card}
            prices.return_value.get_log_for_nm_ids_async = AsyncMock(return_value={
                1: {'Цена на WB без скидки': 500, 'Скидка %': 10}})
            warehouses.return_value.get_account_warehouse.return_value = [{'id': 123}]
            stocks.return_value.get_amount_from_warehouses.return_value = [
                {'Баркод': 'barcode', 'остаток': 1000}]
            stocks.return_value.get_amount_by_chrt_ids.return_value = {11: 1000}
            tariffs.return_value.get_commission_on_subject.return_value = {'item': 20}
            articles.return_value.check_nm_ids = AsyncMock(return_value=[])
            payload = await service.add_new_data_from_table(
                {'account': [1]}, only_edits_data=True, check_nm_ids_in_db=False,
                stock_chrt_ids={1: 11} if modern else None)
            if modern:
                stocks.return_value.get_amount_by_chrt_ids.assert_called_once_with(123, [11])
                stocks.return_value.get_amount_from_warehouses.assert_not_called()
            tariffs.return_value.get_tariffs_box_from_marketplace.assert_not_called()
            self.assertEqual(payload[1], {
                **card, 'ФБС': 1000, 'Комиссия WB': 20,
                'Цена на WB без скидки': 500, 'Скидка %': 10})
            service.gs_connect.update_rows.assert_not_called()
            service.gs_connect.add_photo.assert_not_called()

    async def test_refresh_keeps_payload_and_does_not_request_unused_tariffs(self):
        await self._check_refresh(False)

    async def test_quantity_refresh_reads_actual_amount_by_chrt_id(self):
        await self._check_refresh(True)


class GoogleWriterTests(unittest.TestCase):
    def test_nonempty_stock_is_overwritten_and_other_cells_are_untouched(self):
        from APIGoogleSheet.googlesheet import GoogleSheet
        writer = object.__new__(GoogleSheet)
        writer.sheet = Mock()
        writer.sheet.get_all_records.return_value = [{
            'Артикул': 1893435877, 'ФБС': 100,
            'Новый остаток': 'do-not-touch', 'Формула': '=1+1'}]
        with patch('APIGoogleSheet.googlesheet.safe_batch_update') as batch:
            writer.update_rows({1893435877: {
                'Артикул': 1893435877, 'ФБС': 500, 'account': 'Вектор7794', 'vendor_code': 'wild2294'}},
                edit_column_clean={'qty': False, 'price_discount': False, 'dimensions': False})
        self.assertEqual(batch.call_args.kwargs['updates'], [
            {'range': 'A2', 'values': [[1893435877]]}, {'range': 'B2', 'values': [[500]]}])


if __name__ == '__main__':
    unittest.main()
