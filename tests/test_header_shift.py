import copy
import importlib.util
from pathlib import Path

import unittest


spec = importlib.util.spec_from_file_location(
    "header_shift", Path(__file__).parents[1] / "APIGoogleSheet/header_shift.py"
)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
shift_date_columns = module.shift_date_columns


class Sheet:
    row_count = 10
    col_count = 70

    def __init__(self, rows):
        self.rows = copy.deepcopy(rows)
        self.calls = []

    def get(self, range_name, **kwargs):
        self.calls.append(("get", range_name, kwargs))
        return self.rows

    def update(self, *, range_name, values, value_input_option):
        self.calls.append(("update", range_name, copy.deepcopy(values)))
        assert value_input_option == "USER_ENTERED"
        self.rows = copy.deepcopy(values)


def _check_shift_is_limited_to_date_window_and_is_idempotent(first, last, direction, expected_range):
    width = last - first + 1
    headers = [f"old-{i}" for i in range(width)]
    row = [100 + i for i in range(width)]
    row[1] = "=SUM(A2:B2)"
    sheet = Sheet([headers, row, [7]])

    assert shift_date_columns(sheet, first, last, "new-date", direction)
    writes = [call for call in sheet.calls if call[0] == "update"]
    assert len(writes) == 1
    assert writes[0][1] == expected_range
    expected = [row[1:] + [""]] if direction == "left" else [[""] + row[:-1]]
    assert writes[0][2][1] == expected[0]
    assert writes[0][2][0] == (headers[1:] + ["new-date"] if direction == "left"
                              else ["new-date"] + headers[:-1])
    assert all(len(r) == width for r in writes[0][2])
    assert sheet.calls[0][2] == {
        "value_render_option": "FORMULA", "date_time_render_option": "FORMATTED_STRING"
    }
    assert not shift_date_columns(sheet, first, last, "new-date", direction)
    assert len([call for call in sheet.calls if call[0] == "update"]) == 1


def _check_array_formula_in_date_header_is_rejected_without_writes():
    sheet = Sheet([["old", '={"Date";ARRAYFORMULA(A2:A10)}'], [1, 2]])
    with unittest.TestCase().assertRaisesRegex(ValueError, "formula header"):
        shift_date_columns(sheet, 54, 55, "new", "left")
    assert not [call for call in sheet.calls if call[0] == "update"]


def _check_unexpected_layout_is_rejected_without_reading_or_writing():
    sheet = Sheet([["old"]])
    with unittest.TestCase().assertRaisesRegex(ValueError, "outside"):
        shift_date_columns(sheet, 62, 80, "new", "left")
    assert sheet.calls == []


class HeaderShiftTests(unittest.TestCase):
    def test_shifts(self):
        for args in [(54, 61, "left", "BB1:BI3"), (62, 65, "left", "BJ1:BM3"),
                     (4, 33, "right", "D1:AG3")]:
            with self.subTest(args=args):
                _check_shift_is_limited_to_date_window_and_is_idempotent(*args)

    def test_formula_header(self):
        _check_array_formula_in_date_header_is_rejected_without_writes()

    def test_layout(self):
        _check_unexpected_layout_is_rejected_without_reading_or_writing()


if __name__ == "__main__":
    unittest.main()
