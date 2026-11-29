"""Shift a date window without writing other columns or array formula outputs."""


def _column_letter(column):
    result = ""
    while column:
        column, remainder = divmod(column - 1, 26)
        result = chr(65 + remainder) + result
    return result


def shift_date_columns(sheet, first_column, last_column, new_header, direction):
    """Move the values/formulas inside a fixed, one-based date window.

    The new date gets an empty column. A repeated call for an existing header
    does nothing. Formula text is retained, matching the legacy shifts; formula
    references are not rewritten as they would be by inserting physical columns.
    """
    if direction not in ("left", "right"):
        raise ValueError("direction must be 'left' or 'right'")
    if not 1 <= first_column < last_column <= sheet.col_count:
        raise ValueError("Date window is outside the worksheet")
    if not new_header:
        raise ValueError("A nonempty date header is required")

    first = _column_letter(first_column)
    last = _column_letter(last_column)
    rows = sheet.get(
        f"{first}1:{last}{sheet.row_count}",
        value_render_option="FORMULA",
        date_time_render_option="FORMATTED_STRING",
    )
    if not rows:
        raise ValueError("Date window has no headers")
    width = last_column - first_column + 1
    padded = [list(row) + [""] * (width - len(row)) for row in rows]
    if any(len(row) != width for row in padded):
        raise ValueError("Unexpected date window width")
    if any(isinstance(header, str) and header.startswith("=") for header in padded[0]):
        raise ValueError("Date window contains a formula header; shift cancelled")
    if str(new_header) in {str(header) for header in padded[0]}:
        return False

    if direction == "left":
        values = [row[1:] + [""] for row in padded]
        values[0][-1] = new_header
    else:
        values = [[""] + row[:-1] for row in padded]
        values[0][0] = new_header

    sheet.update(
        range_name=f"{first}1:{last}{len(values)}",
        values=values,
        value_input_option="USER_ENTERED",
    )
    return True
