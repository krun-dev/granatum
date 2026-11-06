"""Validate raw CLI results, including the cumulative SQL checksum contract."""


def validate_row(row, updates):
    stage = row["stage"]
    if stage in ("archive", "compact"):
        return updates
    if row["engine"] not in ("SQLite", "Granatum-1", "Granatum-3"):
        assert row["validation"] is True, (row["engine"], stage)
        return updates
    rows = row["rows"]
    if stage == "load":
        updates = 0
    elif row["action"] in ("random", "range"):
        assert row["validation"] == "each query result verified", stage
        assert row["expected_updates"] == 0, stage
        return updates
    else:
        added = row["expected_updates"]
        assert isinstance(added, int) and added > 0, (stage, added)
        updates += added
    expected = f"{rows}:{rows * (rows + 1) // 2 + updates}"
    assert row["validation"] == expected, (stage, row["validation"], expected)
    return updates
