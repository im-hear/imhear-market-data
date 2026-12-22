import json

import pytest

from imhear_market_data.news.__main__ import read_targets


@pytest.mark.parametrize("count", [1, 827, 2000])
def test_target_file_supports_full_market_without_losing_leading_zeroes(tmp_path, count):
    rows = [{"symbol": f"{index:06d}", "query": "synthetic"} for index in range(count)]
    path = tmp_path / "targets.json"
    path.write_text(json.dumps(rows, separators=(",", ":")), encoding="utf-8")
    result = read_targets(path)
    assert len(result) == count
    assert result[0]["symbol"] == "000000"
    assert result[-1] == rows[-1]


def test_target_file_still_has_a_bounded_company_count(tmp_path):
    rows = [{"symbol": f"{index:06d}", "query": "x"} for index in range(2001)]
    path = tmp_path / "targets.json"
    path.write_text(json.dumps(rows, separators=(",", ":")), encoding="utf-8")
    with pytest.raises(ValueError):
        read_targets(path)
