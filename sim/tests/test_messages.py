import numpy as np
import pytest

from marketsim import messages


def test_command_json_matches_java_field_order():
    cmd = messages.new_order("SIM-D001", 1000, 42, "ab", "BUY", "LIMIT", 10_000, 5)
    assert messages.encode(cmd) == ('{"v":1,"type":"NewOrder","symbol":"SIM-D001","timestamp":1000,"accountId":42,'
                                    '"clientOrderId":"ab","side":"BUY","orderType":"LIMIT","price":10000,"quantity":5}')
    assert messages.encode(messages.cancel("S", 5, 9)) == '{"v":1,"type":"Cancel","symbol":"S","timestamp":5,"orderId":9}'


@pytest.mark.parametrize("bad", [np.int64(5), 5.0, True, "5"])
def test_non_python_int_is_rejected_before_json(bad):
    cmd = messages.new_order("S", 1, 1, "c", "BUY", "LIMIT", 100, 1)
    cmd["quantity"] = bad
    with pytest.raises(TypeError):
        messages.encode(cmd)
