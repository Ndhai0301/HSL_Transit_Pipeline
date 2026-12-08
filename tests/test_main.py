"""Unit tests for the MQTT callbacks in bridge/main.py (no network needed)."""

from types import SimpleNamespace

from bridge.main import Bridge

OK = SimpleNamespace(is_failure=False)
KEEPALIVE = "Keep alive timeout"


class FakeClient:
    def subscribe(self, topics):
        self.topics = topics


def connected_bridge():
    bridge = Bridge(sink=None)
    bridge.on_connect(FakeClient(), None, None, OK, None)
    return bridge


def test_one_drop_reported_twice_is_counted_once():
    bridge = connected_bridge()
    bridge.on_disconnect(None, None, None, KEEPALIVE, None)
    first_drop = bridge.disconnected_at
    bridge.on_disconnect(None, None, None, KEEPALIVE, None)  # paho's repeat call
    assert bridge.disconnects == 1
    assert bridge.disconnected_at == first_drop  # gap measured from the first call


def test_each_real_drop_is_counted():
    bridge = connected_bridge()
    bridge.on_disconnect(None, None, None, KEEPALIVE, None)
    bridge.on_connect(FakeClient(), None, None, OK, None)
    bridge.on_disconnect(None, None, None, KEEPALIVE, None)
    assert bridge.disconnects == 2


def test_own_shutdown_is_not_counted():
    bridge = connected_bridge()
    bridge.stopping.set()
    bridge.on_disconnect(None, None, None, "Normal disconnection", None)
    assert bridge.disconnects == 0
    assert not bridge.connected
