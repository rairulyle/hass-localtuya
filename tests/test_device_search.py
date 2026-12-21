"""Tests for finding devices that changed address."""

import asyncio
import json
import logging
import os
import socket
from contextlib import asynccontextmanager
from datetime import timedelta
from unittest.mock import AsyncMock, Mock

import pytest
from homeassistant import loader
from homeassistant.components import network
from homeassistant.config_entries import ConfigEntries, ConfigEntry, ConfigEntryState
from homeassistant.core import HomeAssistant
from homeassistant.helpers import (
    area_registry,
    category_registry,
    device_registry,
    entity_registry,
    floor_registry,
    frame,
    issue_registry,
    label_registry,
)

import custom_components.localtuya as localtuya
from custom_components.localtuya import device_search, discovery
from custom_components.localtuya.const import DATA_DISCOVERY, DOMAIN
from custom_components.localtuya.core import pytuya
from custom_components.localtuya.device_search import DeviceSearch
from custom_components.localtuya.discovery import TuyaDiscovery

from . import create_entry
from .fake_device import PORT, READ_COMMANDS, FakeAnnouncer, FakeDevice

# The other tests replace these for the whole run.
REAL_CREATE_TASK = asyncio.create_task
REAL_GET_RUNNING_LOOP = asyncio.get_running_loop
REAL_DISCOVERY_START = TuyaDiscovery.start

# Test runs can happen side by side on one machine.
NET = f"127.7.{os.getpid() % 250 + 1}"
OLD, NEW, THIRD = f"{NET}.10", f"{NET}.20", f"{NET}.30"
ID_A, ID_B, ID_C = "device-a", "device-b", "device-c"
KEY_A, KEY_B, KEY_C = "aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb", "cccccccccccccccc"
MINUTE = 60


def device(dev_id, key, host, version="3.5", **extra):
    return {
        "host": host,
        "device_id": dev_id,
        "protocol_version": version,
        "local_key": key,
        "friendly_name": dev_id,
        "entities": [],
        **extra,
    }


class Setup:
    """A running LocalTuya entry with a clock that the test controls."""

    def __init__(self, hass, entry):
        self.hass = hass
        self.entry = entry
        self.now = 1000.0
        self.reloads = 0
        self.scans = []
        self.searches = []

    @property
    def search(self) -> DeviceSearch:
        return self.searches[-1]

    @property
    def devices(self):
        return self.hass.data[DOMAIN][self.entry.entry_id].devices

    def host(self, dev_id):
        return self.entry.data["devices"][dev_id]["host"]

    async def settle(self):
        """Wait for the search, and for a reload that it caused."""
        for _ in range(3):
            if task := self.search._task:
                await asyncio.wait({task}, timeout=30)
            await self.hass.async_block_till_done()

    async def advance(self, seconds):
        self.now += seconds
        self.search.async_check()
        await self.settle()

    async def go_missing(self):
        """Notice the missing devices, then let the two minutes pass."""
        self.search.async_check()
        await self.advance(2 * MINUTE)

    async def connection_attempted(self, dev_id):
        """Wait for the first connection attempt of the device to end."""
        async with asyncio.timeout(10):
            dev = self.devices[self.host(dev_id)]
            while dev.is_connecting or not (dev.connected or dev._task_reconnect):
                await asyncio.sleep(0.01)

    async def connected(self, *dev_ids):
        async with asyncio.timeout(10):
            while not all(
                self.devices[self.host(dev_id)].connected
                and not self.devices[self.host(dev_id)].is_connecting
                for dev_id in dev_ids
            ):
                await asyncio.sleep(0.01)


@pytest.fixture(autouse=True)
def real_asyncio(monkeypatch):
    monkeypatch.setattr(asyncio, "create_task", REAL_CREATE_TASK)
    monkeypatch.setattr(asyncio, "get_running_loop", REAL_GET_RUNNING_LOOP)


@pytest.fixture
def localtuya_with(tmp_path, monkeypatch):
    """Return a context manager that sets up an entry with the given devices."""

    monkeypatch.setattr(device_search, "RETRY_PAUSE", 0.01)
    monkeypatch.setattr(TuyaDiscovery, "start", AsyncMock())

    @asynccontextmanager
    async def _setup(*configs, prefix=24):
        hass = HomeAssistant(str(tmp_path))
        loader.async_setup(hass)
        hass.config_entries = ConfigEntries(hass, {})
        # Required by newer Home Assistant versions, unknown to older ones.
        for helper in (device_registry, frame):
            if helper_setup := getattr(helper, "async_setup", None):
                helper_setup(hass)
        await asyncio.gather(
            hass.config_entries.async_initialize(),
            *(
                registry.async_load(hass)
                for registry in (
                    area_registry,
                    category_registry,
                    device_registry,
                    entity_registry,
                    floor_registry,
                    issue_registry,
                    label_registry,
                )
            ),
        )
        entry_data = create_entry({conf["device_id"]: conf for conf in configs})
        entry_data |= {"domain": DOMAIN, "version": 4, "discovery_keys": {}}
        entry_data["data"] |= {
            "region": "eu",
            "client_id": "",
            "client_secret": "",
            "user_id": "",
            "no_cloud": True,
        }
        entry = ConfigEntry(**entry_data)
        setup = Setup(hass, entry)

        monkeypatch.setattr(device_search, "monotonic", lambda: setup.now)
        monkeypatch.setattr(
            network,
            "async_get_adapters",
            AsyncMock(
                return_value=[
                    {
                        "enabled": True,
                        "ipv4": [{"address": f"{NET}.1", "network_prefix": prefix}],
                    },
                    {
                        "enabled": False,
                        "ipv4": [{"address": "127.0.99.1", "network_prefix": 24}],
                    },
                ]
            ),
        )

        start, reload = DeviceSearch.async_start, hass.config_entries.async_reload
        open_hosts = DeviceSearch._open_hosts

        def _start(self):
            setup.searches.append(self)
            return start(self)

        async def _reload(entry_id):
            setup.reloads += 1
            return await reload(entry_id)

        async def _open_hosts(self, hosts):
            hosts = set(hosts)
            if len(hosts) > 100:
                setup.scans.append(setup.now)
            return await open_hosts(self, hosts)

        monkeypatch.setattr(DeviceSearch, "async_start", _start)
        monkeypatch.setattr(DeviceSearch, "_open_hosts", _open_hosts)
        hass.config_entries.async_reload = _reload
        hass.config_entries.async_forward_entry_setups = AsyncMock()
        hass.config_entries.async_unload_platforms = AsyncMock(return_value=True)

        await localtuya.async_setup(hass, {})
        hass.config.components.add(DOMAIN)
        hass.config_entries._entries[entry.entry_id] = entry
        assert await hass.config_entries.async_setup(entry.entry_id)
        try:
            yield setup
        finally:
            await hass.config_entries.async_unload(entry.entry_id)
            await hass.async_stop(force=True)

    return _setup


@pytest.fixture
async def on_network():
    """Put fake devices on the network, and take them off after the test."""
    fake_devices = []

    async def _start(host, fake: FakeDevice):
        fake_devices.append(fake)
        return await fake.start(host)

    yield _start
    await asyncio.gather(*(fake.stop() for fake in fake_devices))


@pytest.mark.parametrize("version", ["3.1", "3.3", "3.4", "3.5"])
async def test_missing_device_is_found_without_a_broadcast(
    localtuya_with, on_network, version
):
    await on_network(NEW, FakeDevice(ID_A, KEY_A, version))
    async with localtuya_with(device(ID_A, KEY_A, OLD, version)) as setup:
        await setup.go_missing()

        assert setup.host(ID_A) == NEW
        assert setup.reloads == 1
        await setup.connected(ID_A)


async def test_device_is_not_searched_before_two_minutes(localtuya_with, on_network):
    await on_network(NEW, FakeDevice(ID_A, KEY_A))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        setup.search.async_check()
        await setup.advance(2 * MINUTE - 1)

        assert setup.scans == []
        assert setup.host(ID_A) == OLD


async def test_connected_device_is_never_searched(localtuya_with, on_network):
    await on_network(OLD, FakeDevice(ID_A, KEY_A))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await setup.connected(ID_A)
        await setup.go_missing()

        assert setup.scans == []


@pytest.mark.parametrize("version", ["3.1", "3.3", "3.4", "3.5"])
async def test_open_port_of_another_device_is_rejected(
    localtuya_with, on_network, version
):
    other = await on_network(NEW, FakeDevice(ID_B, KEY_B, version))
    async with localtuya_with(device(ID_A, KEY_A, OLD, version)) as setup:
        await setup.go_missing()

        assert other.commands
        assert setup.host(ID_A) == OLD
        assert setup.reloads == 0


async def test_open_port_that_never_answers_is_rejected(
    localtuya_with, on_network, monkeypatch
):
    monkeypatch.setattr(device_search, "HANDSHAKE_TIMEOUT", 0.1)
    await on_network(NEW, FakeDevice(ID_B, KEY_B, silent=True))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await setup.go_missing()

        assert setup.host(ID_A) == OLD
        assert setup.reloads == 0


@pytest.mark.parametrize("version", ["3.1", "3.3", "3.4", "3.5"])
async def test_swapped_devices_are_corrected_with_one_reload(
    localtuya_with, on_network, version
):
    fake_a = await on_network(NEW, FakeDevice(ID_A, KEY_A, version))
    fake_b = await on_network(OLD, FakeDevice(ID_B, KEY_B, version))
    async with localtuya_with(
        device(ID_A, KEY_A, OLD, version), device(ID_B, KEY_B, NEW, version)
    ) as setup:
        await setup.go_missing()

        assert (setup.host(ID_A), setup.host(ID_B)) == (NEW, OLD)
        assert setup.reloads == 1
        assert set(setup.devices) == {OLD, NEW}
        await setup.connected(ID_A, ID_B)
        assert setup.devices[NEW].id == ID_A
        assert setup.devices[OLD].id == ID_B
    assert fake_a.most_open == fake_b.most_open == 1


async def test_swapped_devices_that_accept_any_key_are_corrected(
    localtuya_with, on_network
):
    await on_network(NEW, FakeDevice(ID_A, KEY_A, accept_any_key=True))
    await on_network(OLD, FakeDevice(ID_B, KEY_B, accept_any_key=True))
    async with localtuya_with(
        device(ID_A, KEY_A, OLD), device(ID_B, KEY_B, NEW)
    ) as setup:
        await setup.go_missing()

        assert (setup.host(ID_A), setup.host(ID_B)) == (NEW, OLD)
        assert setup.reloads == 1


@pytest.mark.parametrize("version", ["3.1", "3.3", "3.4", "3.5"])
async def test_device_whose_address_was_taken_is_found(
    localtuya_with, on_network, version
):
    await on_network(OLD, FakeDevice(ID_B, KEY_B, version))
    await on_network(NEW, FakeDevice(ID_A, KEY_A, version))
    async with localtuya_with(device(ID_A, KEY_A, OLD, version)) as setup:
        await setup.connection_attempted(ID_A)
        await setup.go_missing()

        assert setup.host(ID_A) == NEW
        assert setup.reloads == 1


@pytest.mark.parametrize("version", ["3.1", "3.3"])
async def test_connected_device_without_a_status_is_never_searched(
    localtuya_with, on_network, version
):
    fake = await on_network(OLD, FakeDevice(ID_A, KEY_A, version, no_status=True))
    async with localtuya_with(device(ID_A, KEY_A, OLD, version)) as setup:
        await setup.connected(ID_A)
        await setup.go_missing()

        assert setup.scans == []
        assert fake.connections == 1


@pytest.mark.parametrize("version", ["3.1", "3.3"])
async def test_connected_device_that_only_pushes_its_status_is_never_searched(
    localtuya_with, on_network, version
):
    fake = await on_network(OLD, FakeDevice(ID_A, KEY_A, version, only_pushes=True))
    async with localtuya_with(device(ID_A, KEY_A, OLD, version)) as setup:
        await setup.connected(ID_A)
        assert setup.devices[OLD]._status
        await setup.go_missing()

        assert setup.scans == []
        assert fake.connections == 1


async def test_failing_search_keeps_the_pause_between_searches(
    localtuya_with, monkeypatch, caplog
):
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        locate = AsyncMock(side_effect=RuntimeError("broken"))
        monkeypatch.setattr(DeviceSearch, "_locate", locate)
        await setup.go_missing()
        for _ in range(2 * 9):
            await setup.advance(MINUTE / 2)
        assert locate.await_count == 1

        await setup.advance(MINUTE)
        assert locate.await_count == 2
    assert "broken" in caplog.text


async def test_one_search_covers_all_missing_devices(localtuya_with, on_network):
    await on_network(f"{NET}.21", FakeDevice(ID_A, KEY_A, "3.4"))
    await on_network(f"{NET}.22", FakeDevice(ID_B, KEY_B, "3.5"))
    async with localtuya_with(
        device(ID_A, KEY_A, OLD, "3.4"),
        device(ID_B, KEY_B, NEW, "3.5"),
        device(ID_C, KEY_C, THIRD),
    ) as setup:
        await setup.go_missing()

        assert len(setup.scans) == 1
        assert setup.reloads == 1
        assert setup.host(ID_A) == f"{NET}.21"
        assert setup.host(ID_B) == f"{NET}.22"
        assert setup.host(ID_C) == THIRD


async def test_device_that_is_off_is_searched_after_10_then_every_30_minutes(
    localtuya_with, caplog
):
    caplog.set_level(logging.INFO)
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        start = setup.now
        setup.search.async_check()
        for _ in range(2 * 80):
            await setup.advance(MINUTE / 2)

        assert [(at - start) / MINUTE for at in setup.scans] == [2, 12, 42, 72]
        found_nothing = [r for r in caplog.records if "found nothing" in r.message]
        assert len(found_nothing) == 4


async def test_address_of_a_connected_device_is_skipped(localtuya_with, on_network):
    other = await on_network(NEW, FakeDevice(ID_B, KEY_B))
    async with localtuya_with(
        device(ID_A, KEY_A, OLD), device(ID_B, KEY_B, NEW)
    ) as setup:
        await setup.connected(ID_B)
        await setup.go_missing()

        assert setup.scans
        assert other.connections == 1


@pytest.mark.parametrize(("failures", "host"), [(2, NEW), (3, OLD)])
async def test_failed_handshake_is_tried_three_times(
    localtuya_with, on_network, failures, host
):
    await on_network(NEW, FakeDevice(ID_A, KEY_A, drop=failures))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await setup.go_missing()

        assert setup.host(ID_A) == host


@pytest.mark.parametrize(
    ("version", "type_0d"),
    [("3.1", 0), ("3.2", 1), ("3.3", 0), ("3.3", 1), ("3.4", 0), ("3.5", 0)],
)
@pytest.mark.parametrize("key", [KEY_A, KEY_B])
async def test_search_never_sends_a_control_command(
    localtuya_with, on_network, version, type_0d, key
):
    fake = await on_network(NEW, FakeDevice(ID_A, key, version, type_0d=bool(type_0d)))
    async with localtuya_with(device(ID_A, KEY_A, OLD, version)) as setup:
        # Keeps the integration itself from connecting, only the search may.
        setup.hass.config_entries.async_reload = AsyncMock()
        await setup.go_missing()

        assert fake.commands
        assert set(fake.commands) <= READ_COMMANDS
        # A plain text answer of 3.1 proves the ID alone.
        found = key == KEY_A or version == "3.1"
        assert setup.host(ID_A) == (NEW if found else OLD)


async def test_unloading_during_a_search_leaves_no_task(localtuya_with, on_network):
    silent = await on_network(NEW, FakeDevice(ID_B, KEY_B, silent=True))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        setup.search.async_check()
        setup.now += 2 * MINUTE
        setup.search.async_check()
        task = setup.search._task
        async with asyncio.timeout(10):
            while not silent.commands:
                await asyncio.sleep(0.01)
        assert not task.done()

        before = REAL_GET_RUNNING_LOOP().time()
        await setup.hass.config_entries.async_unload(setup.entry.entry_id)

        assert REAL_GET_RUNNING_LOOP().time() - before < 2
        assert task.done()
        names = {t.get_name() for t in asyncio.all_tasks() if not t.done()}
        assert not [name for name in names if "localtuya" in name]
        setup.now += 60 * MINUTE
        assert setup.search._unsub is None


async def test_stopping_home_assistant_during_a_search_leaves_no_task(
    localtuya_with, on_network
):
    silent = await on_network(NEW, FakeDevice(ID_B, KEY_B, silent=True))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        setup.search.async_check()
        setup.now += 2 * MINUTE
        setup.search.async_check()
        async with asyncio.timeout(10):
            while not silent.commands:
                await asyncio.sleep(0.01)

        await setup.hass.async_stop(force=True)

        assert setup.search._task.done()


async def test_paired_again_device_is_left_to_the_key_refresh(
    localtuya_with, on_network, caplog
):
    caplog.set_level(logging.INFO)
    await on_network(OLD, FakeDevice(ID_A, KEY_B))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await setup.go_missing()
        first = len(setup.scans)
        for _ in range(3):
            await setup.advance(30 * MINUTE)

        assert first <= 1
        assert len(setup.scans) == first
        assert setup.host(ID_A) == OLD
        assert setup.reloads == 0


async def test_paired_again_device_that_still_broadcasts_is_not_searched(
    localtuya_with, on_network
):
    await on_network(OLD, FakeDevice(ID_A, KEY_B, "3.4"))
    async with localtuya_with(device(ID_A, KEY_A, OLD, "3.4")) as setup:
        setup.hass.data[DOMAIN][DATA_DISCOVERY].device_found(
            {"gwId": ID_A, "ip": OLD, "productKey": "p"}
        )
        await setup.go_missing()

        assert setup.scans == []


async def test_address_taken_by_a_known_other_device_does_not_stop_the_search(
    localtuya_with, on_network
):
    await on_network(OLD, FakeDevice(ID_B, KEY_B))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        setup.hass.data[DOMAIN][DATA_DISCOVERY].device_found(
            {"gwId": ID_B, "ip": OLD, "productKey": "p"}
        )
        await setup.go_missing()
        await on_network(NEW, FakeDevice(ID_A, KEY_A))
        await setup.advance(10 * MINUTE)

        assert setup.host(ID_A) == NEW


async def test_device_that_hangs_up_after_the_key_exchange_is_found(
    localtuya_with, on_network
):
    fake = FakeDevice(ID_A, KEY_A, hang_up_on_query=True)
    await on_network(NEW, fake)
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await setup.go_missing()

        assert setup.host(ID_A) == NEW


async def test_search_resumes_when_the_old_address_stops_answering(
    localtuya_with, on_network
):
    stranger = await on_network(OLD, FakeDevice(ID_B, KEY_B))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await setup.go_missing()
        await stranger.stop()
        await on_network(NEW, FakeDevice(ID_A, KEY_A))
        await setup.advance(30 * MINUTE)

        assert setup.host(ID_A) == NEW


async def test_refused_address_does_not_stop_the_search_for_good(
    localtuya_with, on_network
):
    await on_network(OLD, FakeDevice(ID_B, KEY_B))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await setup.go_missing()
        await on_network(NEW, FakeDevice(ID_A, KEY_A))
        await setup.advance(3 * 60 * MINUTE)
        assert setup.host(ID_A) == OLD
        await setup.advance(3 * 60 * MINUTE)

        assert setup.host(ID_A) == NEW


async def test_sub_devices_and_sleeping_devices_are_not_searched(localtuya_with):
    async with localtuya_with(
        device(ID_A, KEY_A, OLD, node_id="node", gateway_id="gateway"),
        device(ID_B, KEY_B, NEW, device_sleep_time=60),
    ) as setup:
        await setup.go_missing()

        assert setup.scans == []


async def test_sub_devices_move_with_their_gateway(localtuya_with, on_network):
    await on_network(NEW, FakeDevice(ID_A, KEY_A, "3.4"))
    async with localtuya_with(
        device(ID_A, KEY_A, OLD, "3.4"),
        device(ID_B, KEY_A, OLD, "3.4", node_id="node", gateway_id=ID_A),
    ) as setup:
        await setup.go_missing()

        assert setup.host(ID_A) == setup.host(ID_B) == NEW


async def test_large_network_is_searched_only_around_the_last_address(
    localtuya_with,
):
    async with localtuya_with(device(ID_A, KEY_A, OLD), prefix=16) as setup:
        hosts = await setup.search._hosts_to_search([setup.devices[OLD]])

        assert hosts == {f"{NET}.{i}" for i in range(2, 255)}


async def test_at_most_32_connections_at_once(localtuya_with, monkeypatch):
    open_now = most = 0

    async def _slow(host, port):
        nonlocal open_now, most
        assert port == PORT
        open_now += 1
        most = max(most, open_now)
        await asyncio.sleep(0.01)
        open_now -= 1
        raise OSError

    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        monkeypatch.setattr(asyncio, "open_connection", _slow)
        await setup.go_missing()

        assert most == 32


async def test_keys_are_never_logged(localtuya_with, on_network, caplog):
    caplog.set_level(logging.DEBUG)
    await on_network(NEW, FakeDevice(ID_A, KEY_A))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await setup.go_missing()

        found = [r.message for r in caplog.records if "new address" in r.message]
        assert len(found) == 1 and NEW in found[0]
    assert KEY_A not in caplog.text


async def test_broadcast_updates_a_changed_address_once(localtuya_with):
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        found = setup.hass.data[DOMAIN][DATA_DISCOVERY].device_found
        found({"gwId": ID_A, "ip": OLD, "productKey": "p"})
        await setup.hass.async_block_till_done()
        assert setup.reloads == 0

        found({"gwId": ID_A, "ip": NEW, "productKey": "p"})
        found({"gwId": ID_A, "ip": NEW, "productKey": "p"})
        await setup.hass.async_block_till_done()
        found({"gwId": ID_A, "ip": NEW, "productKey": "p"})
        await setup.hass.async_block_till_done()

        assert setup.host(ID_A) == NEW
        assert setup.reloads == 1


async def test_broadcast_after_a_search_does_not_reload_again(
    localtuya_with, on_network
):
    await on_network(NEW, FakeDevice(ID_A, KEY_A, "3.4"))
    async with localtuya_with(device(ID_A, KEY_A, OLD, "3.4")) as setup:
        found = setup.hass.data[DOMAIN][DATA_DISCOVERY].device_found
        found({"gwId": ID_A, "ip": OLD, "productKey": "p"})
        await setup.go_missing()
        assert setup.reloads == 1
        found({"gwId": ID_A, "ip": NEW, "productKey": "p"})
        await setup.hass.async_block_till_done()

        assert setup.reloads == 1


async def test_broadcast_never_leaves_two_devices_on_one_address(localtuya_with):
    async with localtuya_with(
        device(ID_A, KEY_A, OLD), device(ID_B, KEY_B, NEW)
    ) as setup:
        found = setup.hass.data[DOMAIN][DATA_DISCOVERY].device_found
        found({"gwId": ID_A, "ip": NEW, "productKey": "p"})
        await setup.hass.async_block_till_done()

        assert (setup.host(ID_A), setup.host(ID_B)) == (NEW, OLD)
        assert set(setup.devices) == {OLD, NEW}


async def test_connected_device_keeps_its_address_in_a_conflict(
    localtuya_with, on_network
):
    await on_network(NEW, FakeDevice(ID_B, KEY_B))
    async with localtuya_with(
        device(ID_A, KEY_A, OLD), device(ID_B, KEY_B, NEW)
    ) as setup:
        await setup.connected(ID_B)
        found = setup.hass.data[DOMAIN][DATA_DISCOVERY].device_found
        for dev_id in (ID_A, ID_B) * 6:
            found({"gwId": dev_id, "ip": NEW, "productKey": "p"})
            await setup.hass.async_block_till_done()

        assert setup.reloads == 0
        assert (setup.host(ID_A), setup.host(ID_B)) == (OLD, NEW)


async def test_conflict_of_unreachable_devices_settles(localtuya_with):
    async with localtuya_with(
        device(ID_A, KEY_A, OLD), device(ID_B, KEY_B, NEW)
    ) as setup:
        found = setup.hass.data[DOMAIN][DATA_DISCOVERY].device_found
        for dev_id in (ID_A, ID_B) * 6:
            found({"gwId": dev_id, "ip": NEW, "productKey": "p"})
            await setup.hass.async_block_till_done()

        assert setup.reloads <= 1
        assert setup.host(ID_A) != setup.host(ID_B)


async def test_conflict_settles_when_announcements_are_forgotten(localtuya_with):
    """Every search forgets them, to learn where the devices are now."""
    async with localtuya_with(
        device(ID_A, KEY_A, OLD), device(ID_B, KEY_B, NEW)
    ) as setup:
        known = setup.hass.data[DOMAIN][DATA_DISCOVERY]
        for dev_id in (ID_A, ID_B) * 5:
            known.devices.clear()
            known.device_found({"gwId": dev_id, "ip": NEW, "productKey": "p"})
            await setup.hass.async_block_till_done()
            setup.now += 2 * MINUTE
        assert setup.reloads == 2

        setup.now += 30 * MINUTE
        known.devices.clear()
        known.device_found({"gwId": ID_A, "ip": NEW, "productKey": "p"})
        await setup.hass.async_block_till_done()
        assert setup.host(ID_A) == NEW


async def test_broadcasts_correct_swapped_devices(localtuya_with):
    async with localtuya_with(
        device(ID_A, KEY_A, OLD), device(ID_B, KEY_B, NEW)
    ) as setup:
        found = setup.hass.data[DOMAIN][DATA_DISCOVERY].device_found
        for at_a, at_b in [(OLD, NEW), (NEW, OLD), (NEW, OLD)]:
            found({"gwId": ID_A, "ip": at_a, "productKey": "p"})
            await setup.hass.async_block_till_done()
            found({"gwId": ID_B, "ip": at_b, "productKey": "p"})
            await setup.hass.async_block_till_done()

        assert (setup.host(ID_A), setup.host(ID_B)) == (NEW, OLD)
        assert setup.reloads == 1


@pytest.mark.parametrize("address", ["not an address", "127.0.0.300", 5])
async def test_broadcast_with_an_invalid_address_is_ignored(localtuya_with, address):
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        known = setup.hass.data[DOMAIN][DATA_DISCOVERY]
        message = json.dumps({"gwId": ID_A, "ip": address}).encode()
        for _ in range(3):
            known.datagram_received(message, (OLD, 1))
            await setup.hass.async_block_till_done()

        assert known.devices == {}
        assert setup.host(ID_A) == OLD


async def test_broadcast_without_a_product_key_updates_the_address(localtuya_with):
    async with localtuya_with(device(ID_A, KEY_A, OLD, product_key="p")) as setup:
        setup.hass.data[DOMAIN][DATA_DISCOVERY].device_found({"gwId": ID_A, "ip": NEW})
        await setup.hass.async_block_till_done()

        assert setup.host(ID_A) == NEW
        assert setup.entry.data["devices"][ID_A]["product_key"] == "p"


async def test_stored_format_only_changes_in_the_address(localtuya_with, on_network):
    await on_network(NEW, FakeDevice(ID_A, KEY_A))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        before = json.loads(json.dumps(dict(setup.entry.data)))
        await setup.go_missing()
        after = json.loads(json.dumps(dict(setup.entry.data)))

        after.pop("updated_at")
        before.pop("updated_at", None)
        before["devices"][ID_A]["host"] = NEW
        assert after == before
        assert setup.entry.version == 4


@pytest.fixture
def real_discovery(localtuya_with, monkeypatch):
    """Let discovery use real sockets, on ports of this test run alone."""
    base = 20000 + os.getpid() % 10000 * 3
    monkeypatch.setattr(TuyaDiscovery, "start", REAL_DISCOVERY_START)
    monkeypatch.setattr(discovery, "BROADCAST_PORTS", (base, base + 1))
    monkeypatch.setattr(discovery, "APP_PORT", base + 2)
    monkeypatch.setattr(localtuya, "REQUEST_INTERVAL", timedelta(seconds=0.05))
    monkeypatch.setattr(device_search, "ANSWER_TIME", 0.3)


@pytest.fixture
async def announcer(real_discovery):
    """Put devices on the network that only announce themselves when asked."""
    started = []

    async def _start(dev_id, ip, network=NET, **extra):
        started.append(fake := FakeAnnouncer(dev_id, ip, **extra))
        return await fake.start(f"{network}.255", discovery.APP_PORT)

    yield _start
    for fake in started:
        fake.stop()


async def until(condition):
    async with asyncio.timeout(10):
        while not condition():
            await asyncio.sleep(0.01)


@pytest.mark.parametrize("product_key", ["p", None])
async def test_silent_device_that_moved_is_updated_once(
    localtuya_with, announcer, product_key
):
    fake = await announcer(ID_A, NEW, product_key=product_key)
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await until(lambda: setup.host(ID_A) == NEW)
        answered = len(fake.requests)
        await until(lambda: len(fake.requests) >= answered + 5)
        await setup.settle()

        assert setup.reloads == 1
        assert setup.scans == []


async def test_silent_device_that_did_not_move_changes_nothing(
    localtuya_with, announcer
):
    fake = await announcer(ID_A, OLD)
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await until(lambda: len(fake.requests) >= 5)
        await setup.settle()

        assert ID_A in setup.hass.data[DOMAIN][DATA_DISCOVERY].devices
        assert setup.reloads == 0


async def test_request_is_a_device_info_request_with_our_address(
    localtuya_with, announcer
):
    fake = await announcer(ID_A, OLD)
    async with localtuya_with(device(ID_A, KEY_A, OLD)):
        await until(lambda: fake.requests)

    command, payload = fake.requests[0]
    assert command == 0x25
    assert payload == {"from": "app", "ip": f"{NET}.1"}


async def test_every_enabled_adapter_is_asked(localtuya_with, announcer, monkeypatch):
    other_net, disabled_net = NET.replace("127.7", "127.8"), "127.0.99"
    fakes = [
        await announcer(ID_A, OLD),
        await announcer(ID_B, NEW, other_net),
        await announcer(ID_C, THIRD, disabled_net),
    ]
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        adapters = await network.async_get_adapters(setup.hass)
        adapters[0]["ipv4"].append({"address": f"{other_net}.1", "network_prefix": 24})
        await until(lambda: len(fakes[1].requests) >= 3)

    assert fakes[0].requests
    assert fakes[1].requests[0][1]["ip"] == f"{other_net}.1"
    assert not fakes[2].requests


async def test_requests_of_apps_are_not_devices(localtuya_with, real_discovery):
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        found = setup.hass.data[DOMAIN][DATA_DISCOVERY]
        found.datagram_received(discovery.device_info_request(OLD), (OLD, 1))
        await setup.settle()

        assert found.devices == {}
        assert setup.reloads == 0


async def test_address_comes_from_the_reply_and_not_from_its_sender(
    localtuya_with, announcer
):
    """A router or a Docker bridge can replace the sender's address."""
    fake = await announcer(ID_A, NEW)
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await until(lambda: setup.host(ID_A) != OLD)

        assert fake.sender != NEW
        assert setup.host(ID_A) == NEW


async def test_app_port_in_use_leaves_the_other_ports_working(
    localtuya_with, real_discovery, on_network, caplog
):
    await on_network(THIRD, FakeDevice(ID_A, KEY_A))
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as other:
        other.bind(("0.0.0.0", discovery.APP_PORT))
        async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
            await asyncio.sleep(0.3)
            FakeAnnouncer(ID_A, NEW).announce(f"{NET}.1", discovery.BROADCAST_PORTS[1])
            await until(lambda: setup.host(ID_A) == NEW)
            await setup.go_missing()

            assert setup.host(ID_A) == THIRD

    warnings = [rec for rec in caplog.records if rec.levelno >= logging.WARNING]
    warnings = [rec for rec in warnings if rec.name.endswith("localtuya.discovery")]
    assert len(warnings) == 1
    assert str(discovery.APP_PORT) in warnings[0].getMessage()


async def test_requests_end_when_home_assistant_stops(localtuya_with, announcer):
    fake = await announcer(ID_A, OLD)
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await until(lambda: fake.requests)
        await setup.hass.async_stop(force=True)
        await asyncio.sleep(0.05)
        asked = len(fake.requests)
        await asyncio.sleep(0.3)

        assert len(fake.requests) == asked
        fake.stop()
        await asyncio.sleep(0.05)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as other:
            other.bind(("0.0.0.0", discovery.APP_PORT))


async def test_search_asks_before_it_scans(localtuya_with, announcer, monkeypatch):
    monkeypatch.setattr(localtuya, "REQUEST_INTERVAL", timedelta(hours=1))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        fake = await announcer(ID_A, NEW, delay=0.2)
        await setup.go_missing()

        assert len(fake.requests) == 1
        assert setup.host(ID_A) == NEW
        assert setup.scans == []
        assert setup.reloads == 1


async def test_search_scans_when_nothing_answers(
    localtuya_with, real_discovery, on_network
):
    await on_network(NEW, FakeDevice(ID_A, KEY_A))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        await setup.go_missing()

        assert len(setup.scans) == 1
        assert setup.host(ID_A) == NEW


async def test_old_answer_does_not_stop_the_search(
    localtuya_with, announcer, on_network
):
    """Another device took the address, and the moved device no longer answers."""
    fake = await announcer(ID_A, OLD)
    await on_network(OLD, FakeDevice(ID_B, KEY_B))
    await on_network(NEW, FakeDevice(ID_A, KEY_A))
    async with localtuya_with(device(ID_A, KEY_A, OLD)) as setup:
        known = setup.hass.data[DOMAIN][DATA_DISCOVERY].devices
        await until(lambda: ID_A in known)
        fake.stop()
        await asyncio.sleep(0.1)
        await setup.go_missing()

        assert setup.host(ID_A) == NEW
