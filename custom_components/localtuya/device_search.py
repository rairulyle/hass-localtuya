"""Search for configured devices that no longer answer at their stored address."""

from __future__ import annotations

import asyncio
import copy
import logging
import time
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import timedelta
from ipaddress import AddressValueError, IPv4Address, IPv4Network
from time import monotonic
from typing import TYPE_CHECKING

from homeassistant.config_entries import ConfigEntry, ConfigEntryState
from homeassistant.const import CONF_DEVICES, CONF_HOST
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.event import async_track_time_interval

from .const import (
    ATTR_UPDATED_AT,
    CONF_GATEWAY_ID,
    CONF_NODE_ID,
    CONF_PRODUCT_KEY,
    DATA_DISCOVERY,
    DOMAIN,
)
from .core.pytuya import connect as pytuya_connect
from .discovery import async_enabled_interfaces

if TYPE_CHECKING:
    from .coordinator import TuyaDevice

_LOGGER = logging.getLogger(__name__)

DATA_SEARCH_LOCK = "device_search_lock"
DATA_TAKEOVERS = "address_takeovers"

TUYA_PORT = 6668
CHECK_INTERVAL = timedelta(seconds=30)
MISSING_AFTER = 2 * 60
FIRST_RETRY = 10 * 60
NEXT_RETRIES = 30 * 60
REFUSED_RETRY = 6 * 60 * 60
TAKEOVER_PAUSE = 30 * 60

PORT_TIMEOUT = 1
MAX_CONNECTIONS = 32
HANDSHAKE_TIMEOUT = 12
HANDSHAKE_ATTEMPTS = 3
RETRY_PAUSE = 1
CLOSE_PAUSE = 0.2
ANSWER_TIME = 10


@callback
def async_save_addresses(
    hass: HomeAssistant,
    entry: ConfigEntry,
    addresses: dict[str, str],
    product_key: str | None = None,
) -> None:
    """Store new device addresses in one update, which reloads the entry once."""
    data = copy.deepcopy(dict(entry.data))
    devices: dict[str, dict] = data[CONF_DEVICES]
    parents = {
        dev_id: conf[CONF_HOST]
        for dev_id, conf in devices.items()
        if not conf.get(CONF_NODE_ID)
    }
    moves = addresses | _displaced(parents, addresses)

    changed = False
    for dev_id, conf in devices.items():
        source = dev_id
        if source not in moves and conf.get(CONF_NODE_ID):
            source = conf.get(CONF_GATEWAY_ID)
        if source not in moves:
            continue
        new = {CONF_HOST: moves[source]}
        if product_key and source in addresses and conf.get(CONF_PRODUCT_KEY):
            new[CONF_PRODUCT_KEY] = product_key
        if any(conf.get(key) != value for key, value in new.items()):
            conf.update(new)
            changed = True

    if changed:
        data[ATTR_UPDATED_AT] = str(int(time.time() * 1000))
        hass.config_entries.async_update_entry(entry, data=data)


@callback
def async_accept_address(
    hass: HomeAssistant,
    entry: ConfigEntry,
    dev_id: str,
    address: str,
    announced: dict[str, dict],
) -> bool:
    """
    Return whether to follow the announcement of a device.

    When two devices announce one address, following both would move them back and
    forth, with a reload each time. So a device that is connected or announced there
    keeps its address, and otherwise a device can take the address of another one
    once in a while. The search settles the rest, it asks for proof of the key.
    """
    devices: dict[str, dict] = entry.data[CONF_DEVICES]
    own = {
        key
        for key, conf in devices.items()
        if dev_id in (key, conf.get(CONF_GATEWAY_ID))
    }
    if all(devices[key][CONF_HOST] == address for key in own):
        return True
    if any(
        dev._device_config.host == address and dev.id not in own
        for dev in _online_devices(hass)
    ):
        return False
    holders = [
        key
        for key, conf in devices.items()
        if key not in own and conf[CONF_HOST] == address
    ]
    if not holders:
        return True
    if any(announced.get(key, {}).get("ip") == address for key in holders):
        return False
    takeovers = hass.data[DOMAIN].setdefault(DATA_TAKEOVERS, {})
    if monotonic() < takeovers.get((dev_id, address), 0):
        return False
    takeovers[dev_id, address] = monotonic() + TAKEOVER_PAUSE
    return True


def _displaced(parents: dict[str, str], addresses: dict[str, str]) -> dict[str, str]:
    """
    Give devices whose address turned out to belong to another one a freed address.

    Runtime devices are keyed by address, so two devices on one address would hide
    each other. The freed address is right for a swap, and a placeholder otherwise.
    """
    staying = {k: host for k, host in parents.items() if k not in addresses}
    taken = set(addresses.values())
    displaced = [dev_id for dev_id, host in staying.items() if host in taken]
    freed = {parents[dev_id] for dev_id in addresses if dev_id in parents}
    freed -= taken | set(staying.values())
    return dict(zip(displaced, sorted(freed)))


@dataclass
class _Missing:
    """What is known about a device that is not connected."""

    since: float
    next_search: float
    searches: int = 0
    # Something at the stored address refuses the key, and no search found the device.
    refused_until: float = 0


class DeviceSearch:
    """Finds the new address of devices that stay unreachable."""

    def __init__(
        self, hass: HomeAssistant, entry: ConfigEntry, devices: list[TuyaDevice]
    ) -> None:
        """Initialize the search for the devices that have their own connection."""
        self._hass = hass
        self._entry = entry
        self._devices = [
            dev
            for dev in devices
            if not dev._device_config.node_id and not dev._device_config.sleep_time
        ]
        self._missing: dict[str, _Missing] = {}
        self._limit = asyncio.Semaphore(MAX_CONNECTIONS)
        self._task: asyncio.Task | None = None
        self._unsub = None

    @callback
    def async_start(self) -> None:
        """Watch the devices until the entry unloads or Home Assistant stops."""
        self._unsub = async_track_time_interval(
            self._hass, self.async_check, CHECK_INTERVAL, cancel_on_shutdown=True
        )
        self._entry.async_on_unload(self.async_stop)

    async def async_stop(self) -> None:
        """Stop watching, and wait for a running search to end."""
        if self._unsub:
            self._unsub()
            self._unsub = None
        if self._task and not self._task.done():
            self._task.cancel()
            await asyncio.wait({self._task})

    @callback
    def async_check(self, _now=None) -> None:
        """Start a search when a device has been unreachable for long enough."""
        now = monotonic()
        for dev in self._devices:
            if dev.is_closing or _is_online(dev):
                self._missing.pop(dev.id, None)
            elif dev.id not in self._missing:
                self._missing[dev.id] = _Missing(now, now + MISSING_AFTER)

        if self._task and not self._task.done():
            return
        if any(state.next_search <= now for state in self._missing.values()):
            # A background task of the entry is canceled when the entry unloads.
            self._task = self._entry.async_create_background_task(
                self._hass, self._search(), "localtuya-device-search"
            )

    async def _search(self) -> None:
        """Look for every device that is missing, and save what was found."""
        lock = self._hass.data[DOMAIN].setdefault(DATA_SEARCH_LOCK, asyncio.Lock())
        async with lock:
            now = monotonic()
            devices = [
                dev
                for dev in self._devices
                if (state := self._missing.get(dev.id))
                and state.since + MISSING_AFTER <= now
            ]
            for dev in devices:
                state = self._missing[dev.id]
                state.searches += 1
                delay = FIRST_RETRY if state.searches == 1 else NEXT_RETRIES
                state.next_search = now + delay
            try:
                await self._ask(devices)
                devices = [dev for dev in devices if not _is_online(dev)]
                async with self._reconnects_paused():
                    located, scanned = await self._locate(devices)
            except Exception:  # pylint: disable=broad-except
                _LOGGER.exception("Search for missing devices failed")
                return

        moved = {
            dev.id: located[dev.id]
            for dev in devices
            if located.get(dev.id, dev._device_config.host) != dev._device_config.host
        }
        if not moved:
            if scanned and not located:
                names = ", ".join(dev.friendly_name for dev in devices)
                _LOGGER.info("Search found nothing for: %s", names)
            return
        if self._entry.state is not ConfigEntryState.LOADED:
            return
        for dev in devices:
            if host := moved.get(dev.id):
                _LOGGER.info("%s found at a new address: %s", dev.friendly_name, host)
        async_save_addresses(self._hass, self._entry, moved)

    async def _ask(self, devices: list[TuyaDevice]) -> None:
        """
        Give the devices time to answer a request to announce themselves.

        An answer with a new address reloads the entry, which cancels this search.
        """
        discovery = self._hass.data[DOMAIN].get(DATA_DISCOVERY)
        if discovery and await discovery.async_request(self._hass):
            # An earlier announcement doesn't tell where a device is now.
            for dev in devices:
                discovery.devices.pop(dev.id, None)
            await asyncio.sleep(ANSWER_TIME)

    async def _locate(self, devices: list[TuyaDevice]) -> tuple[dict[str, str], bool]:
        """Return the addresses of the devices, and whether the network was scanned."""
        stored = {dev.id: dev._device_config.host for dev in devices}
        discovery = self._hass.data[DOMAIN].get(DATA_DISCOVERY)
        broadcasts = {
            dev_id: found.get("ip")
            for dev_id, found in (discovery.devices if discovery else {}).items()
        }
        # Swapped devices are at each other's stored address, no scan needed for them.
        answering = await self._open_hosts(set(stored.values()) - self._busy_hosts())
        located = await self._identify(answering, devices)

        def _refuses_key(dev: TuyaDevice) -> bool:
            host = stored[dev.id]
            others = {ip for dev_id, ip in broadcasts.items() if dev_id != dev.id}
            return host in answering and host not in others | set(located.values())

        wanted = []
        for dev in devices:
            if dev.id in located:
                continue
            state = self._missing.get(dev.id)
            at_home = broadcasts.get(dev.id) == stored[dev.id]
            refused = state and monotonic() < state.refused_until
            if _refuses_key(dev) and (at_home or refused):
                continue
            wanted.append(dev)
        if not wanted:
            return located, False

        hosts = await self._hosts_to_search(wanted) - answering - self._busy_hosts()
        found = await self._open_hosts(hosts)
        located |= await self._identify(found, wanted)

        for dev in wanted:
            if state := self._missing.get(dev.id):
                refused = dev.id not in located and _refuses_key(dev)
                state.refused_until = monotonic() + REFUSED_RETRY if refused else 0
        return located, True

    async def _identify(
        self, hosts: set[str], devices: list[TuyaDevice]
    ) -> dict[str, str]:
        """Return which of the devices proved to be at which of the hosts."""
        located: dict[str, str] = {}

        async def _try_host(host: str) -> None:
            async with self._limit:
                for attempt in range(HANDSHAKE_ATTEMPTS):
                    if attempt:
                        await asyncio.sleep(RETRY_PAUSE)
                    for dev in devices:
                        if host in self._busy_hosts():
                            return
                        if dev.id in located or _is_online(dev):
                            continue
                        if await _is_device_at(dev, host):
                            located[dev.id] = host
                            return

        await asyncio.gather(*(_try_host(host) for host in sorted(hosts)))
        return located

    @asynccontextmanager
    async def _reconnects_paused(self):
        """Keep our own reconnects away, a device may refuse a second connection."""
        devices = [dev for dev in self._devices if not _is_online(dev)]
        try:
            await asyncio.gather(*(dev.pause_reconnect() for dev in devices))
            # What is still connected holds the only connection of another device.
            await asyncio.gather(
                *(
                    dev._interface.close()
                    for dev in devices
                    if dev.connected and not _is_online(dev)
                )
            )
            yield
        finally:
            for dev in devices:
                dev.resume_reconnect()

    async def _open_hosts(self, hosts: set[str]) -> set[str]:
        """Return the hosts that accept connections on the Tuya port."""

        async def _is_open(host: str) -> bool:
            async with self._limit:
                try:
                    async with asyncio.timeout(PORT_TIMEOUT):
                        _, writer = await asyncio.open_connection(host, TUYA_PORT)
                except OSError:
                    return False
                writer.close()
                with suppress(OSError):
                    async with asyncio.timeout(PORT_TIMEOUT):
                        await writer.wait_closed()
                return True

        hosts = sorted(hosts)
        is_open = await asyncio.gather(*(_is_open(host) for host in hosts))
        return {host for host, answered in zip(hosts, is_open) if answered}

    async def _hosts_to_search(self, devices: list[TuyaDevice]) -> set[str]:
        """Return the addresses near Home Assistant where the devices may be."""
        known = []
        for dev in devices:
            with suppress(AddressValueError):
                known.append(IPv4Address(dev._device_config.host))

        hosts: set[str] = set()
        for own in await async_enabled_interfaces(self._hass):
            networks = {own.network}
            if own.network.prefixlen < 24:
                networks = {
                    IPv4Network(f"{address}/24", strict=False)
                    for address in known
                    if address in own.network
                }
            hosts |= {str(host) for net in networks for host in net.hosts()}
            hosts.discard(str(own.ip))
        return hosts

    def _busy_hosts(self) -> set[str]:
        """Return the addresses where a LocalTuya device is connected right now."""
        return {dev._device_config.host for dev in _online_devices(self._hass)}


def _online_devices(hass: HomeAssistant) -> list[TuyaDevice]:
    """Return the devices of all entries that are connected right now."""
    return [
        dev
        for entry in hass.config_entries.async_entries(DOMAIN)
        if (data := hass.data[DOMAIN].get(entry.entry_id))
        for dev in data.devices.values()
        if _is_online(dev)
    ]


def _is_online(dev: TuyaDevice) -> bool:
    """Return whether the device is connected, and is not another one in its place."""
    if not dev.connected or dev.is_connecting:
        return False
    # A connection also survives a key exchange that failed, or an unreadable status.
    if dev._interface.version < 3.4:
        return not dev._interface.status_of_other_device
    return dev._interface.session_key_verified


async def _is_device_at(dev: TuyaDevice, host: str) -> bool:
    """Return whether the host proves to be the device. Only reads from it."""
    protocol = None
    is_device = False
    try:
        async with asyncio.timeout(HANDSHAKE_TIMEOUT):
            protocol = await pytuya_connect(
                host,
                dev.id,
                dev.local_key,
                float(dev._device_config.protocol_version),
                False,
            )
            is_device = await protocol.verify_identity()
    except asyncio.CancelledError:
        # pytuya also cancels its own waiters when the other side hangs up.
        pass
    except Exception as ex:  # pylint: disable=broad-except
        _LOGGER.debug("%s is not at %s: %s", dev.friendly_name, host, type(ex).__name__)
    finally:
        if protocol:
            await protocol.close()
            # A device needs a moment before it accepts the next connection.
            await asyncio.sleep(CLOSE_PAUSE)

    # pytuya swallows cancellation in places, the search still has to stop.
    if asyncio.current_task().cancelling():
        raise asyncio.CancelledError
    # The key exchange is proof enough, also when the status query then fails.
    return is_device or bool(protocol and protocol.session_key_verified)
