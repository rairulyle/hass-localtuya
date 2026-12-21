"""Discovery module for Tuya devices.

based on tuya-convert.py from tuya-convert:
    https://github.com/ct-Open-Source/tuya-convert/blob/master/scripts/tuya-discovery.py

Maintained by @xZetsubou
"""

import os
import asyncio
import json
import logging
from hashlib import md5
from ipaddress import IPv4Address, IPv4Interface
from socket import inet_aton

from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from homeassistant.components import network
from homeassistant.core import HomeAssistant

from .core.pytuya import parser
from .core.pytuya.const import Affix, CMDType, TuyaMessage

_LOGGER = logging.getLogger(__name__)

UDP_KEY = md5(b"yGAdlopoPVldABfn").digest()

PREFIX_55AA_BIN = b"\x00\x00U\xaa"
PREFIX_6699_BIN = b"\x00\x00\x66\x99"
UDP_COMMAND = b"\x00\x00\x00\x00"

BROADCAST_PORTS = (6666, 6667)
APP_PORT = 7000

DEFAULT_TIMEOUT = 6.0


def device_info_request(address: str) -> bytes:
    """Return the message that asks devices to announce themselves to the address."""
    payload = json.dumps({"from": "app", "ip": address}).encode()
    msg = TuyaMessage(
        0, CMDType.REQ_DEVINFO, None, payload, 0, prefix=Affix.prefix_6699.value
    )
    return parser.pack_message(msg, hmac_key=UDP_KEY)


async def async_enabled_interfaces(hass: HomeAssistant) -> list[IPv4Interface]:
    """Return Home Assistant's own IPv4 addresses, with their networks."""
    return [
        IPv4Interface(f"{ip['address']}/{ip['network_prefix']}")
        for adapter in await network.async_get_adapters(hass)
        if adapter["enabled"]
        for ip in adapter["ipv4"]
    ]


def decrypt(msg, key):
    def _unpad(data):
        return data[: -ord(data[len(data) - 1 :])]

    cipher = Cipher(algorithms.AES(key), modes.ECB(), default_backend())
    decryptor = cipher.decryptor()
    return _unpad(decryptor.update(msg) + decryptor.finalize()).decode()


def decrypt_udp(message):
    """Decrypt encrypted UDP broadcasts."""
    if message[:4] == PREFIX_55AA_BIN:
        payload = message[20:-8]
        if message[8:12] == UDP_COMMAND:
            return payload
        return decrypt(payload, UDP_KEY)
    if message[:4] == PREFIX_6699_BIN:
        unpacked = parser.unpack_message(message, hmac_key=UDP_KEY, no_retcode=None)
        payload = unpacked.payload.decode()
        # app sometimes has extra bytes at the end
        while payload[-1] == chr(0):
            payload = payload[:-1]
        return payload
    return decrypt(message, UDP_KEY)


class TuyaDiscovery(asyncio.DatagramProtocol):
    """Datagram handler listening for Tuya broadcast messages."""

    def __init__(self, callback=None):
        """Initialize a new BaseDiscovery."""
        self.devices = {}
        self._listeners = []
        self._app_transport = None
        self._callback = callback

    async def start(self):
        """Start discovery by listening to broadcasts."""
        self._listeners = await asyncio.gather(
            *(self._listen(port) for port in BROADCAST_PORTS)
        )
        ports = list(BROADCAST_PORTS)
        try:
            self._app_transport, _ = app_listener = await self._listen(APP_PORT)
            self._listeners.append(app_listener)
            ports.append(APP_PORT)
        except OSError as ex:
            _LOGGER.warning(
                "Devices that only announce themselves when asked can't be discovered, "
                "UDP port %s can't be opened: %s",
                APP_PORT,
                ex,
            )
        _LOGGER.debug("Listening to broadcasts on UDP ports %s", ports)

    def _listen(self, port: int):
        """Open a UDP port that other programs may listen on too."""
        op_reuse_port = {"reuse_port": True} if os.name != "nt" else {}
        return asyncio.get_running_loop().create_datagram_endpoint(
            lambda: self,
            local_addr=("0.0.0.0", port),
            allow_broadcast=True,
            **op_reuse_port,
        )

    async def async_request(self, hass: HomeAssistant) -> bool:
        """Ask devices to announce themselves, and return whether that is possible."""
        interfaces = await async_enabled_interfaces(hass)
        if not self._app_transport or self._app_transport.is_closing():
            return False
        for own in interfaces:
            if own.network.prefixlen <= 30:
                self._app_transport.sendto(
                    device_info_request(str(own.ip)),
                    (str(own.network.broadcast_address), APP_PORT),
                )
        return True

    def error_received(self, exc):
        """Handle a message that could not be sent."""
        _LOGGER.debug("Failed to ask devices to announce themselves: %s", exc)

    def close(self):
        """Stop discovery."""
        self._callback = None
        for transport, _ in self._listeners:
            transport.close()

    def datagram_received(self, data, addr):
        """Handle received broadcast message."""
        try:
            try:
                data = decrypt_udp(data)
            except Exception as ex:  # pylint: disable=broad-except
                data = data.decode()
            decoded = json.loads(data)
            self.device_found(decoded)
        except (json.JSONDecodeError, Exception) as ex:
            # _LOGGER.debug("Bordcast from app from ip: %s", addr[0])
            _LOGGER.debug(
                "Failed to decode broadcast from %r: %r [%s]", addr[0], data, ex
            )

    def device_found(self, device):
        """Discover a new device."""
        gwid, ip = device.get("gwId"), device.get("ip")
        # Requests of apps, our own included, arrive here too.
        if not gwid or not ip:
            return
        # Anyone on the network can send these, raises when it is not an address.
        IPv4Address(str(ip))
        # If device found but the ip changed.
        if gwid in self.devices and (self.devices[gwid].get("ip") != ip):
            self.devices.pop(gwid)

        if gwid not in self.devices:
            self.devices[gwid] = device
            # Sort devices by ip.
            sort_devices = sorted(
                self.devices.items(), key=lambda i: inet_aton(i[1].get("ip", "0"))
            )
            self.devices = dict(sort_devices)

            _LOGGER.debug("Discovered device: %s", device)
        if self._callback:
            self._callback(device)


async def discover():
    """Discover and return devices on local network."""
    discovery = TuyaDiscovery()
    try:
        await discovery.start()
        await asyncio.sleep(DEFAULT_TIMEOUT)
    finally:
        discovery.close()
    return discovery.devices
