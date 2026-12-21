"""A Tuya device that answers on a real socket, for tests."""

import asyncio
import hmac
import json
from contextlib import suppress
from hashlib import sha256

from custom_components.localtuya.core.pytuya import parser
from custom_components.localtuya.core.pytuya.cipher import AESCipher
from custom_components.localtuya.core.pytuya.const import Affix, CMDType, TuyaMessage

PORT = 6668
READ_COMMANDS = {
    CMDType.SESS_KEY_NEG_START,
    CMDType.SESS_KEY_NEG_FINISH,
    CMDType.DP_QUERY,
    CMDType.DP_QUERY_NEW,
    CMDType.HEART_BEAT,
}
REMOTE_NONCE = b"fedcba9876543210"


class FakeDevice:
    """Answers status queries the way a device on `version` does."""

    def __init__(
        self,
        dev_id,
        key,
        version="3.5",
        *,
        drop=0,
        silent=False,
        type_0d=False,
        hang_up_on_query=False,
        accept_any_key=False,
    ):
        self.id = dev_id
        self.key = key.encode()
        self.version = version
        self.drop = drop
        self.silent = silent
        self.type_0d = type_0d
        self.hang_up_on_query = hang_up_on_query
        self.accept_any_key = accept_any_key
        self.commands = []
        self.connections = 0
        self.open_now = 0
        self.most_open = 0
        self._server = None
        self._writers = set()

    async def start(self, host):
        self._server = await asyncio.start_server(self._serve, host, PORT)
        return self

    async def stop(self):
        if self._server:
            self._server.close()
            self._server = None
        for writer in list(self._writers):
            writer.close()
        await asyncio.sleep(0)

    async def _serve(self, reader, writer):
        self.connections += 1
        self.open_now += 1
        self.most_open = max(self.most_open, self.open_now)
        self._writers.add(writer)
        session = {"key": self.key}
        try:
            while data := await reader.read(4096):
                while data:
                    header = parser.parse_header(data)
                    packet, data = (
                        data[: header.total_length],
                        data[header.total_length :],
                    )
                    self.commands.append(CMDType(header.cmd))
                    if self.silent:
                        continue
                    if self.drop:
                        self.drop -= 1
                        return
                    if self.hang_up_on_query and header.cmd == CMDType.DP_QUERY_NEW:
                        return
                    if reply := self._reply(packet, session):
                        writer.write(reply)
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            self.open_now -= 1
            self._writers.discard(writer)
            writer.close()

    def _reply(self, packet, session):
        secure = float(self.version) >= 3.4
        msg = parser.unpack_message(
            packet, hmac_key=session["key"] if secure else None, no_retcode=True
        )
        if msg.cmd == CMDType.SESS_KEY_NEG_START:
            nonce = msg.payload
            if self.version == "3.4":
                try:
                    nonce = AESCipher(self.key).decrypt(nonce, False, False)
                except Exception:  # pylint: disable=broad-except
                    nonce = b""
            session["local"] = nonce
            return self._pack(
                msg.seqno,
                CMDType.SESS_KEY_NEG_RESP,
                REMOTE_NONCE + self._sign(nonce),
                self.key,
            )
        if msg.cmd == CMDType.SESS_KEY_NEG_FINISH:
            proof = msg.payload
            if self.version == "3.4":
                with suppress(Exception):
                    proof = AESCipher(self.key).decrypt(proof, False, False)
            if not self.accept_any_key and proof != self._sign(REMOTE_NONCE):
                raise ConnectionError("wrong key")
            mixed = bytes(a ^ b for a, b in zip(session["local"], REMOTE_NONCE))
            if len(mixed) != 16:
                return None
            cipher = AESCipher(self.key)
            session["key"] = (
                cipher.encrypt(mixed, False, pad=False)
                if self.version == "3.4"
                else cipher.encrypt(mixed, False, pad=False, iv=session["local"][:12])[
                    12:28
                ]
            )
            return None
        if msg.cmd == CMDType.HEART_BEAT:
            return self._pack(msg.seqno, msg.cmd, b"", session["key"])
        if self.type_0d and msg.cmd == CMDType.DP_QUERY:
            refusal = b"json obj data unvalid"  # codespell:ignore
            return self._pack(msg.seqno, msg.cmd, refusal, session["key"])
        status = json.dumps({"devId": self.id, "dps": {"1": "stop", "2": 40}}).encode()
        return self._pack(msg.seqno, msg.cmd, status, session["key"])

    def _sign(self, nonce):
        return hmac.new(self.key, nonce, sha256).digest()

    def _pack(self, seqno, cmd, payload, key):
        if self.version == "3.5":
            msg = TuyaMessage(
                seqno, cmd, 0, payload, 0, True, Affix.prefix_6699.value, True
            )
            return parser.pack_message(msg, hmac_key=key)
        if self.version != "3.1" and (payload or self.version == "3.4"):
            payload = AESCipher(key).encrypt(payload, False)
        msg = TuyaMessage(seqno, cmd, 0, b"\0\0\0\0" + payload, 0)
        return parser.pack_message(msg, hmac_key=key if self.version == "3.4" else None)
