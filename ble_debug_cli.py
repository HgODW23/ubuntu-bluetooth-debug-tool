#!/usr/bin/env python3
"""
BLE Debug CLI for firmware-p4 (YundroneBT-V2.0.0)

Author: Codex
Purpose:
- Scan BLE devices by prefix/address
- Connect to NUS service
- Subscribe TX notify stream
- Send V2 JSON commands to RX
- Reassemble chunked response_json frames

Usage examples:
  python3 ble_debug_cli.py scan --name-prefix yundrone-
  python3 ble_debug_cli.py shell --name-prefix yundrone-
  python3 ble_debug_cli.py send --name-prefix yundrone- --cmd link.heartbeat --args '{}'
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

try:
    from bleak import BleakClient, BleakScanner
except ModuleNotFoundError:
    print("[ERR] Missing dependency: bleak")
    print("[HINT] Install with: python3 -m pip install -r requirements.txt")
    raise


# Nordic UART Service UUIDs (must match firmware)
NUS_SERVICE_UUID = "6e400001-b5a3-f393-e0a9-e50e24dcca9e"
NUS_RX_CHAR_UUID = "6e400002-b5a3-f393-e0a9-e50e24dcca9e"  # client -> device
NUS_TX_CHAR_UUID = "6e400003-b5a3-f393-e0a9-e50e24dcca9e"  # device -> client notify

PROTOCOL_VERSION = "YundroneBT-V2.0.0"


@dataclass
class BleTarget:
    address: str
    name: str
    rssi: int


def ts() -> str:
    return datetime.now().strftime("%H:%M:%S")


def log(tag: str, text: str) -> None:
    print(f"[{ts()}] [{tag}] {text}")


def decode_payload(data: bytearray) -> str:
    try:
        return data.decode("utf-8", errors="replace").strip()
    except Exception:
        return repr(data)


class ChunkAssembler:
    """Reassembles `data.chunk.mode=response_json` envelopes to full JSON object."""

    def __init__(self) -> None:
        self._cache: dict[str, dict[str, Any]] = {}

    def feed(self, obj: dict[str, Any]) -> Optional[dict[str, Any]]:
        data = obj.get("data")
        chunk = data.get("chunk") if isinstance(data, dict) else None
        if not isinstance(chunk, dict):
            return obj

        if chunk.get("mode") != "response_json":
            return None

        req_id = str(obj.get("id", ""))
        index = int(chunk.get("index", 0))
        total = int(chunk.get("total", 0))
        payload = chunk.get("payload")
        if req_id == "" or total <= 0 or index <= 0 or index > total or not isinstance(payload, str):
            return None

        state = self._cache.setdefault(req_id, {"total": total, "parts": {}})
        if int(state.get("total", total)) != total:
            state = {"total": total, "parts": {}}
            self._cache[req_id] = state

        parts = state["parts"]
        assert isinstance(parts, dict)
        parts[index] = payload

        if len(parts) < total:
            return None

        merged = "".join(str(parts.get(i, "")) for i in range(1, total + 1))
        self._cache.pop(req_id, None)
        try:
            full = json.loads(merged)
            if isinstance(full, dict):
                return full
        except Exception:
            return None
        return None


class Session:
    """BLE connected session for V2 request/response debugging."""

    def __init__(self, client: BleakClient, verbose: bool = True) -> None:
        self.client = client
        self.verbose = verbose
        self.assembler = ChunkAssembler()
        self.req_seq = 0
        self.queues: dict[str, asyncio.Queue[dict[str, Any]]] = {}

    def _handle_notify(self, _: int, data: bytearray) -> None:
        line = decode_payload(data)
        if self.verbose:
            log("NTF", line)

        try:
            obj = json.loads(line)
            if not isinstance(obj, dict):
                return
        except Exception:
            return

        ev = self.assembler.feed(obj)
        if ev is None:
            return

        req_id = str(ev.get("id", ""))
        if req_id in self.queues:
            self.queues[req_id].put_nowait(ev)

    async def start(self) -> None:
        await self.client.start_notify(NUS_TX_CHAR_UUID, self._handle_notify)

    async def stop(self) -> None:
        try:
            await self.client.stop_notify(NUS_TX_CHAR_UUID)
        except Exception:
            pass

    async def send_request(
        self,
        cmd: str,
        args: Optional[dict[str, Any]] = None,
        timeout: float = 20.0,
    ) -> Optional[dict[str, Any]]:
        self.req_seq += 1
        req_id = f"req-{self.req_seq:04d}"
        payload: dict[str, Any] = {
            "id": req_id,
            "cmd": cmd,
            "args": args or {},
            "v": PROTOCOL_VERSION,
        }
        text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        log("TX", text)

        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.queues[req_id] = q
        try:
            await self.client.write_gatt_char(NUS_RX_CHAR_UUID, text.encode("utf-8"), response=True)

            deadline = time.monotonic() + timeout
            while True:
                remain = deadline - time.monotonic()
                if remain <= 0:
                    log("ERR", f"timeout waiting final response for {req_id}")
                    return None

                ev = await asyncio.wait_for(q.get(), timeout=remain)
                try:
                    pretty = json.dumps(ev, ensure_ascii=False)
                except Exception:
                    pretty = str(ev)
                log("EVT", pretty)

                if bool(ev.get("final", False)):
                    return ev
        finally:
            self.queues.pop(req_id, None)


async def scan_devices(timeout: float, name_prefix: str = "", limit: int = 50, adapter: str = "hci0") -> list[BleTarget]:
    devices = await BleakScanner.discover(timeout=timeout, adapter=adapter)
    out: list[BleTarget] = []
    for d in devices:
        name = d.name or ""
        if name_prefix and not name.startswith(name_prefix):
            continue
        rssi = getattr(d, "rssi", 0)
        out.append(BleTarget(address=d.address, name=name or "<unknown>", rssi=int(rssi or 0)))

    out.sort(key=lambda x: x.rssi, reverse=True)
    return out[:limit]


def print_scan(items: list[BleTarget]) -> None:
    if not items:
        log("INFO", "no devices found")
        return
    print("#  RSSI   Address             Name")
    print("-" * 60)
    for i, d in enumerate(items, 1):
        print(f"{i:2d} {d.rssi:5d}  {d.address:<18}  {d.name}")


async def choose_target(args: argparse.Namespace) -> Optional[BleTarget]:
    if args.address:
        return BleTarget(address=args.address, name=args.address, rssi=0)

    items = await scan_devices(
        timeout=args.scan_timeout,
        name_prefix=args.name_prefix,
        limit=100,
        adapter=args.adapter,
    )
    print_scan(items)
    if not items:
        return None

    if args.pick_first:
        return items[0]

    if args.pick_index > 0:
        idx = args.pick_index - 1
        if 0 <= idx < len(items):
            return items[idx]
        return None

    # Default: pick first entry.
    return items[0]


async def run_send_once(args: argparse.Namespace) -> int:
    target = await choose_target(args)
    if target is None:
        log("ERR", "target not found")
        return 2

    log("INFO", f"connecting: {target.name} ({target.address})")
    async with BleakClient(target.address, timeout=args.connect_timeout, adapter=args.adapter) as client:
        if not client.is_connected:
            log("ERR", "connect failed")
            return 3
        log("OK", "connected")

        sess = Session(client, verbose=not args.quiet)
        await sess.start()
        try:
            cmd_args: dict[str, Any] = {}
            if args.args.strip():
                loaded = json.loads(args.args)
                if not isinstance(loaded, dict):
                    log("ERR", "--args must be a JSON object")
                    return 4
                cmd_args = loaded

            final = await sess.send_request(args.cmd, cmd_args, timeout=args.timeout)
            if final is None:
                return 5
            return 0 if bool(final.get("ok", False)) else 6
        finally:
            await sess.stop()


async def run_shell(args: argparse.Namespace) -> int:
    target = await choose_target(args)
    if target is None:
        log("ERR", "target not found")
        return 2

    log("INFO", f"connecting: {target.name} ({target.address})")
    async with BleakClient(target.address, timeout=args.connect_timeout, adapter=args.adapter) as client:
        if not client.is_connected:
            log("ERR", "connect failed")
            return 3
        log("OK", "connected")

        sess = Session(client, verbose=True)
        await sess.start()
        log("OK", "notify enabled")

        help_text = (
            "commands:\n"
            "  hb\n"
            "  cap\n"
            "  status\n"
            "  scan [ifname]\n"
            "  provision <ssid> [pwd]\n"
            "  profiles\n"
            "  delete <uuid1,uuid2,...> [force]\n"
            "  send <cmd> <json_args>\n"
            "  quit"
        )
        print(help_text)

        try:
            while True:
                line = await asyncio.to_thread(input, "ble> ")
                line = line.strip()
                if not line:
                    continue
                if line in {"quit", "exit", "q"}:
                    break
                if line == "help":
                    print(help_text)
                    continue

                parts = line.split()
                op = parts[0]

                if op == "hb":
                    await sess.send_request("link.heartbeat", {}, timeout=args.timeout)
                    continue
                if op == "cap":
                    await sess.send_request("system.capabilities", {}, timeout=args.timeout)
                    continue
                if op == "status":
                    await sess.send_request("system.status", {}, timeout=args.timeout)
                    continue
                if op == "scan":
                    ifname = parts[1] if len(parts) >= 2 else ""
                    req_args = {"ifname": ifname} if ifname else {}
                    await sess.send_request("wifi.scan", req_args, timeout=max(args.timeout, 40.0))
                    continue
                if op == "provision":
                    if len(parts) < 2:
                        log("ERR", "usage: provision <ssid> [pwd]")
                        continue
                    ssid = parts[1]
                    pwd = parts[2] if len(parts) >= 3 else ""
                    req_args = {"ssid": ssid}
                    if pwd:
                        req_args["pwd"] = pwd
                    await sess.send_request("wifi.provision", req_args, timeout=max(args.timeout, 60.0))
                    continue
                if op == "profiles":
                    await sess.send_request("wifi.profiles.list", {}, timeout=args.timeout)
                    continue
                if op == "delete":
                    if len(parts) < 2:
                        log("ERR", "usage: delete <uuid1,uuid2,...> [force]")
                        continue
                    uuids = [x.strip() for x in parts[1].split(",") if x.strip()]
                    force = len(parts) >= 3 and parts[2].lower() in {"force", "true", "1", "yes"}
                    await sess.send_request("wifi.profiles.delete", {"uuids": uuids, "force": force}, timeout=args.timeout)
                    continue
                if op == "send":
                    if len(parts) < 3:
                        log("ERR", "usage: send <cmd> <json_args>")
                        continue
                    cmd = parts[1]
                    json_text = line.split(None, 2)[2]
                    sp = json_text.find(" ")
                    if sp < 0:
                        log("ERR", "usage: send <cmd> <json_args>")
                        continue
                    # line format: send <cmd> <json>
                    cmd = parts[1]
                    raw_args = line[len("send ") + len(cmd) + 1 :]
                    try:
                        req_args = json.loads(raw_args)
                        if not isinstance(req_args, dict):
                            raise ValueError("json args must be object")
                    except Exception as exc:
                        log("ERR", f"bad json args: {exc}")
                        continue
                    await sess.send_request(cmd, req_args, timeout=args.timeout)
                    continue

                log("ERR", f"unknown command: {op}")
        finally:
            await sess.stop()

    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="BLE Debug Tool for firmware-p4")

    # Common connection options. Keep them both at root and in subcommands so
    # users can write either:
    #   ble_debug_cli.py --name-prefix yundrone- scan
    # or:
    #   ble_debug_cli.py scan --name-prefix yundrone-
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--name-prefix", default="yundrone-", help="BLE name prefix filter")
    common.add_argument("--adapter", default="hci0", help="Bluetooth adapter (Linux), e.g. hci0")
    common.add_argument("--address", default="", help="connect by BLE address directly")
    common.add_argument("--scan-timeout", type=float, default=8.0, help="scan timeout seconds")
    common.add_argument("--connect-timeout", type=float, default=12.0, help="connect timeout seconds")
    common.add_argument("--pick-first", action="store_true", help="pick first scanned target")
    common.add_argument("--pick-index", type=int, default=1, help="pick Nth scanned target (1-based)")

    parser.add_argument("--name-prefix", default="yundrone-", help=argparse.SUPPRESS)
    parser.add_argument("--adapter", default="hci0", help=argparse.SUPPRESS)
    parser.add_argument("--address", default="", help=argparse.SUPPRESS)
    parser.add_argument("--scan-timeout", type=float, default=8.0, help=argparse.SUPPRESS)
    parser.add_argument("--connect-timeout", type=float, default=12.0, help=argparse.SUPPRESS)
    parser.add_argument("--pick-first", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--pick-index", type=int, default=1, help=argparse.SUPPRESS)

    sub = parser.add_subparsers(dest="mode", required=True)

    p_scan = sub.add_parser("scan", help="scan devices", parents=[common])
    p_scan.add_argument("--limit", type=int, default=50)

    p_send = sub.add_parser("send", help="send one V2 command", parents=[common])
    p_send.add_argument("--cmd", required=True, help="V2 command, e.g. link.heartbeat")
    p_send.add_argument("--args", default="{}", help="JSON object string")
    p_send.add_argument("--timeout", type=float, default=25.0)
    p_send.add_argument("--quiet", action="store_true")

    p_shell = sub.add_parser("shell", help="interactive debug shell", parents=[common])
    p_shell.add_argument("--timeout", type=float, default=25.0)

    return parser


async def run_scan_mode(args: argparse.Namespace) -> int:
    items = await scan_devices(
        timeout=args.scan_timeout,
        name_prefix=args.name_prefix,
        limit=args.limit,
        adapter=args.adapter,
    )
    print_scan(items)
    return 0 if items else 1


async def run(args: argparse.Namespace) -> int:
    if args.mode == "scan":
        return await run_scan_mode(args)
    if args.mode == "send":
        return await run_send_once(args)
    if args.mode == "shell":
        return await run_shell(args)
    return 2


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    try:
        return asyncio.run(run(args))
    except KeyboardInterrupt:
        log("INFO", "interrupted")
        return 130
    except Exception as exc:  # noqa: BLE001
        log("ERR", f"{type(exc).__name__}: {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
