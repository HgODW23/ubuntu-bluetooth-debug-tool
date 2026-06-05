#!/usr/bin/env python3
"""
BLE Debug GUI for firmware-p4 (YundroneBT-V2.0.0)

Features:
- Scan BLE devices by name prefix
- Connect / disconnect
- Real-time notify log
- Quick commands (heartbeat/capabilities/status/wifi.scan)
- Provision command
- Custom V2 command + args JSON
- Auto reassembly for response_json chunks
"""

from __future__ import annotations

import asyncio
import json
import queue
import threading
import time
import tkinter as tk
from dataclasses import dataclass
from datetime import datetime
from tkinter import ttk
from typing import Any, Callable, Optional

from bleak import BleakClient, BleakScanner

NUS_RX_CHAR_UUID = "6e400002-b5a3-f393-e0a9-e50e24dcca9e"
NUS_TX_CHAR_UUID = "6e400003-b5a3-f393-e0a9-e50e24dcca9e"
PROTOCOL_VERSION = "YundroneBT-V2.0.0"


def ts() -> str:
    return datetime.now().strftime("%H:%M:%S")


def decode_payload(data: bytearray) -> str:
    try:
        return data.decode("utf-8", errors="replace").strip()
    except Exception:
        return repr(data)


@dataclass
class DeviceItem:
    name: str
    address: str
    rssi: int


class ChunkAssembler:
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
            out = json.loads(merged)
            return out if isinstance(out, dict) else None
        except Exception:
            return None


class BleBackend:
    def __init__(self, log_cb: Callable[[str], None]) -> None:
        self.log_cb = log_cb
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self._loop_main, daemon=True)
        self.thread.start()

        self.client: Optional[BleakClient] = None
        self.connected = False
        self.req_seq = 0
        self.queues: dict[str, asyncio.Queue[dict[str, Any]]] = {}
        self.assembler = ChunkAssembler()

    def _loop_main(self) -> None:
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    def close(self) -> None:
        def _stop() -> None:
            self.loop.stop()
        self.loop.call_soon_threadsafe(_stop)

    def submit(self, coro: Any, on_done: Callable[[Any, Optional[BaseException]], None]) -> None:
        fut = asyncio.run_coroutine_threadsafe(coro, self.loop)

        def _done(f: Any) -> None:
            try:
                res = f.result()
                on_done(res, None)
            except BaseException as exc:  # noqa: BLE001
                on_done(None, exc)

        fut.add_done_callback(_done)

    async def scan(self, name_prefix: str, timeout: float, adapter: str = "hci0") -> list[DeviceItem]:
        devices = await BleakScanner.discover(timeout=timeout, adapter=adapter)
        out: list[DeviceItem] = []
        for d in devices:
            name = d.name or ""
            if name_prefix and not name.startswith(name_prefix):
                continue
            rssi = int(getattr(d, "rssi", 0) or 0)
            out.append(DeviceItem(name=name or "<unknown>", address=d.address, rssi=rssi))
        out.sort(key=lambda x: x.rssi, reverse=True)
        return out

    def _notify_cb(self, _: int, data: bytearray) -> None:
        line = decode_payload(data)
        self.log_cb(f"[{ts()}] [NTF] {line}")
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
        q = self.queues.get(req_id)
        if q is not None:
            q.put_nowait(ev)

    async def connect(self, address: str, timeout: float, adapter: str = "hci0") -> bool:
        if self.client is not None:
            await self.disconnect()
        self.client = BleakClient(address, timeout=timeout, adapter=adapter)
        await self.client.connect()
        if not self.client.is_connected:
            self.client = None
            return False
        await self.client.start_notify(NUS_TX_CHAR_UUID, self._notify_cb)
        self.connected = True
        return True

    async def disconnect(self) -> None:
        if self.client is None:
            self.connected = False
            return
        try:
            await self.client.stop_notify(NUS_TX_CHAR_UUID)
        except Exception:
            pass
        try:
            await self.client.disconnect()
        finally:
            self.client = None
            self.connected = False

    async def send_command(self, cmd: str, args: dict[str, Any], timeout: float) -> Optional[dict[str, Any]]:
        if self.client is None or not self.connected:
            raise RuntimeError("not connected")
        self.req_seq += 1
        req_id = f"req-{self.req_seq:04d}"
        payload = {
            "id": req_id,
            "cmd": cmd,
            "args": args,
            "v": PROTOCOL_VERSION,
        }
        text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        self.log_cb(f"[{ts()}] [TX ] {text}")

        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.queues[req_id] = q
        try:
            await self.client.write_gatt_char(NUS_RX_CHAR_UUID, text.encode("utf-8"), response=True)
            deadline = time.monotonic() + timeout
            while True:
                remain = deadline - time.monotonic()
                if remain <= 0:
                    self.log_cb(f"[{ts()}] [ERR] timeout waiting response")
                    return None
                ev = await asyncio.wait_for(q.get(), timeout=remain)
                self.log_cb(f"[{ts()}] [EVT] {json.dumps(ev, ensure_ascii=False)}")
                if bool(ev.get("final", False)):
                    return ev
        finally:
            self.queues.pop(req_id, None)


class App:
    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title("BLE Debug GUI (YundroneBT-V2.0.0)")
        self.root.geometry("1100x760")

        self.msg_q: queue.Queue[tuple[str, Any]] = queue.Queue()
        self.backend = BleBackend(self._enqueue_log)
        self.devices: list[DeviceItem] = []

        self._build_ui()
        self.root.after(80, self._poll_queue)
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)

    def _enqueue_log(self, text: str) -> None:
        self.msg_q.put(("log", text))

    def _enqueue(self, kind: str, payload: Any) -> None:
        self.msg_q.put((kind, payload))

    def _build_ui(self) -> None:
        top = ttk.Frame(self.root, padding=10)
        top.pack(fill="x")

        ttk.Label(top, text="Name Prefix").grid(row=0, column=0, sticky="w")
        self.prefix_var = tk.StringVar(value="yundrone-")
        ttk.Entry(top, textvariable=self.prefix_var, width=24).grid(row=0, column=1, sticky="w", padx=(6, 16))

        ttk.Label(top, text="Scan Timeout").grid(row=0, column=2, sticky="w")
        self.scan_timeout_var = tk.StringVar(value="8")
        ttk.Entry(top, textvariable=self.scan_timeout_var, width=8).grid(row=0, column=3, sticky="w", padx=(6, 16))

        ttk.Label(top, text="Adapter").grid(row=0, column=4, sticky="w")
        self.adapter_var = tk.StringVar(value="hci0")
        ttk.Entry(top, textvariable=self.adapter_var, width=8).grid(row=0, column=5, sticky="w", padx=(6, 16))

        ttk.Button(top, text="Scan", command=self.on_scan).grid(row=0, column=6, sticky="w")
        ttk.Button(top, text="Connect", command=self.on_connect).grid(row=0, column=7, sticky="w", padx=(8, 0))
        ttk.Button(top, text="Disconnect", command=self.on_disconnect).grid(row=0, column=8, sticky="w", padx=(8, 0))

        self.conn_status = tk.StringVar(value="Disconnected")
        ttk.Label(top, textvariable=self.conn_status).grid(row=0, column=9, sticky="e", padx=(20, 0))

        mid = ttk.PanedWindow(self.root, orient=tk.HORIZONTAL)
        mid.pack(fill="both", expand=True, padx=10, pady=(0, 10))

        left = ttk.Frame(mid, padding=8)
        right = ttk.Frame(mid, padding=8)
        mid.add(left, weight=1)
        mid.add(right, weight=2)

        cols = ("rssi", "address", "name")
        self.tree = ttk.Treeview(left, columns=cols, show="headings", height=18)
        self.tree.heading("rssi", text="RSSI")
        self.tree.heading("address", text="Address")
        self.tree.heading("name", text="Name")
        self.tree.column("rssi", width=70, anchor="center")
        self.tree.column("address", width=180)
        self.tree.column("name", width=220)
        self.tree.pack(fill="both", expand=True)

        cmd_bar = ttk.Frame(right)
        cmd_bar.pack(fill="x")
        ttk.Button(cmd_bar, text="Heartbeat", command=lambda: self.send_quick("link.heartbeat", {})).pack(side="left")
        ttk.Button(cmd_bar, text="Capabilities", command=lambda: self.send_quick("system.capabilities", {})).pack(side="left", padx=(8, 0))
        ttk.Button(cmd_bar, text="Status", command=lambda: self.send_quick("system.status", {})).pack(side="left", padx=(8, 0))
        ttk.Button(cmd_bar, text="WiFi Scan", command=lambda: self.send_quick("wifi.scan", {"ifname": "wlan0"}, 40.0)).pack(side="left", padx=(8, 0))

        prov = ttk.LabelFrame(right, text="Provision", padding=8)
        prov.pack(fill="x", pady=(10, 0))
        ttk.Label(prov, text="SSID").grid(row=0, column=0, sticky="w")
        self.ssid_var = tk.StringVar()
        ttk.Entry(prov, textvariable=self.ssid_var, width=24).grid(row=0, column=1, sticky="w", padx=(6, 10))
        ttk.Label(prov, text="Password").grid(row=0, column=2, sticky="w")
        self.pwd_var = tk.StringVar()
        ttk.Entry(prov, textvariable=self.pwd_var, width=24, show="*").grid(row=0, column=3, sticky="w", padx=(6, 10))
        ttk.Button(prov, text="Run Provision", command=self.on_provision).grid(row=0, column=4, sticky="w")

        custom = ttk.LabelFrame(right, text="Custom Command", padding=8)
        custom.pack(fill="x", pady=(10, 0))
        ttk.Label(custom, text="cmd").grid(row=0, column=0, sticky="w")
        self.cmd_var = tk.StringVar(value="link.heartbeat")
        ttk.Entry(custom, textvariable=self.cmd_var, width=28).grid(row=0, column=1, sticky="w", padx=(6, 10))
        ttk.Label(custom, text="args(json)").grid(row=0, column=2, sticky="w")
        self.args_var = tk.StringVar(value="{}")
        ttk.Entry(custom, textvariable=self.args_var, width=40).grid(row=0, column=3, sticky="w", padx=(6, 10))
        ttk.Button(custom, text="Send", command=self.on_send_custom).grid(row=0, column=4, sticky="w")

        logf = ttk.LabelFrame(right, text="Log", padding=8)
        logf.pack(fill="both", expand=True, pady=(10, 0))
        self.log_text = tk.Text(logf, wrap="none")
        self.log_text.pack(side="left", fill="both", expand=True)
        scroll = ttk.Scrollbar(logf, orient="vertical", command=self.log_text.yview)
        scroll.pack(side="right", fill="y")
        self.log_text.configure(yscrollcommand=scroll.set)

    def _log(self, text: str) -> None:
        self.log_text.insert("end", text + "\n")
        self.log_text.see("end")

    def _poll_queue(self) -> None:
        while True:
            try:
                kind, payload = self.msg_q.get_nowait()
            except queue.Empty:
                break

            if kind == "log":
                self._log(str(payload))
            elif kind == "scan_done":
                self._show_scan_result(payload)
            elif kind == "connected":
                self.conn_status.set("Connected")
                self._log(f"[{ts()}] [OK ] connected")
            elif kind == "disconnected":
                self.conn_status.set("Disconnected")
                self._log(f"[{ts()}] [OK ] disconnected")
            elif kind == "error":
                self._log(f"[{ts()}] [ERR] {payload}")

        self.root.after(80, self._poll_queue)

    def _show_scan_result(self, items: list[DeviceItem]) -> None:
        self.devices = items
        for iid in self.tree.get_children():
            self.tree.delete(iid)
        for i, d in enumerate(items):
            self.tree.insert("", "end", iid=str(i), values=(d.rssi, d.address, d.name))
        self._log(f"[{ts()}] [OK ] scan done count={len(items)}")

    def _selected_device(self) -> Optional[DeviceItem]:
        sel = self.tree.selection()
        if not sel:
            return None
        idx = int(sel[0])
        if 0 <= idx < len(self.devices):
            return self.devices[idx]
        return None

    def on_scan(self) -> None:
        prefix = self.prefix_var.get().strip()
        adapter = self.adapter_var.get().strip() or "hci0"
        try:
            timeout = float(self.scan_timeout_var.get().strip())
        except ValueError:
            self._log(f"[{ts()}] [ERR] invalid scan timeout")
            return

        self._log(f"[{ts()}] [INFO] scanning prefix={prefix!r} timeout={timeout}s adapter={adapter}")

        def done(res: Any, err: Optional[BaseException]) -> None:
            if err is not None:
                self._enqueue("error", f"scan failed: {err}")
                return
            assert isinstance(res, list)
            self._enqueue("scan_done", res)

        self.backend.submit(self.backend.scan(prefix, timeout, adapter), done)

    def on_connect(self) -> None:
        dev = self._selected_device()
        adapter = self.adapter_var.get().strip() or "hci0"
        if dev is None:
            self._log(f"[{ts()}] [ERR] select one device first")
            return
        self._log(f"[{ts()}] [INFO] connecting {dev.name} ({dev.address}) adapter={adapter}")

        def done(res: Any, err: Optional[BaseException]) -> None:
            if err is not None:
                self._enqueue("error", f"connect failed: {err}")
                return
            if bool(res):
                self._enqueue("connected", None)
            else:
                self._enqueue("error", "connect failed")

        self.backend.submit(self.backend.connect(dev.address, 12.0, adapter), done)

    def on_disconnect(self) -> None:
        def done(_: Any, err: Optional[BaseException]) -> None:
            if err is not None:
                self._enqueue("error", f"disconnect failed: {err}")
                return
            self._enqueue("disconnected", None)

        self.backend.submit(self.backend.disconnect(), done)

    def send_quick(self, cmd: str, args: dict[str, Any], timeout: float = 25.0) -> None:
        self._send(cmd, args, timeout)

    def on_provision(self) -> None:
        ssid = self.ssid_var.get().strip()
        pwd = self.pwd_var.get()
        if not ssid:
            self._log(f"[{ts()}] [ERR] ssid required")
            return
        args: dict[str, Any] = {"ssid": ssid}
        if pwd:
            args["pwd"] = pwd
        self._send("wifi.provision", args, timeout=60.0)

    def on_send_custom(self) -> None:
        cmd = self.cmd_var.get().strip()
        if not cmd:
            self._log(f"[{ts()}] [ERR] cmd required")
            return
        raw_args = self.args_var.get().strip()
        try:
            loaded = json.loads(raw_args or "{}")
            if not isinstance(loaded, dict):
                raise ValueError("args must be JSON object")
        except Exception as exc:
            self._log(f"[{ts()}] [ERR] bad args json: {exc}")
            return
        self._send(cmd, loaded, timeout=25.0)

    def _send(self, cmd: str, args: dict[str, Any], timeout: float) -> None:
        def done(res: Any, err: Optional[BaseException]) -> None:
            if err is not None:
                self._enqueue("error", f"send failed: {err}")
                return
            if res is None:
                self._enqueue("error", "no final response")
                return
            ok = bool(res.get("ok", False))
            self._enqueue("log", f"[{ts()}] [{'OK ' if ok else 'ERR'}] final={json.dumps(res, ensure_ascii=False)}")

        self.backend.submit(self.backend.send_command(cmd, args, timeout), done)

    def _on_close(self) -> None:
        def done(_: Any, __: Optional[BaseException]) -> None:
            self.backend.close()
            self.root.destroy()

        self.backend.submit(self.backend.disconnect(), done)


def main() -> int:
    root = tk.Tk()
    App(root)
    root.mainloop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
