#!/usr/bin/env python3
"""Log RANGE_TEST packets from one or more serial-attached Meshtastic nodes
to CSV files in the same column layout the Meshtastic Android app produces.

One CSV per port. Sender lat/long come from the receiving node's NodeDB,
which the library updates live from POSITION_APP broadcasts.

Also writes one JSONL file per port with every raw RANGE_TEST_APP,
POSITION_APP and NODEINFO_APP packet: the full MeshPacket as JSON, its
serialized protobuf bytes as hex, and the decoded text/position/user.
The JSONL file also records start, stop and connection-lost events.

Durability: every line is flushed and fsync'd before the next packet is
handled, so a crash or power loss loses at most the line being written.
A failure while building one log's line never stops the other log.
On USB disconnect the script exits with status 2 so a wrapper can restart it.

Usage:
  python rangetest_logger.py --port /dev/cu.usbserial-A            # one process per radio
  python rangetest_logger.py --port /dev/cu.usbserial-A --all      # CSV logs every packet, like the app
"""

import argparse
import csv
import io
import json
import math
import os
import signal
import sys
import threading
import time
import traceback
from datetime import datetime
from pathlib import Path

from google.protobuf.json_format import MessageToDict
from pubsub import pub

import meshtastic.serial_interface

HEADER = [
    "date", "time", "from", "sender name", "sender lat", "sender long",
    "rx lat", "rx long", "rx elevation", "rx snr", "distance(m)",
    "hop limit", "hop start", "relay node", "payload",
    "rx rssi",  # not in the app's CSV; appended last so app-format parsers still work
]

RAW_PORTS = {"RANGE_TEST_APP", "POSITION_APP", "NODEINFO_APP"}

EXIT_CONNECTION_LOST = 2


def haversine_m(lat1, lon1, lat2, lon2):
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def node_position(iface, num):
    node = (iface.nodesByNum or {}).get(num) or {}
    pos = node.get("position") or {}
    lat, lon = pos.get("latitude"), pos.get("longitude")
    if lat in (None, 0) or lon in (None, 0):
        return None, None, pos.get("altitude")
    return lat, lon, pos.get("altitude")


def node_name(iface, num):
    user = ((iface.nodesByNum or {}).get(num) or {}).get("user") or {}
    return user.get("longName", "")


def blank(v):
    return "" if v is None else v


def safe_filename_part(s):
    return "".join(c if c.isalnum() or c in "-_" else "_" for c in s) or "node"


def durable_write(fh, text):
    """Write, flush Python's buffer, and fsync so the OS has it on disk."""
    fh.write(text)
    fh.flush()
    os.fsync(fh.fileno())


def iso_now(epoch):
    return datetime.fromtimestamp(epoch).astimezone().isoformat(timespec="milliseconds")


def warn(port, msg):
    try:
        print(f"[{port}] {msg}", file=sys.stderr, flush=True)
    except Exception:  # stderr gone (e.g. closed terminal); logging must continue
        pass


class PortLogger:
    def __init__(self, port, outdir, log_all, on_lost):
        self.port = port
        self.outdir = outdir
        self.log_all = log_all
        self.on_lost = on_lost
        self.lock = threading.Lock()
        self.ready = False
        self.closed = False
        self.pending = []  # packets that arrive while connecting; replayed once files are open
        self.iface = None
        # Subscribe before connecting so no packet is missed during config download.
        # Filter on devPath, not interface identity: self.iface is unset until connect returns.
        pub.subscribe(self.on_packet, "meshtastic.receive")
        pub.subscribe(self.on_connection_lost, "meshtastic.connection.lost")
        self.iface = meshtastic.serial_interface.SerialInterface(devPath=port)
        self._open_logs()

    def _open_logs(self):
        self.my_num = self.iface.localNode.nodeNum
        me = self.iface.getMyNodeInfo() or {}
        short = safe_filename_part((me.get("user") or {}).get("shortName", f"{self.my_num:x}"))
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.path = Path(self.outdir) / f"Meshtastic_rangetest_{short}_{stamp}.csv"
        self.raw_path = Path(self.outdir) / f"Meshtastic_raw_{short}_{stamp}.jsonl"
        # "x" mode: refuse to overwrite an existing log
        self.fh = open(self.path, "x", newline="", encoding="utf-8")
        self.raw_fh = open(self.raw_path, "x", encoding="utf-8")
        durable_write(self.fh, self._csv_line(HEADER))
        self._event("start", time.time())

        rx_lat, _, _ = node_position(self.iface, self.my_num)
        if rx_lat is None:
            warn(self.port, "WARNING: local node has no position; rx lat/long and distance "
                 "will be blank. Set a fixed position (--setlat/--setlon) on the roof node.")
        print(f"[{self.port}] node !{self.my_num:08x} logging to {self.path} and {self.raw_path}",
              flush=True)

        with self.lock:
            backlog, self.pending = self.pending, []
            self.ready = True
            for packet, host_epoch in backlog:
                self._handle(packet, host_epoch)

    @staticmethod
    def _csv_line(row):
        buf = io.StringIO()
        csv.writer(buf, quoting=csv.QUOTE_ALL).writerow(row)
        return buf.getvalue()

    def _event(self, name, host_epoch, **extra):
        rec = {"host_time": iso_now(host_epoch), "rx_port": self.port, "event": name, **extra}
        durable_write(self.raw_fh, json.dumps(rec, default=repr) + "\n")

    def on_connection_lost(self, interface):
        if getattr(interface, "devPath", None) != self.port:
            return
        with self.lock:
            if self.ready and not self.closed:
                try:
                    self._event("connection_lost", time.time())
                except Exception:
                    warn(self.port, "could not record connection_lost:\n" + traceback.format_exc())
        warn(self.port, "ERROR: serial connection lost")
        self.on_lost()

    def on_packet(self, packet, interface):
        host_epoch = time.time()  # capture first, before any work
        if getattr(interface, "devPath", None) != self.port:
            return
        with self.lock:
            if self.closed:
                return
            if not self.ready:
                self.pending.append((packet, host_epoch))
                return
            self._handle(packet, host_epoch)

    def _handle(self, packet, host_epoch):
        """Caller holds self.lock. Each log is written independently."""
        decoded = packet.get("decoded") or {}
        portnum = decoded.get("portnum", "UNKNOWN_APP")

        if portnum in RAW_PORTS:
            try:
                line = json.dumps(self._raw_record(packet, portnum, host_epoch), default=repr)
            except Exception:
                warn(self.port, "raw record failed, writing fallback:\n" + traceback.format_exc())
                line = json.dumps(self._raw_fallback(packet, portnum, host_epoch), default=repr)
            try:
                durable_write(self.raw_fh, line + "\n")
            except Exception:
                warn(self.port, "ERROR: raw log write failed:\n" + traceback.format_exc())

        is_rt = portnum == "RANGE_TEST_APP"
        if not (is_rt or self.log_all):
            return
        try:
            row = self._csv_row(packet, decoded, portnum, is_rt, host_epoch)
        except Exception:
            warn(self.port, "CSV row failed, writing partial row:\n" + traceback.format_exc())
            ts = datetime.fromtimestamp(host_epoch)
            row = [ts.strftime("%Y-%m-%d"), ts.strftime("%H:%M:%S"), blank(packet.get("from"))]
            row += [""] * (len(HEADER) - len(row))
            row[HEADER.index("payload")] = f"<ERROR {portnum}>"
        try:
            durable_write(self.fh, self._csv_line(row))
        except Exception:
            warn(self.port, "ERROR: CSV write failed:\n" + traceback.format_exc())
            return
        if is_rt:
            warn(self.port, f"{row[1]} {row[3] or row[2]} {row[14]!r} "
                 f"snr={row[9]} rssi={row[15]} dist={row[10]}")

    def _raw_record(self, packet, portnum, host_epoch):
        mp = packet.get("raw")  # the MeshPacket protobuf the library attaches
        decoded = packet.get("decoded") or {}
        rec = {
            "host_time": iso_now(host_epoch),
            "rx_port": self.port,
            "rx_node": self.my_num,
            "portnum": portnum,
            "packet": MessageToDict(mp) if mp is not None else None,
            "raw_hex": mp.SerializeToString().hex() if mp is not None else None,
        }
        if "text" in decoded:
            rec["text"] = decoded["text"]
        for key in ("position", "user"):  # library's decoded POSITION_APP / NODEINFO_APP
            sub = decoded.get(key)
            if sub:
                rec[key] = {k: v for k, v in sub.items() if k != "raw"}
        return rec

    def _raw_fallback(self, packet, portnum, host_epoch):
        rec = {"host_time": iso_now(host_epoch), "rx_port": self.port,
               "portnum": portnum, "error": traceback.format_exc()}
        try:
            rec["raw_hex"] = packet["raw"].SerializeToString().hex()
        except Exception:
            rec["packet_repr"] = repr(packet)
        return rec

    def _csv_row(self, packet, decoded, portnum, is_rt, host_epoch):
        frm = packet.get("from")
        if is_rt:
            payload = decoded.get("text")
            if payload is None:
                payload = bytes(decoded.get("payload", b"")).decode("utf-8", "replace")
        else:
            payload = f"<{portnum}>"

        # Host clock, like the app's phone clock; the node's rxTime may be unset or wrong.
        ts = datetime.fromtimestamp(host_epoch)
        s_lat, s_lon, _ = node_position(self.iface, frm)
        r_lat, r_lon, r_alt = node_position(self.iface, self.my_num)
        dist = (round(haversine_m(s_lat, s_lon, r_lat, r_lon))
                if None not in (s_lat, s_lon, r_lat, r_lon) else None)
        relay = packet.get("relayNode")
        return [
            ts.strftime("%Y-%m-%d"), ts.strftime("%H:%M:%S"), blank(frm),
            node_name(self.iface, frm), blank(s_lat), blank(s_lon),
            blank(r_lat), blank(r_lon), blank(r_alt),
            packet.get("rxSnr", 0.0), blank(dist),
            packet.get("hopLimit", 0), packet.get("hopStart", 0),
            f"{relay:x}" if relay else "", payload,
            blank(packet.get("rxRssi")),
        ]

    def close(self):
        try:
            pub.unsubscribe(self.on_packet, "meshtastic.receive")
            pub.unsubscribe(self.on_connection_lost, "meshtastic.connection.lost")
        except Exception:
            pass
        with self.lock:  # waits for any in-flight write, then blocks new ones
            self.closed = True
            if self.ready:
                try:
                    self._event("stop", time.time())
                except Exception:
                    pass
        try:
            if self.iface is not None:
                self.iface.close()
        finally:
            if self.ready:
                self.fh.close()
                self.raw_fh.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--port", action="append", required=True, help="serial port; repeat per radio")
    ap.add_argument("--outdir", default=".", help="directory for log files")
    ap.add_argument("--all", action="store_true", help="CSV logs all packets (non-range-test as <PORTNUM>)")
    args = ap.parse_args()

    stop = threading.Event()
    exit_code = [0]

    def lost():
        exit_code[0] = EXIT_CONNECTION_LOST
        stop.set()

    loggers = []  # also keeps bound methods alive; pypubsub holds weak refs
    try:
        for p in args.port:
            loggers.append(PortLogger(p, args.outdir, args.all, lost))
        # Installed after connecting so Ctrl-C still aborts a hung connect.
        signal.signal(signal.SIGINT, lambda *_: stop.set())
        signal.signal(signal.SIGTERM, lambda *_: stop.set())
        stop.wait()
    finally:
        for lg in loggers:
            try:
                lg.close()
            except Exception:
                warn(lg.port, "close failed:\n" + traceback.format_exc())
    sys.exit(exit_code[0])


if __name__ == "__main__":
    main()
