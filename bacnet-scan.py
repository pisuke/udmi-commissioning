#!/usr/bin/env python3

"""
  bacnet-scan.py

  Executes a BACnet scan (local or across VLANs via subnet/IP/BBMD) and saves
  the discovered devices and enumerated points to a spreadsheet.

  [Usage]
  python3 bacnet-scan.py [options]
  python3 bacnet-scan.py -s 10.20.30.0/24 -x vlan30.xlsx
  python3 bacnet-scan.py -i 10.20.30.40 -x device40.xlsx
"""

import os
import sys


def load_app_version(app_name, default="0.0", version_file=None):
    """Loads the version for `app_name` from version.txt (supports PyInstaller bundles)."""
    candidate_paths = []
    if version_file:
        candidate_paths.append(version_file)
    else:
        if getattr(sys, "frozen", False):
            candidate_paths.append(
                os.path.join(
                    os.path.dirname(os.path.abspath(sys.executable)), "version.txt"
                )
            )
            meipass = getattr(sys, "_MEIPASS", None)
            if meipass:
                candidate_paths.append(os.path.join(meipass, "version.txt"))
        candidate_paths.append(
            os.path.join(os.path.dirname(os.path.abspath(__file__)), "version.txt")
        )
        candidate_paths.append(os.path.join(os.getcwd(), "version.txt"))

    targets = {app_name.strip().lower(), f"{app_name.strip().lower()}.py"}
    for path in candidate_paths:
        if not path or not os.path.isfile(path):
            continue
        try:
            with open(path, "r", encoding="utf-8") as handle:
                for raw_line in handle:
                    line = raw_line.strip()
                    if not line or line.startswith("#"):
                        continue
                    if "=" in line:
                        key, val = line.split("=", 1)
                    elif ":" in line:
                        key, val = line.split(":", 1)
                    else:
                        continue
                    if key.strip().lower() in targets:
                        cleaned_val = val.split("#", 1)[0].strip()
                        if cleaned_val:
                            return cleaned_val
        except OSError:
            continue
    return default


__author__ = "Francesco Anselmo"
__copyright__ = "Copyright 2025"
__credits__ = ["Francesco Anselmo", "Viktoras Cesnulevicius"]
__license__ = "MIT"
__version__ = load_app_version("bacnet-scan", default="0.46")
__maintainer__ = "Francesco Anselmo"
__email__ = "francesco.anselmo@gmail.com"
__status__ = "Dev"

import argparse
import ipaddress
import logging
import re
import select
import socket
import struct
import time
import BAC0
import pandas as pd
from tabulate import tabulate

DEFAULT_BACNET_PORT = 47808
WILDCARD_DEVICE_ID = 4194303
DEVICE_OBJECT_TYPE = 8
PROP_OBJECT_IDENTIFIER = 75

# Object types that are metadata/infrastructure rather than telemetry/control points
NON_POINT_OBJECT_TYPES = {
    "device",
    "networkPort",
    "notificationClass",
    "file",
    "program",
    "schedule",
    "calendar",
    "trendLog",
    "trendLogMultiple",
    "eventEnrollment",
    "eventLog",
    "structuredView",
    "group",
    "globalGroup",
    "accessDoor",
    "alertEnrollment",
    "channel",
    "auditLog",
}

BINARY_OBJECT_TYPES = {"binaryInput", "binaryOutput", "binaryValue"}
MULTISTATE_OBJECT_TYPES = {"multiStateInput", "multiStateOutput", "multiStateValue"}


def show_title():
    """Show the program title and version info."""
    title = r""" 
     ____    _    ____            _                           
    | __ )  / \  / ___|_ __   ___| |_      ___  ___ __ _ _ __  
    |  _ \ / _ \| |   | '_ \ / _ \ __|____/ __|/ __/ _` | '_ \ 
    | |_) / ___ \ |___| | | |  __/ ||_____\__ \ (_| (_| | | | |
    |____/_/   \_\____|_| |_|\___|\__|    |___/\___\__,_|_| |_|
    """

    print(title)
    print("-" * 60)
    print(f"Author:     {__author__}")
    print(f"Copyright:  {__copyright__}")
    print(f"License:    {__license__}")
    print(f"Version:    {__version__}")
    print(f"Status:     {__status__}")
    print("-" * 60)


# ---------------------------------------------------------------------------
# Target & Address Parsing Helpers
# ---------------------------------------------------------------------------


def format_bacnet_ip_address(ip_str, port=DEFAULT_BACNET_PORT):
    """Formats an IPv4 address and UDP port as expected by BAC0."""
    if int(port) == DEFAULT_BACNET_PORT:
        return str(ip_str)
    return f"{ip_str}:{int(port)}"


def parse_local_bind_address(address_arg, default_port=DEFAULT_BACNET_PORT):
    """Extracts (bind_ip, bind_port) from a BAC0 local address string like '10.0.0.5/24:47808'."""
    if not address_arg or not str(address_arg).strip():
        return "0.0.0.0", int(default_port)

    cleaned = str(address_arg).strip()
    port = int(default_port)

    if ":" in cleaned:
        host_part, port_part = cleaned.rsplit(":", 1)
        if port_part.isdigit():
            port = int(port_part)
            cleaned = host_part

    if "/" in cleaned:
        cleaned = cleaned.split("/", 1)[0]

    ip_obj = ipaddress.IPv4Address(cleaned.strip())
    return str(ip_obj), port


def parse_ip_and_port(token, default_port=DEFAULT_BACNET_PORT):
    """Parses 'ip' or 'ip:port' into (ip_str, port_int)."""
    cleaned = token.strip()
    port = int(default_port)
    if ":" in cleaned:
        host_part, port_part = cleaned.rsplit(":", 1)
        if not port_part.isdigit():
            raise ValueError(f"Invalid port in target '{token}'.")
        port = int(port_part)
        if not 1 <= port <= 65535:
            raise ValueError(f"Port out of range in target '{token}'.")
        cleaned = host_part.strip()
    ip_obj = ipaddress.IPv4Address(cleaned)
    return str(ip_obj), port


def parse_target_spec(spec, default_port=DEFAULT_BACNET_PORT, treat_255_as_broadcast=False):
    """Parses a comma-separated list of CIDR subnets, IP ranges, broadcast IPs, or host IPs.

    Returns a dict:
        {
            "hosts": [(ip_str, port_int), ...],           # unique unicast host targets
            "broadcasts": [(ip_str, port_int), ...],      # directed broadcast targets
            "fallback_subnets": [IPv4Network, ...],       # /24 fallbacks for plain .255 broadcasts
        }
    """
    hosts = []
    hosts_seen = set()
    broadcasts = []
    broadcasts_seen = set()
    fallback_subnets = []

    def add_host(ip_str, port_int):
        key = (ip_str, int(port_int))
        if key not in hosts_seen:
            hosts_seen.add(key)
            hosts.append(key)

    def add_broadcast(ip_str, port_int):
        key = (ip_str, int(port_int))
        if key not in broadcasts_seen:
            broadcasts_seen.add(key)
            broadcasts.append(key)

    if not spec or not str(spec).strip():
        return {
            "hosts": hosts,
            "broadcasts": broadcasts,
            "fallback_subnets": fallback_subnets,
        }

    for raw_token in str(spec).split(","):
        token = raw_token.strip()
        if not token:
            continue

        # CIDR notation: e.g. 10.20.30.0/24 or 10.20.30.0/24:47809
        if "/" in token:
            port = int(default_port)
            net_str = token
            if ":" in token:
                net_part, port_part = token.rsplit(":", 1)
                if not port_part.isdigit():
                    raise ValueError(f"Invalid port in subnet '{token}'.")
                port = int(port_part)
                net_str = net_part.strip()
            network = ipaddress.IPv4Network(net_str, strict=False)
            if network.prefixlen == 32:
                add_host(str(network.network_address), port)
            elif network.prefixlen == 31:
                for ip_obj in network:
                    add_host(str(ip_obj), port)
            else:
                add_broadcast(str(network.broadcast_address), port)
                for ip_obj in network.hosts():
                    add_host(str(ip_obj), port)
            continue

        # IP range notation: e.g. 10.20.30.1-10.20.30.50 or 10.20.30.1-50 (optional :port)
        if "-" in token:
            port = int(default_port)
            range_str = token
            if ":" in token:
                range_part, port_part = token.rsplit(":", 1)
                if not port_part.isdigit():
                    raise ValueError(f"Invalid port in IP range '{token}'.")
                port = int(port_part)
                range_str = range_part.strip()
            start_str, end_str = [p.strip() for p in range_str.split("-", 1)]
            start_ip = ipaddress.IPv4Address(start_str)
            if "." in end_str:
                end_ip = ipaddress.IPv4Address(end_str)
            else:
                last_octet = int(end_str)
                if not 0 <= last_octet <= 255:
                    raise ValueError(f"Invalid ending octet in IP range '{token}'.")
                prefix = ".".join(start_str.split(".")[:3])
                end_ip = ipaddress.IPv4Address(f"{prefix}.{last_octet}")
            if int(end_ip) < int(start_ip):
                raise ValueError(f"End IP precedes start IP in range '{token}'.")
            for ip_int in range(int(start_ip), int(end_ip) + 1):
                add_host(str(ipaddress.IPv4Address(ip_int)), port)
            continue

        # Single IP or broadcast IP (with optional :port)
        ip_str, port = parse_ip_and_port(token, default_port=default_port)
        if treat_255_as_broadcast and ip_str.endswith(".255"):
            add_broadcast(ip_str, port)
            fallback_subnets.append(
                (ipaddress.IPv4Network(f"{ip_str}/24", strict=False), port)
            )
        else:
            add_host(ip_str, port)

    return {
        "hosts": hosts,
        "broadcasts": broadcasts,
        "fallback_subnets": fallback_subnets,
    }


def parse_device_id_limits(bacnet_device_id="", bacnet_range=""):
    """Returns (low_limit, high_limit) integer tuple or None."""
    if str(bacnet_device_id).strip() != "":
        dev_id = int(str(bacnet_device_id).strip())
        return (dev_id, dev_id)
    if str(bacnet_range).strip() != "":
        parts = [p.strip() for p in str(bacnet_range).split(",")]
        if len(parts) != 2:
            raise ValueError(
                f"Invalid device range '{bacnet_range}'. Expected '<start>,<end>'."
            )
        low_id, high_id = int(parts[0]), int(parts[1])
        if high_id < low_id:
            raise ValueError(
                f"Invalid device range '{bacnet_range}': end < start."
            )
        return (low_id, high_id)
    return None


def normalize_bbmd_address(bbmd_arg, default_port=DEFAULT_BACNET_PORT):
    """Formats a BBMD address string as '<ip>:<port>'."""
    if not bbmd_arg or not str(bbmd_arg).strip():
        return ""
    ip_str, port = parse_ip_and_port(str(bbmd_arg).strip(), default_port=default_port)
    return f"{ip_str}:{port}"


# ---------------------------------------------------------------------------
# Pure-Python BACnet/IP Packet Builders & Decoders (Cross-VLAN Unicast Probe)
# ---------------------------------------------------------------------------


def _encode_unsigned_int(value):
    """Encodes a non-negative integer using the minimum number of big-endian bytes."""
    if value < 0:
        raise ValueError("BACnet unsigned integer cannot be negative.")
    if value == 0:
        return b"\x00"
    length = (value.bit_length() + 7) // 8
    return value.to_bytes(length, "big")


def _encode_context_uint(tag_number, value):
    """Encodes a primitive context-tagged unsigned integer (tag_number < 15)."""
    raw = _encode_unsigned_int(int(value))
    tag_byte = (tag_number << 4) | 0x08 | len(raw)
    return bytes([tag_byte]) + raw


def _wrap_bvlc(npdu_apdu, bvlc_func=0x0A):
    """Wraps an NPDU(+APDU) payload in a BACnet/IP BVLC header."""
    total_len = 4 + len(npdu_apdu)
    return struct.pack("!BBH", 0x81, bvlc_func, total_len) + npdu_apdu


def build_whois_packet(limits=None, broadcast=False):
    """Builds a BACnet/IP Who-Is packet (BVLC Original-Unicast or Original-Broadcast)."""
    npdu = b"\x01\x00"
    apdu = bytearray(b"\x10\x08")  # Unconfirmed-Request, Who-Is
    if limits is not None:
        low_limit, high_limit = int(limits[0]), int(limits[1])
        apdu.extend(_encode_context_uint(0, low_limit))
        apdu.extend(_encode_context_uint(1, high_limit))
    bvlc_func = 0x0B if broadcast else 0x0A
    return _wrap_bvlc(npdu + bytes(apdu), bvlc_func=bvlc_func)


def build_whois_router_packet(broadcast=False):
    """Builds a BACnet/IP Who-Is-Router-To-Network (all networks) packet."""
    # NPDU version=1, control=0x80 (network layer message), msg_type=0x00 (Who-Is-Router-To-Network)
    npdu = b"\x01\x80\x00"
    bvlc_func = 0x0B if broadcast else 0x0A
    return _wrap_bvlc(npdu, bvlc_func=bvlc_func)


def build_read_device_id_packet(invoke_id=1, device_id=WILDCARD_DEVICE_ID):
    """Builds a confirmed unicast ReadProperty(device:<id>, objectIdentifier) packet.

    Using device_id=4194303 (ASHRAE 135 wildcard) prompts BACnet/IP devices across
    VLANs to reply with a unicast ComplexAck containing their actual device ID even
    when broadcasts / I-Am broadcasts are blocked by VLAN routers.
    """
    obj_id_val = (DEVICE_OBJECT_TYPE << 22) | (int(device_id) & 0x3FFFFF)
    npdu = b"\x01\x04"  # version=1, expecting_reply=True
    apdu = (
        struct.pack("!BBBB", 0x00, 0x05, invoke_id & 0xFF, 0x0C)  # ConfirmedReq, maxAPDU=1476, ReadProperty
        + b"\x0c"  # Context tag 0, length 4 (objectIdentifier)
        + struct.pack("!I", obj_id_val)
        + b"\x19"  # Context tag 1, length 1 (propertyIdentifier)
        + bytes([PROP_OBJECT_IDENTIFIER])  # 75 = object-identifier
    )
    return _wrap_bvlc(npdu + apdu, bvlc_func=0x0A)


def _read_bacnet_tag(buf, pos, end):
    """Reads a single BACnet ASN.1 tag header at buf[pos:end].

    Returns (tag_num, is_context, lvt_type, value_len, next_pos) where lvt_type is:
      - 'opening' (tag opening delimiter)
      - 'closing' (tag closing delimiter)
      - 'value'   (primitive value of length value_len bytes starting at next_pos)
    Returns None if truncated.
    """
    if pos >= end:
        return None
    b0 = buf[pos]
    pos += 1

    tag_num = (b0 >> 4) & 0x0F
    is_context = bool(b0 & 0x08)
    lvt = b0 & 0x07

    if tag_num == 15:
        if pos >= end:
            return None
        tag_num = buf[pos]
        pos += 1

    if is_context and lvt == 6:
        return tag_num, True, "opening", 0, pos
    if is_context and lvt == 7:
        return tag_num, True, "closing", 0, pos

    # Application Boolean encodes its value in lvt with 0 trailing bytes
    if not is_context and tag_num == 1:
        return tag_num, False, "value", 0, pos

    if lvt < 5:
        length = lvt
    else:
        if pos >= end:
            return None
        ext = buf[pos]
        pos += 1
        if ext < 254:
            length = ext
        elif ext == 254:
            if pos + 2 > end:
                return None
            length = struct.unpack("!H", buf[pos : pos + 2])[0]
            pos += 2
        else:
            if pos + 4 > end:
                return None
            length = struct.unpack("!I", buf[pos : pos + 4])[0]
            pos += 4

    if pos + length > end:
        return None
    return tag_num, is_context, "value", length, pos


def _format_routed_address(snet, sadr):
    """Formats an SNET/SADR pair into a BAC0-compatible routed address string."""
    if len(sadr) == 1:
        return f"{snet}:{sadr[0]}"
    if len(sadr) == 6:
        ip_str = ".".join(str(b) for b in sadr[:4])
        port = struct.unpack("!H", sadr[4:6])[0]
        return f"{snet}:{format_bacnet_ip_address(ip_str, port)}"
    return f"{snet}:0x{sadr.hex()}"


def parse_bacnet_response(data, src_ip, src_port=DEFAULT_BACNET_PORT):
    """Parses a received BACnet/IP UDP datagram.

    Returns one of:
      - {"kind": "device", "address": <str>, "device_id": <int>, "source": <str>, "router_ip": <str|None>}
      - {"kind": "router", "address": <str>, "networks": [<int>, ...]}
      - {"kind": "bacnet_error", "address": <str>, "pdu_type": <int>}
      - None (not a recognized/relevant BACnet response)
    """
    if not data or len(data) < 6 or data[0] != 0x81:
        return None

    bvlc_func = data[1]
    bvlc_len = struct.unpack("!H", data[2:4])[0]
    if bvlc_len > len(data) or bvlc_len < 6:
        return None

    origin_ip = src_ip
    origin_port = int(src_port)

    if bvlc_func in (0x0A, 0x0B):
        pos = 4
    elif bvlc_func == 0x04:  # Forwarded-NPDU
        if bvlc_len < 12:
            return None
        origin_ip = ".".join(str(b) for b in data[4:8])
        origin_port = struct.unpack("!H", data[8:10])[0]
        pos = 10
    else:
        return None

    end = bvlc_len
    if pos + 2 > end:
        return None

    npdu_version = data[pos]
    npdu_control = data[pos + 1]
    if npdu_version != 0x01:
        return None
    pos += 2

    # Skip DNET/DLEN/DADR if present
    if npdu_control & 0x20:
        if pos + 3 > end:
            return None
        dlen = data[pos + 2]
        pos += 3 + dlen
        if pos > end:
            return None

    # Parse SNET/SLEN/SADR if present (message originated from behind a BACnet router)
    snet = None
    sadr = b""
    if npdu_control & 0x08:
        if pos + 3 > end:
            return None
        snet = struct.unpack("!H", data[pos : pos + 2])[0]
        slen = data[pos + 2]
        pos += 3
        if pos + slen > end:
            return None
        sadr = data[pos : pos + slen]
        pos += slen

    # Skip hop count if DNET was present
    if npdu_control & 0x20:
        pos += 1
        if pos > end:
            return None

    sender_ip_addr = format_bacnet_ip_address(origin_ip, origin_port)
    device_addr = (
        _format_routed_address(snet, sadr)
        if (snet is not None and len(sadr) > 0)
        else sender_ip_addr
    )
    router_ip = sender_ip_addr if (snet is not None and len(sadr) > 0) else None

    # Network Layer Message (e.g. I-Am-Router-To-Network)
    if npdu_control & 0x80:
        if pos >= end:
            return None
        msg_type = data[pos]
        pos += 1
        if msg_type == 0x01:  # I-Am-Router-To-Network
            networks = []
            while pos + 2 <= end:
                networks.append(struct.unpack("!H", data[pos : pos + 2])[0])
                pos += 2
            return {
                "kind": "router",
                "address": sender_ip_addr,
                "networks": networks,
            }
        return None

    # APDU
    if pos >= end:
        return None
    pdu_type = (data[pos] >> 4) & 0x0F

    # Unconfirmed-Request -> I-Am (service choice 0x00)
    if pdu_type == 1:
        if pos + 2 > end:
            return None
        service_choice = data[pos + 1]
        if service_choice != 0x00:
            return None
        tag_info = _read_bacnet_tag(data, pos + 2, end)
        if not tag_info:
            return None
        tag_num, is_context, lvt_type, length, val_pos = tag_info
        if not is_context and tag_num == 12 and lvt_type == "value" and length == 4:
            obj_id = struct.unpack("!I", data[val_pos : val_pos + 4])[0]
            obj_type = (obj_id >> 22) & 0x3FF
            dev_id = obj_id & 0x3FFFFF
            if obj_type == DEVICE_OBJECT_TYPE and dev_id < WILDCARD_DEVICE_ID:
                return {
                    "kind": "device",
                    "address": device_addr,
                    "device_id": dev_id,
                    "source": "i-am",
                    "router_ip": router_ip,
                    "snet": snet,
                }
        return None

    # Complex-ACK -> ReadProperty-ACK (service choice 0x0C)
    if pdu_type == 3:
        segmented = bool(data[pos] & 0x08)
        header_len = 5 if segmented else 3
        if pos + header_len > end:
            return None
        service_choice = data[pos + header_len - 1]
        if service_choice != 0x0C:
            return None

        cursor = pos + header_len
        ack_header_dev_id = None
        prop_val_dev_id = None
        in_prop_value = False

        while cursor < end:
            tag_info = _read_bacnet_tag(data, cursor, end)
            if not tag_info:
                break
            tag_num, is_context, lvt_type, length, val_pos = tag_info
            if is_context and tag_num == 3 and lvt_type == "opening":
                in_prop_value = True
                cursor = val_pos
                continue
            if is_context and tag_num == 3 and lvt_type == "closing":
                in_prop_value = False
                cursor = val_pos
                continue
            if lvt_type == "value":
                if not in_prop_value and is_context and tag_num == 0 and length == 4:
                    obj_id = struct.unpack("!I", data[val_pos : val_pos + 4])[0]
                    if ((obj_id >> 22) & 0x3FF) == DEVICE_OBJECT_TYPE:
                        cand = obj_id & 0x3FFFFF
                        if cand < WILDCARD_DEVICE_ID:
                            ack_header_dev_id = cand
                elif in_prop_value and not is_context and tag_num == 12 and length == 4:
                    obj_id = struct.unpack("!I", data[val_pos : val_pos + 4])[0]
                    if ((obj_id >> 22) & 0x3FF) == DEVICE_OBJECT_TYPE:
                        cand = obj_id & 0x3FFFFF
                        if cand < WILDCARD_DEVICE_ID:
                            prop_val_dev_id = cand
                cursor = val_pos + length
            else:
                cursor = val_pos

        resolved_id = prop_val_dev_id if prop_val_dev_id is not None else ack_header_dev_id
        if resolved_id is not None:
            return {
                "kind": "device",
                "address": device_addr,
                "device_id": resolved_id,
                "source": "read-property",
                "router_ip": router_ip,
                "snet": snet,
            }
        return None

    # Error (5), Reject (6), or Abort (7) still confirms a BACnet/IP device is listening there
    if pdu_type in (5, 6, 7):
        return {
            "kind": "bacnet_error",
            "address": device_addr,
            "pdu_type": pdu_type,
        }

    return None


def probe_bacnet_targets(
    hosts,
    broadcasts=None,
    local_address="",
    limits=None,
    timeout=3.0,
    send_delay=0.002,
    verbose=False,
):
    """Fast non-blocking UDP probe for discovering BACnet/IP devices & routers across VLANs.

    Sends:
      1. Optional directed-broadcast Who-Is + Who-Is-Router-To-Network to each broadcast target.
      2. Unicast Who-Is + ReadProperty(device:4194303, objectIdentifier) +
         Who-Is-Router-To-Network to each host target.

    Drains responses continuously during transmission and for `timeout` seconds after
    the last packet is sent (extending briefly while new responses keep arriving).

    Returns dict:
        {
            "devices": [(address, device_id), ...],
            "routers": {router_address: sorted_network_list, ...},
            "unresolved_hosts": [address, ...],
        }
    """
    broadcasts = list(broadcasts or [])
    hosts = list(hosts or [])

    bind_ip, bind_port = parse_local_bind_address(local_address)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if broadcasts:
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            except OSError:
                pass
        try:
            sock.bind((bind_ip, bind_port))
        except OSError:
            # Port 47808 may already be bound; ephemeral source port still receives unicast replies
            sock.bind((bind_ip, 0))
        sock.setblocking(False)

        discovered_devices = {}  # (address, device_id) -> source
        discovered_routers = {}  # router_address -> set(networks)
        error_hosts = set()
        resolved_addresses = set()

        def drain_responses():
            found_new = False
            while True:
                ready, _, _ = select.select([sock], [], [], 0)
                if not ready:
                    break
                try:
                    data, (src_ip, src_port) = sock.recvfrom(4096)
                except OSError:
                    break
                parsed = parse_bacnet_response(data, src_ip, src_port)
                if not parsed:
                    continue
                kind = parsed["kind"]
                if kind == "device":
                    addr = parsed["address"]
                    dev_id = int(parsed["device_id"])
                    if limits is not None:
                        if not (int(limits[0]) <= dev_id <= int(limits[1])):
                            continue
                    key = (addr, dev_id)
                    if key not in discovered_devices:
                        discovered_devices[key] = parsed["source"]
                        resolved_addresses.add(addr)
                        found_new = True
                        if verbose:
                            print(
                                f"  [probe] Discovered device {dev_id} at {addr} (via {parsed['source']})"
                            )
                    if parsed.get("router_ip") and parsed.get("snet") is not None:
                        discovered_routers.setdefault(parsed["router_ip"], set()).add(
                            int(parsed["snet"])
                        )
                elif kind == "router":
                    r_addr = parsed["address"]
                    nets = set(parsed.get("networks") or [])
                    if r_addr not in discovered_routers:
                        discovered_routers[r_addr] = set()
                    before_len = len(discovered_routers[r_addr])
                    discovered_routers[r_addr].update(nets)
                    if len(discovered_routers[r_addr]) > before_len or (
                        not nets and before_len == 0
                    ):
                        found_new = True
                        if verbose:
                            print(
                                f"  [probe] Discovered BACnet router at {r_addr} -> networks {sorted(discovered_routers[r_addr])}"
                            )
                elif kind == "bacnet_error":
                    error_hosts.add(parsed["address"])
            return found_new

        # 1. Send directed broadcasts if any
        if broadcasts:
            bcast_whois = build_whois_packet(limits=limits, broadcast=True)
            bcast_router = build_whois_router_packet(broadcast=True)
            for bcast_ip, bcast_port in broadcasts:
                for pkt in (bcast_router, bcast_whois):
                    try:
                        sock.sendto(pkt, (bcast_ip, int(bcast_port)))
                    except OSError as exc:
                        if verbose:
                            print(
                                f"  [probe] Directed broadcast to {bcast_ip}:{bcast_port} failed: {exc}"
                            )
                drain_responses()

        # 2. Send unicast probes to every host IP
        if hosts:
            unicast_whois = build_whois_packet(limits=limits, broadcast=False)
            unicast_router = build_whois_router_packet(broadcast=False)
            probe_dev_id = (
                int(limits[0])
                if (limits is not None and int(limits[0]) == int(limits[1]))
                else WILDCARD_DEVICE_ID
            )

            for idx, (host_ip, host_port) in enumerate(hosts):
                invoke_id = (idx % 254) + 1
                read_pkt = build_read_device_id_packet(
                    invoke_id=invoke_id, device_id=probe_dev_id
                )
                for pkt in (unicast_whois, read_pkt, unicast_router):
                    try:
                        sock.sendto(pkt, (host_ip, int(host_port)))
                    except OSError:
                        pass

                if send_delay > 0 and len(hosts) > 1:
                    time.sleep(send_delay)
                if (idx + 1) % 16 == 0:
                    drain_responses()

        # 3. Collect remaining replies until timeout expires without new discoveries
        wait_timeout = max(0.2, float(timeout))
        deadline = time.monotonic() + wait_timeout
        max_deadline = time.monotonic() + max(wait_timeout * 2.5, wait_timeout + 2.0)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            ready, _, _ = select.select([sock], [], [], min(0.1, remaining))
            if ready:
                if drain_responses():
                    # Extend slightly when devices are still responding
                    deadline = min(max_deadline, time.monotonic() + min(1.0, wait_timeout))

        devices_list = sorted(discovered_devices.keys(), key=lambda x: (x[1], x[0]))
        routers_map = {
            r_addr: sorted(nets) for r_addr, nets in discovered_routers.items()
        }
        unresolved = sorted(addr for addr in error_hosts if addr not in resolved_addresses)
        return {
            "devices": devices_list,
            "routers": routers_map,
            "unresolved_hosts": unresolved,
        }
    finally:
        try:
            sock.close()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Device Normalization & BAC0 Discovery Helpers
# ---------------------------------------------------------------------------


def normalize_device_entries(raw_devices):
    """Normalizes mixed 2-tuple (address, id) and 4-tuple (name, vendor, address, id) entries.

    Returns deduplicated list of 4-tuples: (name, manufacturer, address_str, device_id_int).
    """
    by_key = {}
    order = []

    for entry in raw_devices or []:
        if not isinstance(entry, (list, tuple)):
            continue
        if len(entry) >= 4:
            name, manufacturer, address, device_id = (
                str(entry[0]),
                str(entry[1]),
                str(entry[2]),
                int(entry[3]),
            )
        elif len(entry) == 2:
            address, device_id = str(entry[0]), int(entry[1])
            name, manufacturer = f"Unknown_{device_id}", ""
        else:
            continue

        key = (address, device_id)
        if key not in by_key:
            by_key[key] = (name, manufacturer, address, device_id)
            order.append(key)
        else:
            # Prefer real name/manufacturer over Unknown placeholder
            existing = by_key[key]
            if existing[0].startswith("Unknown_") and not name.startswith("Unknown_"):
                by_key[key] = (name, manufacturer, address, device_id)

    return [by_key[k] for k in order]


def collect_bac0_devices(bacnet):
    """Collects discovered devices from both bacnet.devices and bacnet.discoveredDevices."""
    collected = []

    raw_devices = getattr(bacnet, "devices", None)
    if raw_devices:
        collected.extend(raw_devices)

    discovered_map = getattr(bacnet, "discoveredDevices", None)
    if isinstance(discovered_map, dict):
        for key in discovered_map.keys():
            if isinstance(key, (list, tuple)) and len(key) == 2:
                collected.append((str(key[0]), int(key[1])))
    elif isinstance(discovered_map, (list, tuple, set)):
        for entry in discovered_map:
            if isinstance(entry, (list, tuple)) and len(entry) >= 2:
                collected.append(entry)

    return normalize_device_entries(collected)


def filter_devices_by_limits(devices, limits):
    """Filters normalized devices to those whose device_id is within limits=(low, high)."""
    if limits is None:
        return devices
    low_id, high_id = int(limits[0]), int(limits[1])
    return [dev for dev in devices if low_id <= int(dev[3]) <= high_id]


def address_matches_target(device_address, target_ip, target_port=DEFAULT_BACNET_PORT):
    """Checks exact IP[:port] match without the IP-prefix substring bug (e.g. .1 matching .10)."""
    addr_str = str(device_address).strip()
    expected_default = format_bacnet_ip_address(target_ip, target_port)
    expected_with_port = f"{target_ip}:{int(target_port)}"
    return addr_str in (expected_default, expected_with_port)


def discover_devices_behind_routers(
    bacnet, routers_map, limits=None, target_networks=None, wait_seconds=2.5
):
    """Queries discovered cross-VLAN BACnet routers and discovers downstream devices."""
    if not routers_map:
        return []

    allowed_nets = set(target_networks) if target_networks else None
    discovered = []

    for router_addr, router_nets in routers_map.items():
        nets_to_scan = (
            [n for n in router_nets if n in allowed_nets]
            if allowed_nets is not None
            else list(router_nets)
        )
        if not nets_to_scan:
            continue

        print(
            f"Querying BACnet router at {router_addr} for downstream network(s): {nets_to_scan}..."
        )
        try:
            bacnet.whois_router_to_network(network=None, destination=router_addr)
        except Exception as exc:
            print(f"Warning: whois_router_to_network to {router_addr} failed: {exc}")

        if hasattr(bacnet, "use_router"):
            for net in nets_to_scan:
                try:
                    bacnet.use_router((router_addr, net))
                except Exception:
                    pass

        time.sleep(0.5)

        for net in nets_to_scan:
            whois_arg = (
                f"{net}:* {int(limits[0])} {int(limits[1])}"
                if limits is not None
                else f"{net}:*"
            )
            try:
                bacnet.whois(whois_arg, global_broadcast=False)
            except Exception as exc:
                print(f"Warning: Who-Is on network {net} via {router_addr} failed: {exc}")

    time.sleep(wait_seconds)
    discovered = collect_bac0_devices(bacnet)
    return filter_devices_by_limits(discovered, limits)


# -- Direct Device Discovery Function --
def find_single_device(
    bacnet,
    device_ip,
    device_id=None,
    port=DEFAULT_BACNET_PORT,
    limits=None,
    probe_result=None,
    target_networks=None,
):
    """Finds BACnet device(s) at a known IP address (works locally and across VLANs)."""
    target_addr = format_bacnet_ip_address(device_ip, port)
    found = []

    # 1. Include any devices already found by the fast cross-VLAN UDP probe
    if probe_result:
        for addr, dev_id in probe_result.get("devices", []):
            found.append((f"Unknown_{dev_id}", "", addr, int(dev_id)))

    # 2. If user explicitly provided -b <device_id>, verify directly via unicast read
    if device_id is not None:
        dev_id_int = int(device_id)
        already = any(
            address_matches_target(d[2], device_ip, port) and int(d[3]) == dev_id_int
            for d in found
        )
        if not already:
            print(
                f"Querying device {dev_id_int} directly at {target_addr} via unicast..."
            )
            obj_name = safe_read_property(
                bacnet, target_addr, "device", dev_id_int, "objectName"
            )
            if obj_name is not None:
                found.append((str(obj_name), "", target_addr, dev_id_int))
            else:
                # Still attempt enumeration even if objectName alone failed
                found.append((f"Unknown_{dev_id_int}", "", target_addr, dev_id_int))

    # 3. If not yet found, try targeted unicast Who-Is (global_broadcast=False) + wildcard 4194303 via BAC0
    if not found:
        print(f"Sending targeted unicast Who-Is to {target_addr}...")
        try:
            bacnet.whois_router_to_network(network=None, destination=target_addr)
        except Exception:
            pass
        try:
            whois_arg = (
                f"{target_addr} {int(limits[0])} {int(limits[1])}"
                if limits is not None
                else target_addr
            )
            bacnet.whois(whois_arg, global_broadcast=False)
            time.sleep(2)
        except Exception as exc:
            print(f"Warning: targeted Who-Is to {target_addr} failed: {exc}")

        for dev in collect_bac0_devices(bacnet):
            if address_matches_target(dev[2], device_ip, port):
                found.append(dev)

    if not found:
        print(
            f"No I-Am received from {target_addr}; trying unicast wildcard ReadProperty (device {WILDCARD_DEVICE_ID})..."
        )
        wildcard_resp = safe_read_property(
            bacnet, target_addr, "device", WILDCARD_DEVICE_ID, "objectIdentifier"
        )
        resolved_id = _extract_device_id_from_bac0_value(wildcard_resp)
        if resolved_id is not None:
            print(
                f"Device responded to wildcard read. Address: {target_addr}, Instance ID: {resolved_id}"
            )
            found.append((f"Unknown_{resolved_id}", "", target_addr, resolved_id))

    # 4. If this IP is a BACnet router with downstream networks, also discover devices behind it
    if probe_result and probe_result.get("routers"):
        routed = discover_devices_behind_routers(
            bacnet,
            probe_result["routers"],
            limits=limits,
            target_networks=target_networks,
        )
        found.extend(routed)

    found = filter_devices_by_limits(normalize_device_entries(found), limits)
    for _, _, addr, inst_id in found:
        print(f"Device discovered. Address: {addr}, Instance ID: {inst_id}")
    return found


def _extract_device_id_from_bac0_value(val):
    """Extracts integer device ID from BAC0 read() result for objectIdentifier."""
    if val is None:
        return None
    if isinstance(val, (list, tuple)) and len(val) == 2:
        if str(val[0]).lower() == "device":
            try:
                dev_id = int(val[1])
                if dev_id < WILDCARD_DEVICE_ID:
                    return dev_id
            except (TypeError, ValueError):
                return None
    if isinstance(val, int) and 0 <= val < WILDCARD_DEVICE_ID:
        return val
    return None


# -- Device Discovery Function --
def discover_devices(bacnet, subnet_broadcast, interval, checks, limits=None):
    """Discovers BACnet devices using a directed subnet broadcast and stability loop."""
    print(
        f"Sending directed Who-Is to {subnet_broadcast} and entering stable discovery loop..."
    )
    try:
        bacnet.whois_router_to_network(network=None, destination=subnet_broadcast)
    except Exception:
        pass
    whois_arg = (
        f"{subnet_broadcast} {int(limits[0])} {int(limits[1])}"
        if limits is not None
        else subnet_broadcast
    )
    bacnet.whois(whois_arg, global_broadcast=False)

    last_device_count = 0
    stability_counter = 0
    while stability_counter < checks:
        time.sleep(interval)

        current_devices = collect_bac0_devices(bacnet)
        current_device_count = len(current_devices)
        if current_device_count > last_device_count:
            print(f"Found new device(s). Total now: {current_device_count}.")
            stability_counter = 0
        else:
            stability_counter += 1
        last_device_count = current_device_count

    print("BACnet directed-broadcast discovery completed.")
    return filter_devices_by_limits(collect_bac0_devices(bacnet), limits)


def discover_cross_vlan_targets(
    target_spec,
    local_address="",
    default_port=DEFAULT_BACNET_PORT,
    limits=None,
    timeout=3.0,
    treat_255_as_broadcast=False,
    verbose=False,
):
    """Runs fast UDP cross-VLAN discovery for subnets, IP ranges, broadcast IPs, or device IPs.

    Must be invoked before BAC0.lite() binds UDP port 47808 so the probe can bind 47808
    (with graceful fallback to an ephemeral source port if 47808 is unavailable).
    """
    parsed = parse_target_spec(
        target_spec,
        default_port=default_port,
        treat_255_as_broadcast=treat_255_as_broadcast,
    )
    hosts = parsed["hosts"]
    broadcasts = parsed["broadcasts"]
    fallback_subnets = parsed["fallback_subnets"]

    if broadcasts and not hosts:
        bcast_desc = ", ".join(format_bacnet_ip_address(ip, p) for ip, p in broadcasts)
        print(f"Probing directed broadcast target(s): {bcast_desc}...")
        result = probe_bacnet_targets(
            hosts=[],
            broadcasts=broadcasts,
            local_address=local_address,
            limits=limits,
            timeout=timeout,
            verbose=verbose,
        )
        if not result["devices"] and not result["routers"] and fallback_subnets:
            fallback_hosts = []
            for net, port in fallback_subnets:
                for ip_obj in net.hosts():
                    fallback_hosts.append((str(ip_obj), port))
            print(
                f"No devices replied to directed broadcast (often blocked across VLANs). "
                f"Falling back to unicast sweep across {len(fallback_hosts)} host(s)..."
            )
            result = probe_bacnet_targets(
                hosts=fallback_hosts,
                broadcasts=[],
                local_address=local_address,
                limits=limits,
                timeout=timeout,
                verbose=verbose,
            )
        return result

    print(
        f"Probing {len(hosts)} unicast host(s)"
        + (f" and {len(broadcasts)} broadcast address(es)" if broadcasts else "")
        + " across VLANs..."
    )
    return probe_bacnet_targets(
        hosts=hosts,
        broadcasts=broadcasts,
        local_address=local_address,
        limits=limits,
        timeout=timeout,
        verbose=verbose,
    )


# ---------------------------------------------------------------------------
# Property Reading & Point Enumeration (with Cross-VLAN Fallbacks)
# ---------------------------------------------------------------------------


def safe_read_property(bacnet, address, obj_type, obj_inst, prop_name):
    """Reads a single BACnet property, returning None on error."""
    try:
        return bacnet.read(f"{address} {obj_type} {obj_inst} {prop_name}")
    except Exception:
        return None


def read_device_object_list(bacnet, address, device_id):
    """Reads a device's objectList, falling back to index-by-index array reading if needed."""
    try:
        object_list = bacnet.read(f"{address} device {device_id} objectList")
        if isinstance(object_list, list) and object_list:
            return object_list
    except Exception as exc:
        print(
            f"Note: bulk objectList read failed for {address}/{device_id} ({exc}); "
            "falling back to index-by-index objectList enumeration..."
        )

    count_raw = safe_read_property(bacnet, address, "device", device_id, "objectList 0")
    try:
        count = int(count_raw)
    except (TypeError, ValueError):
        return []

    object_list = []
    for idx in range(1, count + 1):
        item = safe_read_property(
            bacnet, address, "device", device_id, f"objectList {idx}"
        )
        if isinstance(item, (list, tuple)) and len(item) == 2:
            object_list.append((item[0], item[1]))
    return object_list


def _read_point_properties_direct(bacnet, address, obj_type, obj_inst):
    """Reads point metadata & value via readMultiple with individual-read fallback."""
    props_to_read = ["objectName", "presentValue", "description"]
    if obj_type in BINARY_OBJECT_TYPES:
        props_to_read.extend(["inactiveText", "activeText"])
    elif obj_type in MULTISTATE_OBJECT_TYPES:
        props_to_read.append("stateText")
    else:
        props_to_read.append("units")

    values = {}
    try:
        raw = bacnet.readMultiple(
            f"{address} {obj_type} {obj_inst} {' '.join(props_to_read)}"
        )
        if isinstance(raw, dict):
            values = raw
        elif isinstance(raw, (list, tuple)) and len(raw) == len(props_to_read):
            values = dict(zip(props_to_read, raw))
    except Exception:
        values = {}

    if not values:
        for prop in props_to_read:
            val = safe_read_property(bacnet, address, obj_type, obj_inst, prop)
            if val is not None:
                values[prop] = val

    point_name = values.get("objectName")
    if point_name is None or str(point_name).strip() == "":
        point_name = f"{obj_type}_{obj_inst}"
    else:
        point_name = str(point_name)

    present_value = values.get("presentValue", "")
    description = values.get("description", "")
    if description is None:
        description = ""

    if obj_type in BINARY_OBJECT_TYPES:
        inactive_txt = values.get("inactiveText")
        active_txt = values.get("activeText")
        if inactive_txt is not None or active_txt is not None:
            units_or_states = (
                f"{inactive_txt if inactive_txt is not None else 'inactive'}, "
                f"{active_txt if active_txt is not None else 'active'}"
            )
        else:
            units_or_states = ""
    elif obj_type in MULTISTATE_OBJECT_TYPES:
        state_text = values.get("stateText")
        units_or_states = state_text if state_text is not None else ""
    else:
        units = values.get("units")
        units_or_states = units if units is not None else ""

    return {
        "point_name": point_name,
        "value": present_value,
        "units_or_states": units_or_states,
        "description": description,
    }


def enumerate_points_direct(
    output_path, verbose, bacnet, address, device_id, file_name_identifier, dev_name
):
    """Enumerates points directly via unicast objectList + ReadProperty(Multiple).

    Used as a resilient fallback when BAC0.device() fails across VLANs or on devices
    that lack segmentation / ReadPropertyMultiple support.
    """
    sanitized_dev_name = sanitize_device_name(dev_name)
    object_list = read_device_object_list(bacnet, address, device_id)
    if not object_list:
        print(f"No objects found or readable for {dev_name} ({address}/{device_id})")
        return pd.DataFrame()

    lst = {}
    for item in object_list:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            continue
        obj_type, obj_inst = item[0], item[1]
        if not isinstance(obj_type, str) or obj_type in NON_POINT_OBJECT_TYPES:
            continue
        try:
            props = _read_point_properties_direct(bacnet, address, obj_type, obj_inst)
            point_name = props["point_name"]
            if point_name in lst:
                point_name = f"{point_name}_{obj_type}_{obj_inst}"
            lst[point_name] = {
                "device_name": dev_name,
                "sanitized_device_name": sanitized_dev_name,
                "value": props["value"],
                "units_or_states": props["units_or_states"],
                "description": props["description"],
                "object": f"{obj_type}:{obj_inst}",
                "cloud_device_id": "",
                "cloud_point_name": "",
                "cloud_value": "",
                "validation_status": "",
            }
        except Exception as exc:
            print(
                f"Warning: skipped reading {obj_type}:{obj_inst} on {dev_name} due to error: {exc}"
            )
            continue

    df = pd.DataFrame.from_dict(lst, orient="index")
    df.index.name = "point_name"
    df.to_csv(os.path.join(output_path, "%s.csv" % file_name_identifier))
    if verbose and not df.empty:
        print(tabulate(df, headers="keys", tablefmt="psql"))
    return df


# -- Point Enumeration Function --
def enumerate_device_points(bacnet, discovered_devices):
    """Iterates through discovered devices to read their properties and enumerate their objects.

    Returns a tuple: (devices_df, objects_by_device_dict).
    """
    device_properties = [
        "objectName",
        "vendorName",
        "modelName",
        "serialNumber",
        "description",
    ]
    all_devices_data = []
    objects_by_device = {}

    normalized = normalize_device_entries(discovered_devices)
    logging.info(
        f"Found {len(normalized)} device(s) to process. Starting enumeration..."
    )

    for _, _, address, instance_id in normalized:
        logging.info(f"--- Processing Device at {address} (Instance: {instance_id}) ---")

        device_info = {"deviceAddress": address, "deviceInstance": instance_id}
        try:
            raw_props = bacnet.readMultiple(
                f"{address} device {instance_id} {' '.join(device_properties)}"
            )
            if isinstance(raw_props, dict):
                props = raw_props
            elif isinstance(raw_props, (list, tuple)) and len(raw_props) == len(
                device_properties
            ):
                props = dict(zip(device_properties, raw_props))
            else:
                props = {
                    prop: safe_read_property(
                        bacnet, address, "device", instance_id, prop
                    )
                    for prop in device_properties
                }
            device_info["deviceName"] = props.get("objectName")
            device_info.update({k: v for k, v in props.items() if k != "objectName"})
            all_devices_data.append(device_info)
        except Exception as e:
            logging.error(
                f"  - Could not read properties from device {instance_id}, skipping. Error: {e}"
            )
            continue

        object_list = read_device_object_list(bacnet, address, instance_id)
        if not object_list:
            logging.warning(f"  - No objects found for device {instance_id}.")
            objects_by_device[instance_id] = pd.DataFrame()
            continue

        device_objects_data = []
        logging.info(f"  Enumerating {len(object_list)} objects...")
        for obj_type, obj_instance in object_list:
            if not isinstance(obj_type, str) or obj_type in NON_POINT_OBJECT_TYPES:
                continue

            row_data = {"objectType": obj_type, "objectInstance": obj_instance}
            try:
                props = _read_point_properties_direct(
                    bacnet, address, obj_type, obj_instance
                )
                row_data["objectName"] = props["point_name"]
                row_data["description"] = props["description"]
                row_data["presentValue"] = props["value"]
                row_data["units"] = props["units_or_states"]
            except Exception as e:
                logging.warning(
                    f"    - Could not read properties for {obj_type} {obj_instance}: {e}"
                )

            device_objects_data.append(row_data)

        objects_by_device[instance_id] = pd.DataFrame(device_objects_data)

    return pd.DataFrame(all_devices_data), objects_by_device


def create_data(output_path, verbose, discovered_devices, network, devicesonly):
    devices = {}
    points = {}
    for each in normalize_device_entries(discovered_devices):
        name, _, address, device_id = each

        custom_obj_list = None
        sanitized_dev_name = sanitize_device_name(name)
        combined_id_name = f"{device_id}_{sanitized_dev_name}"

        dev_obj = None
        try:
            dev_obj = BAC0.device(
                address, device_id, network, poll=0, object_list=custom_obj_list
            )
            devices[combined_id_name] = dev_obj
        except Exception as e:
            print(
                f"Note: BAC0.device creation failed for {sanitized_dev_name} at {address} ({e}); "
                "falling back to direct unicast point enumeration."
            )

        if not devicesonly:
            df = pd.DataFrame()
            if dev_obj is not None:
                try:
                    df = make_points(
                        output_path, verbose, dev_obj, combined_id_name, name
                    )
                except Exception as e:
                    print(
                        f"Note: BAC0 point enumeration failed for {sanitized_dev_name} ({e}); "
                        "falling back to direct unicast point enumeration."
                    )

            if df.empty:
                try:
                    df = enumerate_points_direct(
                        output_path,
                        verbose,
                        network,
                        address,
                        device_id,
                        combined_id_name,
                        name,
                    )
                except Exception as e:
                    print(
                        f"Skipping points for device {sanitized_dev_name} due to enumeration error: {e}"
                    )

            if not df.empty:
                points[combined_id_name] = df

    return (devices, points)


def make_device_info_simple(output_path, verbose, dev, network):
    lst = {}

    if len(dev) == 2:
        address, device_id = dev
        fallback_name = f"Unknown_{device_id}"
        fallback_vendor = ""
    else:
        fallback_name, fallback_vendor, address, device_id = dev

    object_name = fallback_name or f"Unknown_{device_id}"
    vendor_name = fallback_vendor or ""
    firmware_version = ""
    model_name = ""
    serial_number = ""
    description = ""
    location = ""
    application_software_version = ""

    device_props = [
        "objectName",
        "vendorName",
        "firmwareRevision",
        "modelName",
        "serialNumber",
        "description",
        "location",
        "applicationSoftwareVersion",
    ]

    read_ok = False
    try:
        results = network.readMultiple(
            f"{address} device {device_id} {' '.join(device_props)}"
        )

        if isinstance(results, dict) and results:
            object_name = results.get("objectName", object_name)
            vendor_name = results.get("vendorName", vendor_name)
            firmware_version = results.get("firmwareRevision", firmware_version)
            model_name = results.get("modelName", model_name)
            serial_number = results.get("serialNumber", serial_number)
            description = results.get("description", description)
            location = results.get("location", location)
            application_software_version = results.get(
                "applicationSoftwareVersion", application_software_version
            )
            read_ok = True
        elif isinstance(results, (list, tuple)) and len(results) == 8:
            (
                object_name,
                vendor_name,
                firmware_version,
                model_name,
                serial_number,
                description,
                location,
                application_software_version,
            ) = results
            read_ok = True
    except Exception as err:
        print(
            f"Warning: readMultiple failed for standard properties from {address}/{device_id}. "
            f"Falling back to individual property reads. ({err})"
        )

    if not read_ok:
        prop_values = {}
        for prop in device_props:
            val = safe_read_property(network, address, "device", device_id, prop)
            if val is not None:
                prop_values[prop] = val
        object_name = prop_values.get("objectName", object_name)
        vendor_name = prop_values.get("vendorName", vendor_name)
        firmware_version = prop_values.get("firmwareRevision", firmware_version)
        model_name = prop_values.get("modelName", model_name)
        serial_number = prop_values.get("serialNumber", serial_number)
        description = prop_values.get("description", description)
        location = prop_values.get("location", location)
        application_software_version = prop_values.get(
            "applicationSoftwareVersion", application_software_version
        )

    sanitized_dev_name = sanitize_device_name(object_name)

    lst = {
        "device_name": object_name,
        "sanitized_device_name": sanitized_dev_name,
        "device_vendor": vendor_name,
        "device_model": model_name,
        "device_firmware": firmware_version,
        "description": description,
        "location": location,
        "device_application_version": application_software_version,
        "device_serial_number": serial_number,
        "ip_address": address,
        "device_id": device_id,
    }

    df = pd.DataFrame.from_dict(lst, orient="index")
    df.index.name = "property"
    df.rename(columns={0: "value"}, inplace=True)

    if verbose:
        print(tabulate(df, headers="keys", tablefmt="psql"))
    return df


def make_device_info(output_path, verbose, dev, network):
    lst = {}

    name, vendor, address, device_id = dev
    sanitized_dev_name = sanitize_device_name(name)

    try:
        device = BAC0.device(address, device_id, network, poll=0)
    except Exception as e:
        print(f"Error initializing BAC0 device {name}: {e}")
        return pd.DataFrame()

    try:
        description = device.bacnet_properties.get("description", "")
    except Exception:
        description = ""

    try:
        location = device.bacnet_properties.get("location", "")
    except Exception:
        location = ""

    try:
        application_software_version = device.bacnet_properties.get(
            "applicationSoftwareVersion", ""
        )
    except Exception:
        application_software_version = ""

    try:
        firmware_revision = device.bacnet_properties.get("firmwareRevision", "")
    except Exception:
        firmware_revision = ""

    try:
        vendor_name = device.bacnet_properties.get("vendorName", "")
    except Exception:
        vendor_name = ""

    try:
        model_name = device.bacnet_properties.get("modelName", "")
    except Exception:
        model_name = ""

    try:
        serial_number = device.bacnet_properties.get("serialNumber", "")
    except Exception:
        serial_number = ""

    lst = {
        "device_name": name,
        "sanitized_device_name": sanitized_dev_name,
        "device_vendor": vendor_name,
        "device_model": model_name,
        "device_firmware": firmware_revision,
        "description": description,
        "location": location,
        "device_application_version": application_software_version,
        "device_serial_number": serial_number,
        "ip_address": address,
        "device_id": device_id,
    }
    df = pd.DataFrame.from_dict(lst, orient="index")
    df.index.name = "property"
    df.rename(columns={0: "value"}, inplace=True)
    if verbose:
        print(tabulate(df, headers="keys", tablefmt="psql"))
    return df


def make_points(output_path, verbose, dev, file_name_identifier, dev_name):
    lst = {}
    sanitized_dev_name = sanitize_device_name(dev_name)

    if not hasattr(dev, "points"):
        print(f"No points found or accessible for {dev_name}")
        return pd.DataFrame()

    for each in dev.points:
        try:
            point_name = getattr(each.properties, "name", "unknown_point")
            units_state = getattr(each.properties, "units_state", "")
            desc = getattr(each.properties, "description", "")
            obj_type = getattr(each.properties, "type", "unknown")
            obj_address = getattr(each.properties, "address", "unknown")
            last_val = getattr(each, "lastValue", "")

            if point_name in lst:
                point_name = f"{point_name}_{obj_type}_{obj_address}"

            lst[point_name] = {
                "device_name": dev_name,
                "sanitized_device_name": sanitized_dev_name,
                "value": last_val,
                "units_or_states": units_state,
                "description": desc,
                "object": f"{obj_type}:{obj_address}",
                "cloud_device_id": "",
                "cloud_point_name": "",
                "cloud_value": "",
                "validation_status": "",
            }
        except Exception as e:
            print(f"Warning: skipped reading a point on {dev_name} due to error: {e}")
            continue

    df = pd.DataFrame.from_dict(lst, orient="index")
    df.index.name = "point_name"

    df.to_csv(os.path.join(output_path, "%s.csv" % file_name_identifier))
    if verbose:
        print(tabulate(df, headers="keys", tablefmt="psql"))
    return df


def sanitize_excel_sheet_name(input_string):
    """Sanitizes a string for use as an Excel worksheet tab name."""
    s = str(input_string)
    # Remove all characters that break Excel sheet names
    s = re.sub(r"[\\/*?:\[\]]", "_", s)

    if s.lower() == "history":
        s = "History_dev"

    if not s.strip():
        s = "Unknown_Device"

    # Enforce absolute 31 character limit
    s = s[:31]
    return s


def make_sheet(devices_df, dfs, sheet_filename):
    print("Compiling final Excel spreadsheet...")
    try:
        with pd.ExcelWriter(sheet_filename, engine="xlsxwriter") as writer:
            # 1. Sanitize the main "devices" tab too
            devices_df.to_excel(writer, sheet_name="devices_list")
            used_sheet_names = {"devices_list"}

            for k, v in dfs.items():
                # 2. Force conversion to string and sanitize
                raw_name = str(k)
                safe_sheet_name = sanitize_excel_sheet_name(raw_name)

                # 3. Handle duplicates
                original_safe = safe_sheet_name
                counter = 1
                while safe_sheet_name in used_sheet_names:
                    suffix = f"_{counter}"
                    # Ensure we leave room for the counter
                    safe_sheet_name = original_safe[: 31 - len(suffix)] + suffix
                    counter += 1

                used_sheet_names.add(safe_sheet_name)

                try:
                    v.to_excel(writer, sheet_name=safe_sheet_name)
                except Exception as e:
                    print(
                        f"Could not write sheet '{safe_sheet_name}' (from '{raw_name}'): {e}"
                    )
                    pass
        print(f"Devices point lists written successfully to file {sheet_filename}")
    except Exception as e:
        print(f"Failed to finalize the Excel file. Details: {e}")


def sanitize_unix_command(input_string):
    offending_unix_chars = r"[;&|<>`'$(){}\[\]#\s:/]"
    sanitized_string = ""
    try:
        sanitized_string = re.sub(offending_unix_chars, "_", str(input_string))
    except Exception:
        sanitized_string = "Unknown"
    return sanitized_string


def sanitize_spreadsheet_tabs(input_string):
    sanitized_string = str(input_string).replace("\t", "_")
    return sanitized_string


def sanitize_device_name(input_string):
    sanitized_unix = sanitize_unix_command(input_string)
    sanitized_both = sanitize_spreadsheet_tabs(sanitized_unix)
    return sanitized_both


def string_to_integer_list(comma_separated_string):
    if not comma_separated_string.strip():
        return []

    string_numbers = comma_separated_string.split(",")
    integer_list = []
    for s in string_numbers:
        try:
            number = int(s.strip())
            integer_list.append(number)
        except ValueError:
            print(f"Warning: Invalid integer format: '{s.strip()}', skipping.")
    return integer_list


def should_exclude_device(device, exclude_list):
    """Checks if a discovered device should be excluded from the scan."""
    if not exclude_list:
        return False

    try:
        if len(device) == 2:
            address, device_id = device
        else:
            name, manufacturer, address, device_id = device
    except Exception:
        return False

    device_id_str = str(device_id).strip()

    for excl in exclude_list:
        excl = excl.strip()
        if not excl:
            continue
        if device_id_str == excl:
            return True

    return False


def build_parser():
    parser = argparse.ArgumentParser(
        description="Discover BACnet devices and enumerate their points locally or across VLANs."
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        default=False,
        help="increase the verbosity level (optional)",
    )
    parser.add_argument(
        "-x",
        "--export",
        default="bacnet-scan.xlsx",
        help="spreadsheet file name for scan results",
    )
    parser.add_argument(
        "-a",
        "--address",
        default="",
        help="IP address (with optional /mask and :port) of local BACnet interface (optional)",
    )
    parser.add_argument(
        "-n",
        "--networks",
        default="",
        help="comma separated target list of BACnet networks (optional)",
    )
    parser.add_argument(
        "-b",
        "--bacnetid",
        default="",
        help="restrict the scan to only one device with this BACnet ID",
    )
    parser.add_argument(
        "-r",
        "--range",
        default="",
        help="restrict the scan to a device ID range (<start>,<end>)",
    )
    parser.add_argument(
        "-d",
        "--deviceonly",
        action="store_true",
        default=False,
        help="only execute device discovery (skip point enumeration)",
    )
    parser.add_argument(
        "-g",
        "--globalscan",
        action="store_true",
        default=False,
        help="execute a global broadcast BACnet scan",
    )
    parser.add_argument(
        "-s",
        "--subnet",
        "--subnet_broadcast",
        dest="subnet",
        default="",
        help=(
            "target subnet(s) across VLANs in CIDR notation (e.g. 10.20.30.0/24), "
            "IP range (e.g. 10.20.30.1-50), or subnet broadcast address (e.g. 10.20.30.255)"
        ),
    )
    parser.add_argument(
        "-i",
        "--ip",
        default="",
        help=(
            "target device IP address(es) across VLANs (e.g. 10.20.30.40, "
            "10.20.30.40:47808, or comma-separated list)"
        ),
    )
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_BACNET_PORT,
        help=f"default target BACnet/IP UDP port for -s/-i/--bbmd (default: {DEFAULT_BACNET_PORT})",
    )
    parser.add_argument(
        "--bbmd",
        default="",
        help="BBMD IP[:port] to register as a BACnet Foreign Device across VLANs (optional)",
    )
    parser.add_argument(
        "--bbmd-ttl",
        type=int,
        default=900,
        help="Foreign Device registration TTL in seconds when using --bbmd (default: 900)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=3.0,
        help="response wait timeout in seconds for cross-VLAN subnet/IP discovery (default: 3.0)",
    )
    parser.add_argument(
        "-e",
        "--exclude",
        default="",
        help="comma separated list of BACnet device IDs to exclude from scan (optional)",
    )
    return parser


def main(argv=None):
    show_title()

    parser = build_parser()
    args = parser.parse_args(argv)

    if args.verbose:
        print("program arguments:")
        print(args)
        BAC0.log_level("info")
    else:
        BAC0.log_level("silence")

    BACNET_IP_ADDRESS = args.address
    SHEET_FILENAME = args.export
    SHEET_FILENAME_NAME, SHEET_FILENAME_EXT = os.path.splitext(SHEET_FILENAME)
    BACNET_NETWORKS = args.networks
    BACNET_DEVICE_ID = args.bacnetid
    BACNET_RANGE = args.range
    BACNET_GLOBAL_SCAN = args.globalscan
    DEVICE_ONLY_SCAN = args.deviceonly
    TARGET_SUBNET = args.subnet
    TARGET_IP_ADDRESS = args.ip
    TARGET_PORT = args.port
    BBMD_ADDRESS = normalize_bbmd_address(args.bbmd, default_port=TARGET_PORT)
    BBMD_TTL = args.bbmd_ttl
    PROBE_TIMEOUT = args.timeout

    device_limits = parse_device_id_limits(BACNET_DEVICE_ID, BACNET_RANGE)
    target_networks = string_to_integer_list(BACNET_NETWORKS) if BACNET_NETWORKS else []

    # Pre-BAC0 fast cross-VLAN UDP discovery when -s/--subnet or -i/--ip is specified
    # (runs before BAC0.lite binds UDP 47808 so it can catch both unicast replies and I-Am replies)
    probe_result = None
    if TARGET_SUBNET != "" or TARGET_IP_ADDRESS != "":
        combined_target = ",".join(
            part for part in (TARGET_SUBNET, TARGET_IP_ADDRESS) if part.strip()
        )
        probe_result = discover_cross_vlan_targets(
            combined_target,
            local_address=BACNET_IP_ADDRESS,
            default_port=TARGET_PORT,
            limits=device_limits,
            timeout=PROBE_TIMEOUT,
            treat_255_as_broadcast=bool(TARGET_SUBNET.strip()),
            verbose=args.verbose,
        )

    print(("Bacnet Global Scan:", BACNET_GLOBAL_SCAN))
    print("Initializing BAC0 client...")

    lite_kwargs = {"deviceId": 4194300, "modelName": "bacnet-scan"}
    if BACNET_IP_ADDRESS != "":
        lite_kwargs["ip"] = BACNET_IP_ADDRESS
    if BBMD_ADDRESS != "":
        print(f"Registering as Foreign Device with BBMD {BBMD_ADDRESS} (TTL={BBMD_TTL}s)...")
        lite_kwargs["bbmdAddress"] = BBMD_ADDRESS
        lite_kwargs["bbmdTTL"] = BBMD_TTL

    bacnet = None
    try:
        bacnet = BAC0.lite(**lite_kwargs)
    except Exception as e:
        print(f"Failed to initialize BAC0 client: {e}")
        sys.exit(1)

    try:
        # Step 1: Discover Devices
        discovered_devices = []
        try:
            if TARGET_SUBNET != "" or TARGET_IP_ADDRESS != "":
                raw_found = []
                if probe_result:
                    for addr, dev_id in probe_result.get("devices", []):
                        raw_found.append((f"Unknown_{dev_id}", "", addr, int(dev_id)))

                # If specific device IP(s) were supplied via -i, ensure each target is
                # also verified via direct unicast read (e.g., when -b <id> is supplied
                # or the probe missed a slow device).
                if TARGET_IP_ADDRESS != "":
                    parsed_ips = parse_target_spec(
                        TARGET_IP_ADDRESS,
                        default_port=TARGET_PORT,
                        treat_255_as_broadcast=False,
                    )
                    explicit_dev_id = (
                        int(BACNET_DEVICE_ID)
                        if str(BACNET_DEVICE_ID).strip() != ""
                        else None
                    )
                    for host_ip, host_port in parsed_ips["hosts"]:
                        already_found = any(
                            address_matches_target(d[2], host_ip, host_port)
                            for d in raw_found
                        )
                        if not already_found or explicit_dev_id is not None:
                            ip_matches = find_single_device(
                                bacnet,
                                host_ip,
                                device_id=explicit_dev_id,
                                port=host_port,
                                limits=device_limits,
                                probe_result=None,
                                target_networks=target_networks,
                            )
                            raw_found.extend(ip_matches)

                # Discover downstream MS/TP or routed devices behind any discovered BACnet routers
                if probe_result and probe_result.get("routers"):
                    routed_devices = discover_devices_behind_routers(
                        bacnet,
                        probe_result["routers"],
                        limits=device_limits,
                        target_networks=target_networks,
                    )
                    raw_found.extend(routed_devices)

                # Warn about any hosts that replied with BACnet Error/Reject (no device ID obtained)
                if probe_result and probe_result.get("unresolved_hosts"):
                    resolved_addrs = {d[2] for d in raw_found}
                    for unresolved_addr in probe_result["unresolved_hosts"]:
                        if unresolved_addr not in resolved_addrs:
                            print(
                                f"Warning: BACnet device detected at {unresolved_addr}, "
                                "but its Device ID could not be auto-discovered "
                                "(ignored unicast Who-Is and wildcard 4194303). "
                                f"Re-run with -i {unresolved_addr} -b <DEVICE_ID>."
                            )

                discovered_devices = filter_devices_by_limits(
                    normalize_device_entries(raw_found), device_limits
                )
            elif BACNET_NETWORKS == "":
                if device_limits is not None:
                    print("start:", device_limits[0])
                    print("finish:", device_limits[1])
                    bacnet.discover(
                        global_broadcast=BACNET_GLOBAL_SCAN, limits=device_limits
                    )
                else:
                    bacnet.discover(global_broadcast=BACNET_GLOBAL_SCAN)
                discovered_devices = filter_devices_by_limits(
                    collect_bac0_devices(bacnet), device_limits
                )
            else:
                if device_limits is not None:
                    print("start:", device_limits[0])
                    print("finish:", device_limits[1])
                    bacnet.discover(
                        global_broadcast=BACNET_GLOBAL_SCAN,
                        limits=device_limits,
                        networks=target_networks,
                    )
                else:
                    bacnet.discover(
                        global_broadcast=BACNET_GLOBAL_SCAN, networks=target_networks
                    )
                discovered_devices = filter_devices_by_limits(
                    collect_bac0_devices(bacnet), device_limits
                )
        except Exception as e:
            print(f"Discovery phase encountered a critical error: {e}")
            discovered_devices = filter_devices_by_limits(
                collect_bac0_devices(bacnet), device_limits
            )

        exclude_list = (
            [x.strip() for x in args.exclude.split(",")] if args.exclude else []
        )
        if exclude_list:
            filtered_devices = []
            for dev in discovered_devices:
                if should_exclude_device(dev, exclude_list):
                    print(f"Excluding device from scan: {dev}")
                    continue
                filtered_devices.append(dev)
            discovered_devices = filtered_devices

        if not discovered_devices:
            print("No BACnet devices were discovered.")
            if TARGET_SUBNET or TARGET_IP_ADDRESS:
                print(
                    "Tip: Verify L3 routing and firewall rules allow UDP port "
                    f"{TARGET_PORT} between VLANs, or specify -a <local_ip/mask> or --bbmd <bbmd_ip>."
                )
            return

        output_path = "bacnet_devices"
        if not os.path.exists(output_path):
            os.makedirs(output_path)

        devices_df = pd.DataFrame()
        enriched_devices = []

        for device in discovered_devices:
            try:
                dev_info = make_device_info_simple(
                    output_path, args.verbose, device, network=bacnet
                )
                if not dev_info.empty:
                    devices_df = pd.concat(
                        [devices_df, dev_info], ignore_index=True, axis=1
                    )
                    resolved_name = str(dev_info.loc["device_name", "value"])
                    resolved_vendor = str(dev_info.loc["device_vendor", "value"])
                    enriched_devices.append(
                        (resolved_name, resolved_vendor, device[2], device[3])
                    )
                else:
                    enriched_devices.append(device)
            except Exception as e:
                print(f"Error processing preliminary info for device {device}: {e}")
                enriched_devices.append(device)
                continue

        discovered_devices = normalize_device_entries(enriched_devices)

        try:
            bacnet_devices_df = pd.DataFrame(
                discovered_devices,
                columns=["device_name", "manufacturer", "address", "device_id"],
            )
            bacnet_devices_df.index.name = "number"
            bacnet_devices_df.to_csv(
                os.path.join(
                    output_path,
                    "%s_devicelist_simple.csv" % os.path.basename(SHEET_FILENAME_NAME),
                )
            )
        except Exception as e:
            print(f"Could not save simple device list: {e}")

        if not devices_df.empty:
            devices_df = devices_df.transpose()
            devices_df.index.name = "number"
            print(tabulate(devices_df, headers="keys", tablefmt="psql"))
            devices_df.to_csv(
                os.path.join(
                    output_path,
                    "%s_devicelist.csv" % os.path.basename(SHEET_FILENAME_NAME),
                )
            )

        if not DEVICE_ONLY_SCAN:
            devices, points = create_data(
                output_path,
                args.verbose,
                discovered_devices,
                network=bacnet,
                devicesonly=DEVICE_ONLY_SCAN,
            )
            make_sheet(
                devices_df,
                points,
                os.path.join(output_path, SHEET_FILENAME),
            )
    finally:
        if bacnet is not None:
            try:
                bacnet.disconnect()
            except Exception:
                pass


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nScan aborted by user.")
    except Exception as e:
        print(f"\nScan encountered a fatal error: {e}")
