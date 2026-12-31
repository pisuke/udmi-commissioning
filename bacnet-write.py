#!/usr/bin/env python3

"""
  bacnet-write.py

  Discovers BACnet devices and points, reads (checks) current values & active
  priorities, and actuates (writes/relinquishes) values on specific BACnet
  points — locally or across routed VLANs using BAC0.

  [Usage]
  python3 bacnet-write.py -s 10.20.30.0/24 --list-devices
  python3 bacnet-write.py -i 10.20.30.40 --list-points
  python3 bacnet-write.py -i 10.20.30.40 -o analogValue:1 -r
  python3 bacnet-write.py -i 10.20.30.40 -o analogValue:1 -w 22.5 --priority 8
  python3 bacnet-write.py -s 10.20.30.0/24 -b 12345 -p ZN_T_SP -w 22.5 --priority 8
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
__credits__ = ["Francesco Anselmo"]
__license__ = "MIT"
__version__ = load_app_version("bacnet-write", default="0.46")
__maintainer__ = "Francesco Anselmo"
__email__ = "francesco.anselmo@gmail.com"
__status__ = "Dev"

import argparse
import ipaddress
import select
import socket
import struct
import time
import BAC0
from tabulate import tabulate

DEFAULT_BACNET_PORT = 47808
WILDCARD_DEVICE_ID = 4194303
DEVICE_OBJECT_TYPE = 8
PROP_OBJECT_IDENTIFIER = 75

OBJECT_TYPE_ALIASES = {
    "ai": "analogInput",
    "analoginput": "analogInput",
    "analog_input": "analogInput",
    "analog-input": "analogInput",
    "ao": "analogOutput",
    "analogoutput": "analogOutput",
    "analog_output": "analogOutput",
    "analog-output": "analogOutput",
    "av": "analogValue",
    "analogvalue": "analogValue",
    "analog_value": "analogValue",
    "analog-value": "analogValue",
    "bi": "binaryInput",
    "binaryinput": "binaryInput",
    "binary_input": "binaryInput",
    "binary-input": "binaryInput",
    "bo": "binaryOutput",
    "binaryoutput": "binaryOutput",
    "binary_output": "binaryOutput",
    "binary-output": "binaryOutput",
    "bv": "binaryValue",
    "binaryvalue": "binaryValue",
    "binary_value": "binaryValue",
    "binary-value": "binaryValue",
    "msi": "multiStateInput",
    "multistateinput": "multiStateInput",
    "multi_state_input": "multiStateInput",
    "multi-state-input": "multiStateInput",
    "mso": "multiStateOutput",
    "multistateoutput": "multiStateOutput",
    "multi_state_output": "multiStateOutput",
    "multi-state-output": "multiStateOutput",
    "msv": "multiStateValue",
    "multistatevalue": "multiStateValue",
    "multi_state_value": "multiStateValue",
    "multi-state-value": "multiStateValue",
    "csv": "characterstringValue",
    "characterstringvalue": "characterstringValue",
    "characterstring_value": "characterstringValue",
    "characterstring-value": "characterstringValue",
}

BINARY_OBJECT_TYPES = {"binaryInput", "binaryOutput", "binaryValue"}
MULTISTATE_OBJECT_TYPES = {"multiStateInput", "multiStateOutput", "multiStateValue"}
ANALOG_OBJECT_TYPES = {"analogInput", "analogOutput", "analogValue"}
COMMANDABLE_OBJECT_TYPES = {
    "analogOutput",
    "analogValue",
    "binaryOutput",
    "binaryValue",
    "multiStateOutput",
    "multiStateValue",
    "characterstringValue",
}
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


def show_title():
    """Show the program title and version info."""
    title = r"""
      ____    _    ____            _                      _ _       
     | __ )  / \  / ___|_ __   ___| |_     __      ___ __(_) |_ ___ 
     |  _ \ / _ \| |   | '_ \ / _ \ __|____\ \ /\ / / '__| | __/ _ \
     | |_) / ___ \ |___| | | |  __/ ||______\ V  V /| |  | | ||  __/
     |____/_/   \_\____|_| |_|\___|\__|      \_/\_/ |_|  |_|\__\___|
    """

    print(title)
    print("-" * 60)
    print(f"Author:     {__author__}")
    print(f"Copyright:  {__copyright__}")
    print(f"License:    {__license__}")
    print(f"Version:    {__version__}")
    print(f"Status:     {__status__}")
    print("-" * 60)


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


# ---------------------------------------------------------------------------
# Cross-VLAN Address & Target Parsing Helpers
# ---------------------------------------------------------------------------


def format_bacnet_ip_address(ip_str, port=DEFAULT_BACNET_PORT):
    """Formats an IPv4 address and UDP port as expected by BAC0."""
    if int(port) == DEFAULT_BACNET_PORT:
        return str(ip_str)
    return f"{ip_str}:{int(port)}"


def is_routed_bacnet_address(addr):
    """Returns True if `addr` is a routed BACnet address like '2001:4' (not IPv4[:port])."""
    cleaned = str(addr).strip()
    if ":" not in cleaned:
        return False
    left = cleaned.split(":", 1)[0].strip()
    return left.isdigit() and "." not in left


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
    """Parses comma-separated CIDR subnets, IP ranges, broadcast IPs, or host IPs.

    Skips routed BACnet addresses (e.g. '2001:4') and returns them under 'routed'.
    """
    hosts = []
    hosts_seen = set()
    broadcasts = []
    broadcasts_seen = set()
    fallback_subnets = []
    routed = []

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
            "routed": routed,
        }

    for raw_token in str(spec).split(","):
        token = raw_token.strip()
        if not token:
            continue

        if is_routed_bacnet_address(token):
            if token not in routed:
                routed.append(token)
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

        # IP range notation: e.g. 10.20.30.1-10.20.30.50 or 10.20.30.1-50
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
        "routed": routed,
    }


def normalize_bbmd_address(bbmd_arg, default_port=DEFAULT_BACNET_PORT):
    """Formats a BBMD address string as '<ip>:<port>'."""
    if not bbmd_arg or not str(bbmd_arg).strip():
        return ""
    ip_str, port = parse_ip_and_port(str(bbmd_arg).strip(), default_port=default_port)
    return f"{ip_str}:{port}"


def address_matches_target(device_address, target_address, default_port=DEFAULT_BACNET_PORT):
    """Checks exact address match without the IP-prefix substring bug (.1 matching .10)."""
    addr_str = str(device_address).strip()
    target_str = str(target_address).strip()
    if addr_str == target_str:
        return True
    if is_routed_bacnet_address(target_str):
        return False
    try:
        ip_str, port = parse_ip_and_port(target_str, default_port=default_port)
    except ValueError:
        return False
    return addr_str in (
        format_bacnet_ip_address(ip_str, port),
        f"{ip_str}:{port}",
    )


# ---------------------------------------------------------------------------
# Pure-Python BACnet/IP Packet Builders & Decoders (Cross-VLAN Unicast Probe)
# ---------------------------------------------------------------------------


def _encode_unsigned_int(value):
    if value < 0:
        raise ValueError("BACnet unsigned integer cannot be negative.")
    if value == 0:
        return b"\x00"
    length = (value.bit_length() + 7) // 8
    return value.to_bytes(length, "big")


def _encode_context_uint(tag_number, value):
    raw = _encode_unsigned_int(int(value))
    tag_byte = (tag_number << 4) | 0x08 | len(raw)
    return bytes([tag_byte]) + raw


def _wrap_bvlc(npdu_apdu, bvlc_func=0x0A):
    total_len = 4 + len(npdu_apdu)
    return struct.pack("!BBH", 0x81, bvlc_func, total_len) + npdu_apdu


def build_whois_packet(limits=None, broadcast=False):
    """Builds a BACnet/IP Who-Is packet (BVLC Original-Unicast or Original-Broadcast)."""
    npdu = b"\x01\x00"
    apdu = bytearray(b"\x10\x08")
    if limits is not None:
        low_limit, high_limit = int(limits[0]), int(limits[1])
        apdu.extend(_encode_context_uint(0, low_limit))
        apdu.extend(_encode_context_uint(1, high_limit))
    bvlc_func = 0x0B if broadcast else 0x0A
    return _wrap_bvlc(npdu + bytes(apdu), bvlc_func=bvlc_func)


def build_whois_router_packet(broadcast=False):
    """Builds a BACnet/IP Who-Is-Router-To-Network (all networks) packet."""
    npdu = b"\x01\x80\x00"
    bvlc_func = 0x0B if broadcast else 0x0A
    return _wrap_bvlc(npdu, bvlc_func=bvlc_func)


def build_read_device_id_packet(invoke_id=1, device_id=WILDCARD_DEVICE_ID):
    """Builds a confirmed unicast ReadProperty(device:<id>, objectIdentifier) packet."""
    obj_id_val = (DEVICE_OBJECT_TYPE << 22) | (int(device_id) & 0x3FFFFF)
    npdu = b"\x01\x04"
    apdu = (
        struct.pack("!BBBB", 0x00, 0x05, invoke_id & 0xFF, 0x0C)
        + b"\x0c"
        + struct.pack("!I", obj_id_val)
        + b"\x19"
        + bytes([PROP_OBJECT_IDENTIFIER])
    )
    return _wrap_bvlc(npdu + apdu, bvlc_func=0x0A)


def _read_bacnet_tag(buf, pos, end):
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
    if len(sadr) == 1:
        return f"{snet}:{sadr[0]}"
    if len(sadr) == 6:
        ip_str = ".".join(str(b) for b in sadr[:4])
        port = struct.unpack("!H", sadr[4:6])[0]
        return f"{snet}:{format_bacnet_ip_address(ip_str, port)}"
    return f"{snet}:0x{sadr.hex()}"


def parse_bacnet_response(data, src_ip, src_port=DEFAULT_BACNET_PORT):
    """Parses a received BACnet/IP UDP datagram (I-Am, ReadProperty-ACK, I-Am-Router, Error)."""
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
    elif bvlc_func == 0x04:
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

    if npdu_control & 0x20:
        if pos + 3 > end:
            return None
        dlen = data[pos + 2]
        pos += 3 + dlen
        if pos > end:
            return None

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

    if npdu_control & 0x80:
        if pos >= end:
            return None
        msg_type = data[pos]
        pos += 1
        if msg_type == 0x01:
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

    if pos >= end:
        return None
    pdu_type = (data[pos] >> 4) & 0x0F

    if pdu_type == 1:
        if pos + 2 > end or data[pos + 1] != 0x00:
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

    if pdu_type == 3:
        segmented = bool(data[pos] & 0x08)
        header_len = 5 if segmented else 3
        if pos + header_len > end or data[pos + header_len - 1] != 0x0C:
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

        resolved_id = (
            prop_val_dev_id if prop_val_dev_id is not None else ack_header_dev_id
        )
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
    """Fast non-blocking UDP probe for discovering BACnet/IP devices & routers across VLANs."""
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
            sock.bind((bind_ip, 0))
        sock.setblocking(False)

        discovered_devices = {}
        discovered_routers = {}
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
                    deadline = min(
                        max_deadline, time.monotonic() + min(1.0, wait_timeout)
                    )

        devices_list = sorted(discovered_devices.keys(), key=lambda x: (x[1], x[0]))
        routers_map = {
            r_addr: sorted(nets) for r_addr, nets in discovered_routers.items()
        }
        unresolved = sorted(
            addr for addr in error_hosts if addr not in resolved_addresses
        )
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


def discover_cross_vlan_targets(
    target_spec,
    local_address="",
    default_port=DEFAULT_BACNET_PORT,
    limits=None,
    timeout=3.0,
    treat_255_as_broadcast=False,
    verbose=False,
):
    """Runs fast UDP cross-VLAN discovery for subnets, IP ranges, broadcast IPs, or host IPs."""
    parsed = parse_target_spec(
        target_spec,
        default_port=default_port,
        treat_255_as_broadcast=treat_255_as_broadcast,
    )
    hosts = parsed["hosts"]
    broadcasts = parsed["broadcasts"]
    fallback_subnets = parsed["fallback_subnets"]

    if not hosts and not broadcasts:
        return {"devices": [], "routers": {}, "unresolved_hosts": []}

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
# Object & Value Formatting Helpers
# ---------------------------------------------------------------------------


def normalize_object_type(raw_type):
    """Normalizes a BACnet object type string or shorthand alias to BAC0 camelCase."""
    cleaned = str(raw_type).strip()
    lookup = cleaned.lower()
    if lookup in OBJECT_TYPE_ALIASES:
        return OBJECT_TYPE_ALIASES[lookup]
    return cleaned


def parse_object_spec(object_arg, instance_arg=None):
    """Parses object specification such as 'analogValue:1', 'analogValue 1', or ('analogValue', '1')."""
    if not object_arg:
        raise ValueError("Object specification is empty.")

    cleaned = str(object_arg).strip()
    if ":" in cleaned:
        parts = cleaned.split(":", 1)
        obj_type = normalize_object_type(parts[0])
        obj_instance = int(parts[1].strip())
        return obj_type, obj_instance

    if " " in cleaned and instance_arg in (None, ""):
        parts = cleaned.split(None, 1)
        obj_type = normalize_object_type(parts[0])
        obj_instance = int(parts[1].strip())
        return obj_type, obj_instance

    if instance_arg not in (None, ""):
        obj_type = normalize_object_type(cleaned)
        obj_instance = int(str(instance_arg).strip())
        return obj_type, obj_instance

    raise ValueError(
        f"Invalid object specification '{object_arg}'. "
        "Expected '<objectType>:<instance>' (e.g. 'analogValue:1') or use --instance."
    )


def format_write_value(raw_value, object_type, property_name="presentValue"):
    """Formats the value string for BAC0.write() according to the object type and property."""
    val_str = str(raw_value).strip()
    val_lower = val_str.lower()

    if val_lower in ("null", "none", "release", "relinquish"):
        return "null"

    if property_name == "outOfService":
        if val_lower in ("1", "true", "yes", "on", "active"):
            return "true"
        if val_lower in ("0", "false", "no", "off", "inactive"):
            return "false"
        raise ValueError(
            f"Invalid outOfService value '{raw_value}'. Expected true/false or 1/0."
        )

    if property_name == "presentValue":
        if object_type in BINARY_OBJECT_TYPES:
            if val_lower in ("1", "true", "on", "active"):
                return "active"
            if val_lower in ("0", "false", "off", "inactive"):
                return "inactive"
            raise ValueError(
                f"Invalid binary value '{raw_value}' for {object_type}. "
                "Expected active/inactive, on/off, true/false, or 1/0."
            )
        if object_type in MULTISTATE_OBJECT_TYPES:
            try:
                int_val = int(val_str)
                if int_val < 1:
                    raise ValueError
                return str(int_val)
            except ValueError as exc:
                raise ValueError(
                    f"Invalid multi-state value '{raw_value}' for {object_type}. "
                    "Expected a positive integer (1..N) or 'null'."
                ) from exc
        if object_type in ANALOG_OBJECT_TYPES:
            try:
                float(val_str)
                return val_str
            except ValueError as exc:
                raise ValueError(
                    f"Invalid numeric value '{raw_value}' for {object_type}. "
                    "Expected a number or 'null'."
                ) from exc

    return val_str


# ---------------------------------------------------------------------------
# Device Discovery, Router Registration, and Resolution
# ---------------------------------------------------------------------------


def normalize_device_entries(raw_devices):
    """Normalizes mixed 2-tuple and 4-tuple device entries to deduplicated 4-tuples."""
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


def register_routers_with_bac0(
    bacnet,
    routers_map,
    explicit_router="",
    target_networks=None,
    routed_address="",
    default_port=DEFAULT_BACNET_PORT,
):
    """Registers remote VLAN BACnet routers with BAC0 so routed devices (e.g. 2001:4) are reachable."""
    combined = {addr: set(nets) for addr, nets in (routers_map or {}).items()}

    if explicit_router and str(explicit_router).strip():
        r_ip, r_port = parse_ip_and_port(
            str(explicit_router).strip(), default_port=default_port
        )
        r_addr = format_bacnet_ip_address(r_ip, r_port)
        combined.setdefault(r_addr, set())
        if target_networks:
            combined[r_addr].update(int(n) for n in target_networks)
        if routed_address and is_routed_bacnet_address(routed_address):
            dnet = int(str(routed_address).split(":", 1)[0])
            combined[r_addr].add(dnet)

    if not combined:
        if routed_address and is_routed_bacnet_address(routed_address):
            dnet = int(str(routed_address).split(":", 1)[0])
            try:
                bacnet.whois_router_to_network(network=dnet)
                time.sleep(0.5)
            except Exception:
                pass
        return {}

    for r_addr, nets in combined.items():
        try:
            bacnet.whois_router_to_network(network=None, destination=r_addr)
        except Exception as exc:
            print(f"Warning: whois_router_to_network to {r_addr} failed: {exc}")

        if hasattr(bacnet, "use_router"):
            for net in sorted(nets):
                try:
                    bacnet.use_router((r_addr, net))
                except Exception:
                    pass

    time.sleep(0.5)
    return {r_addr: sorted(nets) for r_addr, nets in combined.items()}


def discover_devices_behind_routers(
    bacnet, routers_map, limits=None, target_networks=None, wait_seconds=2.0
):
    """Discovers downstream devices (e.g. MS/TP) behind discovered cross-VLAN BACnet routers."""
    if not routers_map:
        return []

    allowed_nets = set(target_networks) if target_networks else None
    sent_any = False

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
        for net in nets_to_scan:
            whois_arg = (
                f"{net}:* {int(limits[0])} {int(limits[1])}"
                if limits is not None
                else f"{net}:*"
            )
            try:
                bacnet.whois(whois_arg, global_broadcast=False)
                sent_any = True
            except Exception as exc:
                print(
                    f"Warning: Who-Is on network {net} via {router_addr} failed: {exc}"
                )

    if sent_any and wait_seconds > 0:
        time.sleep(wait_seconds)

    found = collect_bac0_devices(bacnet)
    if limits is not None:
        low_id, high_id = int(limits[0]), int(limits[1])
        found = [d for d in found if low_id <= int(d[3]) <= high_id]
    return found


def find_single_device(bacnet, device_ip, default_port=DEFAULT_BACNET_PORT):
    """Finds a BACnet device at a known IP/BACnet address (locally or across VLANs)."""
    target_addr = str(device_ip).strip()
    if not is_routed_bacnet_address(target_addr):
        try:
            ip_str, port = parse_ip_and_port(target_addr, default_port=default_port)
            target_addr = format_bacnet_ip_address(ip_str, port)
        except ValueError:
            pass

    print(f"Sending targeted unicast Who-Is to {target_addr}...")
    try:
        if not is_routed_bacnet_address(target_addr):
            bacnet.whois_router_to_network(network=None, destination=target_addr)
    except Exception:
        pass
    try:
        bacnet.whois(target_addr, global_broadcast=False)
        time.sleep(2)
    except Exception as exc:
        print(f"Warning: targeted Who-Is to {target_addr} failed: {exc}")

    matches = []
    for entry in collect_bac0_devices(bacnet):
        name, manufacturer, address, instance_id = entry
        if address_matches_target(address, target_addr, default_port=default_port):
            print(f"Device responded. Address: {address}, Instance ID: {instance_id}")
            matches.append((name, manufacturer, address, instance_id))

    if matches:
        return matches

    # Fallback across VLANs where I-Am broadcasts are blocked: confirmed unicast wildcard ReadProperty
    print(
        f"No I-Am received from {target_addr}; trying unicast wildcard ReadProperty "
        f"(device {WILDCARD_DEVICE_ID})..."
    )
    wildcard_resp = safe_read_property(
        bacnet, target_addr, "device", WILDCARD_DEVICE_ID, "objectIdentifier"
    )
    resolved_id = _extract_device_id_from_bac0_value(wildcard_resp)
    if resolved_id is not None:
        obj_name = safe_read_property(
            bacnet, target_addr, "device", resolved_id, "objectName"
        )
        name = str(obj_name) if obj_name is not None else f"Unknown_{resolved_id}"
        print(
            f"Device responded to wildcard read. Address: {target_addr}, Instance ID: {resolved_id}"
        )
        return [(name, "", target_addr, resolved_id)]

    return []


def enrich_discovered_devices(bacnet, devices):
    """Reads basic device metadata (objectName, vendorName, modelName) via unicast."""
    rows = []
    for name, manufacturer, address, device_id in normalize_device_entries(devices):
        obj_name = name
        vendor_name = manufacturer
        model_name = ""

        try:
            raw = bacnet.readMultiple(
                f"{address} device {device_id} objectName vendorName modelName"
            )
            if isinstance(raw, dict):
                obj_name = raw.get("objectName", obj_name) or obj_name
                vendor_name = raw.get("vendorName", vendor_name) or vendor_name
                model_name = raw.get("modelName", "") or ""
            elif isinstance(raw, (list, tuple)) and len(raw) == 3:
                obj_name = raw[0] if raw[0] is not None else obj_name
                vendor_name = raw[1] if raw[1] is not None else vendor_name
                model_name = raw[2] if raw[2] is not None else ""
            else:
                raise ValueError("unexpected readMultiple format")
        except Exception:
            read_name = safe_read_property(
                bacnet, address, "device", device_id, "objectName"
            )
            read_vendor = safe_read_property(
                bacnet, address, "device", device_id, "vendorName"
            )
            read_model = safe_read_property(
                bacnet, address, "device", device_id, "modelName"
            )
            if read_name is not None:
                obj_name = read_name
            if read_vendor is not None:
                vendor_name = read_vendor
            if read_model is not None:
                model_name = read_model

        rows.append(
            {
                "device_id": int(device_id),
                "device_name": str(obj_name),
                "address": str(address),
                "vendor": str(vendor_name),
                "model": str(model_name),
            }
        )
    return rows


def discover_all_devices(
    bacnet,
    target_ip="",
    target_device_id="",
    subnet="",
    networks="",
    global_scan=False,
    probe_result=None,
    router="",
    default_port=DEFAULT_BACNET_PORT,
):
    """Discovers BACnet devices locally or across VLANs (for --list-devices or lookup)."""
    device_id_int = (
        int(target_device_id) if str(target_device_id).strip() != "" else None
    )
    limits = (device_id_int, device_id_int) if device_id_int is not None else None
    target_networks = string_to_integer_list(networks) if networks else []

    routers_map = register_routers_with_bac0(
        bacnet,
        (probe_result or {}).get("routers", {}),
        explicit_router=router,
        target_networks=target_networks,
        routed_address=target_ip if is_routed_bacnet_address(target_ip) else "",
        default_port=default_port,
    )

    found = []
    if probe_result:
        for addr, dev_id in probe_result.get("devices", []):
            found.append((f"Unknown_{dev_id}", "", addr, int(dev_id)))

    if routers_map:
        routed = discover_devices_behind_routers(
            bacnet,
            routers_map,
            limits=limits,
            target_networks=target_networks or None,
        )
        found.extend(routed)

    if target_ip:
        parsed_ips = parse_target_spec(target_ip, default_port=default_port)
        for host_ip, host_port in parsed_ips["hosts"]:
            target_addr = format_bacnet_ip_address(host_ip, host_port)
            already = any(
                address_matches_target(d[2], target_addr, default_port=default_port)
                for d in found
            )
            if not already:
                if device_id_int is not None:
                    obj_name = safe_read_property(
                        bacnet, target_addr, "device", device_id_int, "objectName"
                    )
                    found.append(
                        (
                            str(obj_name) if obj_name else f"Unknown_{device_id_int}",
                            "",
                            target_addr,
                            device_id_int,
                        )
                    )
                else:
                    found.extend(
                        find_single_device(
                            bacnet, target_addr, default_port=default_port
                        )
                    )
        for routed_addr in parsed_ips["routed"]:
            already = any(str(d[2]) == routed_addr for d in found)
            if not already:
                if device_id_int is not None:
                    found.append(
                        (f"Unknown_{device_id_int}", "", routed_addr, device_id_int)
                    )
                else:
                    found.extend(
                        find_single_device(
                            bacnet, routed_addr, default_port=default_port
                        )
                    )

    if not subnet and not target_ip and not router:
        if target_networks:
            if limits is not None:
                bacnet.discover(
                    global_broadcast=global_scan,
                    limits=limits,
                    networks=target_networks,
                )
            else:
                bacnet.discover(
                    global_broadcast=global_scan,
                    networks=target_networks,
                )
        else:
            if limits is not None:
                bacnet.discover(global_broadcast=global_scan, limits=limits)
            else:
                bacnet.discover(global_broadcast=global_scan)
        found.extend(collect_bac0_devices(bacnet))

    normalized = normalize_device_entries(found)
    if device_id_int is not None:
        normalized = [d for d in normalized if int(d[3]) == device_id_int]
    return normalized


def resolve_target_device(
    bacnet,
    target_ip="",
    target_device_id="",
    subnet_broadcast="",
    networks="",
    global_scan=False,
    probe_result=None,
    router="",
    default_port=DEFAULT_BACNET_PORT,
):
    """Resolves the target device address and BACnet device ID (locally or across VLANs)."""
    device_id_int = (
        int(target_device_id) if str(target_device_id).strip() != "" else None
    )
    target_networks = string_to_integer_list(networks) if networks else []

    routers_map = register_routers_with_bac0(
        bacnet,
        (probe_result or {}).get("routers", {}),
        explicit_router=router,
        target_networks=target_networks,
        routed_address=target_ip if is_routed_bacnet_address(target_ip) else "",
        default_port=default_port,
    )

    if target_ip:
        target_addr = str(target_ip).strip()
        if not is_routed_bacnet_address(target_addr):
            try:
                ip_str, port = parse_ip_and_port(target_addr, default_port=default_port)
                target_addr = format_bacnet_ip_address(ip_str, port)
            except ValueError:
                pass

        if device_id_int is not None:
            return target_addr, device_id_int, None

        if probe_result:
            for addr, dev_id in probe_result.get("devices", []):
                if address_matches_target(addr, target_addr, default_port=default_port):
                    return addr, int(dev_id), None

        matches = find_single_device(bacnet, target_addr, default_port=default_port)
        if matches:
            name, _, address, resolved_id = matches[0]
            return address, int(resolved_id), name
        return target_addr, None, None

    # Check cross-VLAN probe results & routed devices behind remote routers
    if probe_result or routers_map or subnet_broadcast:
        candidates = []
        if probe_result:
            for addr, dev_id in probe_result.get("devices", []):
                candidates.append((f"Unknown_{dev_id}", "", addr, int(dev_id)))

        if routers_map:
            limits = (device_id_int, device_id_int) if device_id_int is not None else None
            candidates.extend(
                discover_devices_behind_routers(
                    bacnet,
                    routers_map,
                    limits=limits,
                    target_networks=target_networks or None,
                )
            )

        candidates = normalize_device_entries(candidates)

        if device_id_int is not None:
            for name, _, address, instance_id in candidates:
                if int(instance_id) == device_id_int:
                    print(
                        f"Found device {device_id_int} at address {address} ({name})."
                    )
                    return address, device_id_int, name

            # Fallback for callers invoking resolve_target_device directly without pre-probe
            if subnet_broadcast and not probe_result:
                print(
                    f"Discovering BACnet device with ID {device_id_int} on {subnet_broadcast}..."
                )
                bacnet.whois(
                    f"{subnet_broadcast} {device_id_int} {device_id_int}",
                    global_broadcast=False,
                )
                time.sleep(3)
                for name, _, address, instance_id in collect_bac0_devices(bacnet):
                    if int(instance_id) == device_id_int:
                        print(
                            f"Found device {device_id_int} at address {address} ({name})."
                        )
                        return address, device_id_int, name

            raise RuntimeError(
                f"Could not discover BACnet device with ID {device_id_int} across target VLAN/subnet."
            )

        if len(candidates) == 1:
            name, _, address, instance_id = candidates[0]
            print(f"Resolved single device {instance_id} at address {address}.")
            return address, int(instance_id), name
        if len(candidates) > 1:
            listing = ", ".join(f"{d[3]}@{d[2]}" for d in candidates[:10])
            raise RuntimeError(
                f"Multiple BACnet devices ({len(candidates)}) discovered on subnet ({listing}). "
                "Specify --bacnetid (-b) or --ip (-i) to select one device."
            )
        raise RuntimeError(
            "No BACnet devices were discovered on the target subnet/router."
        )

    if device_id_int is not None:
        print(f"Discovering BACnet device with ID {device_id_int}...")
        if target_networks:
            bacnet.discover(
                global_broadcast=global_scan,
                limits=(device_id_int, device_id_int),
                networks=target_networks,
            )
        else:
            bacnet.discover(
                global_broadcast=global_scan,
                limits=(device_id_int, device_id_int),
            )

        for name, _, address, instance_id in collect_bac0_devices(bacnet):
            if int(instance_id) == device_id_int:
                print(f"Found device {device_id_int} at address {address} ({name}).")
                return address, device_id_int, name

        raise RuntimeError(
            f"Could not discover BACnet device with ID {device_id_int} on the network."
        )

    raise ValueError(
        "At least one of --ip (-i), --bacnetid (-b), or --subnet (-s) must be provided "
        "to identify the target device."
    )


# ---------------------------------------------------------------------------
# Point Discovery, Resolution, Reading, and Writing
# ---------------------------------------------------------------------------


def safe_read_property(bacnet, address, obj_type, obj_inst, prop_name):
    """Reads a BACnet property, returning None if unreadable."""
    try:
        return bacnet.read(f"{address} {obj_type} {obj_inst} {prop_name}")
    except Exception:
        return None


def read_device_object_list(bacnet, device_address, device_id):
    """Reads a device's objectList with index-by-index fallback for non-segmented devices."""
    try:
        object_list = bacnet.read(f"{device_address} device {device_id} objectList")
        if isinstance(object_list, list) and object_list:
            return object_list
    except Exception as exc:
        print(
            f"Note: bulk objectList read failed for {device_address}/{device_id} ({exc}); "
            "falling back to index-by-index objectList enumeration..."
        )

    count_raw = safe_read_property(
        bacnet, device_address, "device", device_id, "objectList 0"
    )
    try:
        count = int(count_raw)
    except (TypeError, ValueError):
        return []

    object_list = []
    for idx in range(1, count + 1):
        item = safe_read_property(
            bacnet, device_address, "device", device_id, f"objectList {idx}"
        )
        if isinstance(item, (list, tuple)) and len(item) == 2:
            object_list.append((item[0], item[1]))
    return object_list


def list_device_points(
    bacnet,
    device_address,
    device_id,
    name_filter="",
    include_priority=True,
    default_port=DEFAULT_BACNET_PORT,
):
    """Enumerates points on a BACnet device across VLANs and returns summary rows."""
    if device_id is None:
        matches = find_single_device(bacnet, device_address, default_port=default_port)
        if matches:
            device_id = int(matches[0][3])
        else:
            raise RuntimeError(
                f"Cannot list points without a BACnet device ID for {device_address}. "
                "Specify --bacnetid (-b)."
            )

    filter_lower = str(name_filter or "").strip().lower()
    rows = []

    try:
        dev = BAC0.device(device_address, device_id, bacnet, poll=0)
        pts = getattr(dev, "points", []) or []
        if pts:
            for pt in pts:
                pt_name = str(getattr(pt.properties, "name", "")).strip()
                if filter_lower and filter_lower not in pt_name.lower():
                    continue
                obj_type = normalize_object_type(getattr(pt.properties, "type", ""))
                obj_inst = int(getattr(pt.properties, "address", 0))
                units_state = getattr(pt.properties, "units_state", "")
                desc = getattr(pt.properties, "description", "")
                val = getattr(pt, "lastValue", "")
                active_prio = ""
                if include_priority and obj_type in COMMANDABLE_OBJECT_TYPES:
                    pa = safe_read_property(
                        bacnet, device_address, obj_type, obj_inst, "priorityArray"
                    )
                    prio, _, entries = parse_priority_array(pa)
                    if entries is None:
                        active_prio = "N/A"
                    elif prio is not None:
                        active_prio = prio
                    else:
                        active_prio = "none"
                rows.append(
                    {
                        "object": f"{obj_type}:{obj_inst}",
                        "point_name": pt_name,
                        "current_value": val,
                        "active_priority": active_prio,
                        "units": units_state if units_state is not None else "",
                        "description": desc if desc is not None else "",
                    }
                )
            return rows
    except Exception as exc:
        print(f"Note: BAC0.device lookup fallback to direct objectList enumeration ({exc})")

    object_list = read_device_object_list(bacnet, device_address, device_id)
    if not object_list:
        raise RuntimeError(
            f"Could not read objectList from device {device_id} at {device_address}."
        )

    for item in object_list:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            continue
        raw_type, obj_inst = item[0], item[1]
        if not isinstance(raw_type, str) or raw_type in NON_POINT_OBJECT_TYPES:
            continue
        obj_type = normalize_object_type(raw_type)
        obj_name = safe_read_property(
            bacnet, device_address, obj_type, obj_inst, "objectName"
        )
        pt_name = str(obj_name).strip() if obj_name is not None else f"{obj_type}_{obj_inst}"
        if filter_lower and filter_lower not in pt_name.lower():
            continue

        val = safe_read_property(
            bacnet, device_address, obj_type, obj_inst, "presentValue"
        )
        desc = safe_read_property(
            bacnet, device_address, obj_type, obj_inst, "description"
        )
        if obj_type in BINARY_OBJECT_TYPES:
            inactive_txt = safe_read_property(
                bacnet, device_address, obj_type, obj_inst, "inactiveText"
            )
            active_txt = safe_read_property(
                bacnet, device_address, obj_type, obj_inst, "activeText"
            )
            units = (
                f"{inactive_txt}, {active_txt}"
                if (inactive_txt is not None or active_txt is not None)
                else ""
            )
        elif obj_type in MULTISTATE_OBJECT_TYPES:
            units = safe_read_property(
                bacnet, device_address, obj_type, obj_inst, "stateText"
            )
        else:
            units = safe_read_property(
                bacnet, device_address, obj_type, obj_inst, "units"
            )

        active_prio = ""
        if include_priority and obj_type in COMMANDABLE_OBJECT_TYPES:
            pa = safe_read_property(
                bacnet, device_address, obj_type, obj_inst, "priorityArray"
            )
            prio, _, entries = parse_priority_array(pa)
            if entries is None:
                active_prio = "N/A"
            elif prio is not None:
                active_prio = prio
            else:
                active_prio = "none"

        rows.append(
            {
                "object": f"{obj_type}:{int(obj_inst)}",
                "point_name": pt_name,
                "current_value": val if val is not None else "",
                "active_priority": active_prio,
                "units": units if units is not None else "",
                "description": desc if desc is not None else "",
            }
        )

    return rows


def resolve_point_by_name(
    bacnet, device_address, device_id, point_name, default_port=DEFAULT_BACNET_PORT
):
    """Resolves a BACnet point objectName to (object_type, object_instance, resolved_name)."""
    if device_id is None:
        matches = find_single_device(bacnet, device_address, default_port=default_port)
        if matches:
            device_id = int(matches[0][3])
        else:
            raise RuntimeError(
                f"Cannot resolve point name '{point_name}' without a BACnet device ID "
                f"(device at {device_address} did not respond to Who-Is or wildcard read). "
                "Specify --bacnetid (-b) or use --object (-o) <objectType>:<instance>."
            )

    target_name = point_name.strip()
    print(
        f"Searching for point '{target_name}' on device {device_id} at {device_address}..."
    )

    try:
        dev = BAC0.device(device_address, device_id, bacnet, poll=0)
        for pt in getattr(dev, "points", []) or []:
            pt_name = str(getattr(pt.properties, "name", "")).strip()
            if pt_name == target_name or pt_name.lower() == target_name.lower():
                obj_type = normalize_object_type(getattr(pt.properties, "type", ""))
                obj_inst = int(getattr(pt.properties, "address", 0))
                return obj_type, obj_inst, pt_name
    except Exception as e:
        print(f"Note: BAC0.device lookup fallback to objectList enumeration ({e})")

    object_list = read_device_object_list(bacnet, device_address, device_id)
    if not object_list:
        raise RuntimeError(
            f"Could not read objectList from device {device_id} at {device_address}."
        )

    case_insensitive_match = None
    for item in object_list:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            continue
        obj_type, obj_inst = item[0], item[1]
        if not isinstance(obj_type, str) or obj_type == "device":
            continue
        try:
            obj_name = bacnet.read(
                f"{device_address} {obj_type} {obj_inst} objectName"
            )
            if obj_name is None:
                continue
            obj_name_str = str(obj_name).strip()
            if obj_name_str == target_name:
                return normalize_object_type(obj_type), int(obj_inst), obj_name_str
            if (
                case_insensitive_match is None
                and obj_name_str.lower() == target_name.lower()
            ):
                case_insensitive_match = (
                    normalize_object_type(obj_type),
                    int(obj_inst),
                    obj_name_str,
                )
        except Exception:
            continue

    if case_insensitive_match is not None:
        return case_insensitive_match

    raise RuntimeError(
        f"Point '{target_name}' not found on device {device_id} ({device_address})."
    )


def _extract_priority_entry_value(entry):
    """Extracts the effective value from a single BACnet priorityArray slot, or None if null."""
    if entry is None:
        return None

    if hasattr(entry, "dict_contents") and callable(entry.dict_contents):
        entry = entry.dict_contents()

    if isinstance(entry, dict):
        if not entry:
            return None
        for key, val in entry.items():
            if str(key).lower() == "null":
                continue
            if val is not None:
                return val
        return None

    if isinstance(entry, (tuple, list)) and len(entry) == 2:
        tag, val = entry
        if str(tag).lower() == "null" or val is None:
            return None
        return val

    if isinstance(entry, str):
        if entry.strip().lower() in ("", "null", "none"):
            return None
        return entry

    return entry


def parse_priority_array(priority_array):
    """Parses a BACnet priorityArray into (active_priority, active_value, active_entries)."""
    if priority_array is None:
        return None, None, None

    if isinstance(priority_array, (list, tuple)):
        entries = list(priority_array)
    elif hasattr(priority_array, "__iter__") and not isinstance(
        priority_array, (str, bytes, dict)
    ):
        entries = list(priority_array)
    else:
        return None, None, None

    if len(entries) == 17 and isinstance(entries[0], int) and entries[0] == 16:
        entries = entries[1:]

    active_entries = []
    for idx, entry in enumerate(entries[:16], start=1):
        val = _extract_priority_entry_value(entry)
        if val is not None:
            active_entries.append((idx, val))

    if active_entries:
        active_priority, active_value = active_entries[0]
        return active_priority, active_value, active_entries
    return None, None, active_entries


def read_point_status(
    bacnet,
    device_address,
    object_type,
    object_instance,
    property_name="presentValue",
    device_id=None,
    point_name=None,
):
    """Reads the current value, active priority, priorityArray, and metadata of a BACnet point."""
    obj_type = normalize_object_type(object_type)
    obj_inst = int(object_instance)

    if not point_name:
        point_name = safe_read_property(
            bacnet, device_address, obj_type, obj_inst, "objectName"
        )
    units = safe_read_property(bacnet, device_address, obj_type, obj_inst, "units")
    current_value = safe_read_property(
        bacnet, device_address, obj_type, obj_inst, property_name
    )
    priority_array = safe_read_property(
        bacnet, device_address, obj_type, obj_inst, "priorityArray"
    )
    relinquish_default = safe_read_property(
        bacnet, device_address, obj_type, obj_inst, "relinquishDefault"
    )

    active_priority, _, active_entries = parse_priority_array(priority_array)

    if active_entries is None:
        priority_display = "N/A"
    elif active_priority is not None:
        priority_display = active_priority
    else:
        priority_display = "none (relinquishDefault)"

    result = {
        "device_address": device_address,
        "device_id": device_id if device_id is not None else "",
        "point_name": point_name if point_name is not None else "",
        "object": f"{obj_type}:{obj_inst}",
        "property": property_name,
        "current_value": current_value,
        "active_priority": priority_display,
        "relinquish_default": (
            relinquish_default if relinquish_default is not None else ""
        ),
        "units": units if units is not None else "",
    }
    return result, active_entries


def write_point_value(
    bacnet,
    device_address,
    object_type,
    object_instance,
    value,
    property_name="presentValue",
    priority=None,
    device_id=None,
    point_name=None,
):
    """Reads current point value, writes the new value via BAC0, and reads back the updated value."""
    obj_type = normalize_object_type(object_type)
    obj_inst = int(object_instance)
    formatted_val = format_write_value(value, obj_type, property_name)

    if not point_name:
        point_name = safe_read_property(
            bacnet, device_address, obj_type, obj_inst, "objectName"
        )
    units = safe_read_property(bacnet, device_address, obj_type, obj_inst, "units")
    before_value = safe_read_property(
        bacnet, device_address, obj_type, obj_inst, property_name
    )

    if priority is not None:
        prio_int = int(priority)
        if not 1 <= prio_int <= 16:
            raise ValueError(
                f"Invalid BACnet write priority {priority}. Must be between 1 and 16."
            )
        write_cmd = (
            f"{device_address} {obj_type} {obj_inst} "
            f"{property_name} {formatted_val} - {prio_int}"
        )
    else:
        prio_int = None
        write_cmd = (
            f"{device_address} {obj_type} {obj_inst} "
            f"{property_name} {formatted_val}"
        )

    print(f"Executing BACnet write: {write_cmd}")
    bacnet.write(write_cmd)

    after_value = safe_read_property(
        bacnet, device_address, obj_type, obj_inst, property_name
    )

    result = {
        "device_address": device_address,
        "device_id": device_id if device_id is not None else "",
        "point_name": point_name if point_name is not None else "",
        "object": f"{obj_type}:{obj_inst}",
        "property": property_name,
        "priority": prio_int if prio_int is not None else "default",
        "previous_value": before_value,
        "written_value": formatted_val,
        "current_value": after_value,
        "units": units if units is not None else "",
    }
    return result


# ---------------------------------------------------------------------------
# CLI Parser & Main Entry Point
# ---------------------------------------------------------------------------


def build_parser():
    parser = argparse.ArgumentParser(
        description=(
            "Discover BACnet devices/points and read or write values on a target "
            "BACnet point locally or across VLANs using BAC0."
        )
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        default=False,
        help="increase the verbosity level (optional)",
    )
    parser.add_argument(
        "-a",
        "--address",
        default="",
        help="IP address (with optional /mask and :port) of local BACnet interface (optional)",
    )
    parser.add_argument(
        "-i",
        "--ip",
        default="",
        help=(
            "IP[:port] or routed BACnet address of the target device across VLANs "
            "(e.g. 10.20.30.40, 10.20.30.40:47809, or 2001:4)"
        ),
    )
    parser.add_argument(
        "-b",
        "--bacnetid",
        default="",
        help="BACnet device ID of the target device (e.g. 12345)",
    )
    parser.add_argument(
        "-o",
        "--object",
        default="",
        help="target BACnet object as <objectType>:<instance> (e.g. analogValue:1, binaryOutput:2)",
    )
    parser.add_argument(
        "--instance",
        default="",
        help="target BACnet object instance number (optional if specified in --object)",
    )
    parser.add_argument(
        "-p",
        "--point",
        default="",
        help="target BACnet point objectName (or substring filter with --list-points)",
    )
    action_group = parser.add_mutually_exclusive_group(required=True)
    action_group.add_argument(
        "-w",
        "--value",
        default=None,
        help="value to write to the point (use 'null' or 'release' to relinquish a priority)",
    )
    action_group.add_argument(
        "-r",
        "--read",
        "--check",
        action="store_true",
        default=False,
        help="check (read) the current value and active priority of the point without writing",
    )
    action_group.add_argument(
        "--list-devices",
        "--discover-devices",
        dest="list_devices",
        action="store_true",
        default=False,
        help="discover and list BACnet devices (locally or across VLANs via -s/-i/--router/--bbmd)",
    )
    action_group.add_argument(
        "--list-points",
        "--discover-points",
        dest="list_points",
        action="store_true",
        default=False,
        help="discover and list points of the target BACnet device across VLANs",
    )
    parser.add_argument(
        "--priority",
        type=int,
        default=None,
        help="BACnet write priority (1-16, optional)",
    )
    parser.add_argument(
        "--property",
        default="presentValue",
        help="BACnet property to read or write (default: presentValue)",
    )
    parser.add_argument(
        "-n",
        "--networks",
        default="",
        help="comma separated target list of BACnet networks for device discovery (optional)",
    )
    parser.add_argument(
        "-g",
        "--globalscan",
        action="store_true",
        default=False,
        help="use global broadcast when discovering target device(s) (optional)",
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
        "--router",
        default="",
        help="BACnet/IP router IP[:port] on a remote VLAN for reaching routed MS/TP devices (e.g. 2001:4)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_BACNET_PORT,
        help=f"default target BACnet/IP UDP port for -s/-i/--router/--bbmd (default: {DEFAULT_BACNET_PORT})",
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
    return parser


def main(argv=None):
    show_title()

    parser = build_parser()
    args = parser.parse_args(argv)

    if not args.list_devices:
        if not args.ip and not args.bacnetid and not args.subnet:
            parser.error(
                "At least one of --ip (-i), --bacnetid (-b), or --subnet (-s) must be specified."
            )

    if not args.list_devices and not args.list_points:
        if not args.object and not args.point:
            parser.error("Either --object (-o) or --point (-p) must be specified.")

    if args.verbose:
        print("program arguments:")
        print(args)
        BAC0.log_level("info")
    else:
        BAC0.log_level("silence")

    device_id_int = int(args.bacnetid) if str(args.bacnetid).strip() != "" else None
    limits = (device_id_int, device_id_int) if device_id_int is not None else None
    bbmd_address = normalize_bbmd_address(args.bbmd, default_port=args.port)

    # Pre-BAC0 fast cross-VLAN UDP discovery when subnet, router, or unresolved IPv4 target is given
    probe_result = None
    probe_parts = []
    if args.subnet.strip():
        probe_parts.append(args.subnet.strip())
    if args.router.strip():
        probe_parts.append(args.router.strip())
    if args.ip.strip():
        need_ip_probe = (
            args.list_devices
            or args.subnet.strip()
            or device_id_int is None
        )
        if need_ip_probe and not is_routed_bacnet_address(args.ip.strip()):
            probe_parts.append(args.ip.strip())

    if probe_parts:
        probe_result = discover_cross_vlan_targets(
            ",".join(probe_parts),
            local_address=args.address,
            default_port=args.port,
            limits=limits if not args.router.strip() else None,
            timeout=args.timeout,
            treat_255_as_broadcast=bool(args.subnet.strip()),
            verbose=args.verbose,
        )

    print("Initializing BAC0 client...")
    lite_kwargs = {"deviceId": 4194300, "modelName": "bacnet-write"}
    if args.address != "":
        lite_kwargs["ip"] = args.address
    if bbmd_address != "":
        print(
            f"Registering as Foreign Device with BBMD {bbmd_address} (TTL={args.bbmd_ttl}s)..."
        )
        lite_kwargs["bbmdAddress"] = bbmd_address
        lite_kwargs["bbmdTTL"] = args.bbmd_ttl

    bacnet = None
    try:
        bacnet = BAC0.lite(**lite_kwargs)
    except Exception as e:
        print(f"Failed to initialize BAC0 client: {e}")
        sys.exit(1)

    try:
        if args.list_devices:
            discovered = discover_all_devices(
                bacnet,
                target_ip=args.ip,
                target_device_id=args.bacnetid,
                subnet=args.subnet,
                networks=args.networks,
                global_scan=args.globalscan,
                probe_result=probe_result,
                router=args.router,
                default_port=args.port,
            )
            if not discovered:
                print("No BACnet devices were discovered.")
                return
            rows = enrich_discovered_devices(bacnet, discovered)
            print(tabulate(rows, headers="keys", tablefmt="psql"))
            return

        device_address, device_id, _ = resolve_target_device(
            bacnet,
            target_ip=args.ip,
            target_device_id=args.bacnetid,
            subnet_broadcast=args.subnet,
            networks=args.networks,
            global_scan=args.globalscan,
            probe_result=probe_result,
            router=args.router,
            default_port=args.port,
        )

        if args.list_points:
            point_rows = list_device_points(
                bacnet=bacnet,
                device_address=device_address,
                device_id=device_id,
                name_filter=args.point,
                default_port=args.port,
            )
            if not point_rows:
                print(
                    f"No matching points found on device {device_id} ({device_address})."
                )
                return
            print(
                f"\nPoints on device {device_id} ({device_address}) [{len(point_rows)}]:"
            )
            print(tabulate(point_rows, headers="keys", tablefmt="psql"))
            return

        if args.object:
            obj_type, obj_inst = parse_object_spec(args.object, args.instance)
            resolved_point_name = args.point or None
        else:
            obj_type, obj_inst, resolved_point_name = resolve_point_by_name(
                bacnet,
                device_address,
                device_id,
                args.point,
                default_port=args.port,
            )

        if args.read:
            result, active_entries = read_point_status(
                bacnet=bacnet,
                device_address=device_address,
                object_type=obj_type,
                object_instance=obj_inst,
                property_name=args.property,
                device_id=device_id,
                point_name=resolved_point_name,
            )
            print(tabulate([result], headers="keys", tablefmt="psql"))
            if active_entries:
                priority_rows = [
                    {
                        "priority": prio,
                        "value": val,
                        "active": "*" if idx == 0 else "",
                    }
                    for idx, (prio, val) in enumerate(active_entries)
                ]
                print("\nPriority Array (non-null entries):")
                print(tabulate(priority_rows, headers="keys", tablefmt="psql"))
            elif active_entries is not None:
                print(
                    "\nPriority Array: all 16 priority slots are null (using relinquishDefault)."
                )
        else:
            result = write_point_value(
                bacnet=bacnet,
                device_address=device_address,
                object_type=obj_type,
                object_instance=obj_inst,
                value=args.value,
                property_name=args.property,
                priority=args.priority,
                device_id=device_id,
                point_name=resolved_point_name,
            )

            print(tabulate([result], headers="keys", tablefmt="psql"))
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
        print("\nOperation aborted by user.")
        sys.exit(130)
    except Exception as e:
        print(f"\nOperation encountered a fatal error: {e}")
        sys.exit(1)
