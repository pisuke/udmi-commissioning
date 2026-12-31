#!/usr/bin/env python3

import importlib.util
import os
import socket
import struct
import sys
import tempfile
import threading
import types
import unittest
from unittest import mock

# Provide lightweight stubs if BAC0/tabulate are not installed in the active test runner
if "BAC0" not in sys.modules and importlib.util.find_spec("BAC0") is None:
    bac0_stub = types.ModuleType("BAC0")
    bac0_stub.lite = mock.MagicMock()
    bac0_stub.device = mock.MagicMock()
    bac0_stub.log_level = mock.MagicMock()
    sys.modules["BAC0"] = bac0_stub

if "tabulate" not in sys.modules and importlib.util.find_spec("tabulate") is None:
    tabulate_stub = types.ModuleType("tabulate")
    tabulate_stub.tabulate = lambda df, **kwargs: str(df)
    sys.modules["tabulate"] = tabulate_stub

SCRIPT_PATH = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "bacnet-scan.py")
)
spec = importlib.util.spec_from_file_location("bacnet_scan", SCRIPT_PATH)
bacnet_scan = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bacnet_scan)


def _build_iam_packet(device_id, snet=None, sadr=None):
    """Helper to build a BACnet/IP I-Am response packet for tests."""
    obj_id = (8 << 22) | (device_id & 0x3FFFFF)
    if snet is not None and sadr is not None:
        npdu = (
            b"\x01\x08"
            + struct.pack("!HB", snet, len(sadr))
            + sadr
        )
    else:
        npdu = b"\x01\x00"
    apdu = (
        b"\x10\x00"  # Unconfirmed-Request, I-Am
        + b"\xc4"
        + struct.pack("!I", obj_id)
        + b"\x22\x05\xc4"  # maxAPDU=1476
        + b"\x91\x00"  # segmentation=both
        + b"\x21\x0f"  # vendorId=15
    )
    payload = npdu + apdu
    return struct.pack("!BBH", 0x81, 0x0A, 4 + len(payload)) + payload


def _build_read_prop_ack_device_id(device_id, invoke_id=1, echo_wildcard=True):
    """Helper to build a ReadProperty-ACK for objectIdentifier."""
    hdr_id = 4194303 if echo_wildcard else device_id
    hdr_obj = (8 << 22) | (hdr_id & 0x3FFFFF)
    val_obj = (8 << 22) | (device_id & 0x3FFFFF)
    npdu = b"\x01\x00"
    apdu = (
        struct.pack("!BBB", 0x30, invoke_id & 0xFF, 0x0C)  # Complex-ACK, ReadProperty
        + b"\x0c"
        + struct.pack("!I", hdr_obj)
        + b"\x19\x4b"  # propertyIdentifier = 75 (objectIdentifier)
        + b"\x3e"  # [3] opening
        + b"\xc4"
        + struct.pack("!I", val_obj)
        + b"\x3f"  # [3] closing
    )
    payload = npdu + apdu
    return struct.pack("!BBH", 0x81, 0x0A, 4 + len(payload)) + payload


def _build_iam_router_packet(networks):
    """Helper to build an I-Am-Router-To-Network packet."""
    npdu = bytearray(b"\x01\x80\x01")
    for net in networks:
        npdu.extend(struct.pack("!H", net))
    return struct.pack("!BBH", 0x81, 0x0A, 4 + len(npdu)) + bytes(npdu)


def _build_bacnet_error_packet(invoke_id=1):
    """Helper to build a BACnet Error APDU (e.g., unknown-object for wildcard 4194303)."""
    npdu = b"\x01\x00"
    apdu = struct.pack("!BBB", 0x50, invoke_id & 0xFF, 0x0C) + b"\x91\x01\x91\x1f"
    payload = npdu + apdu
    return struct.pack("!BBH", 0x81, 0x0A, 4 + len(payload)) + payload


class TestBacnetScanCrossVlan(unittest.TestCase):

    def test_parse_target_spec_cidr_range_and_ips(self):
        # CIDR /30 has 2 hosts + 1 broadcast
        res_cidr = bacnet_scan.parse_target_spec("10.20.30.0/30")
        self.assertEqual(
            res_cidr["hosts"], [("10.20.30.1", 47808), ("10.20.30.2", 47808)]
        )
        self.assertEqual(res_cidr["broadcasts"], [("10.20.30.3", 47808)])

        # Non-strict host bits in CIDR + custom port
        res_port = bacnet_scan.parse_target_spec("10.20.30.5/30:47809")
        self.assertEqual(
            res_port["hosts"], [("10.20.30.5", 47809), ("10.20.30.6", 47809)]
        )
        self.assertEqual(res_port["broadcasts"], [("10.20.30.7", 47809)])

        # Shorthand IP range
        res_range = bacnet_scan.parse_target_spec("10.20.30.10-12")
        self.assertEqual(
            res_range["hosts"],
            [
                ("10.20.30.10", 47808),
                ("10.20.30.11", 47808),
                ("10.20.30.12", 47808),
            ],
        )

        # Comma-separated IPs with custom port and deduplication
        res_ips = bacnet_scan.parse_target_spec(
            "10.20.30.40, 10.20.30.41:47809, 10.20.30.40"
        )
        self.assertEqual(
            res_ips["hosts"], [("10.20.30.40", 47808), ("10.20.30.41", 47809)]
        )

        # Legacy .255 subnet broadcast creates a /24 fallback
        res_bcast = bacnet_scan.parse_target_spec(
            "10.20.30.255", treat_255_as_broadcast=True
        )
        self.assertEqual(res_bcast["hosts"], [])
        self.assertEqual(res_bcast["broadcasts"], [("10.20.30.255", 47808)])
        self.assertEqual(len(res_bcast["fallback_subnets"]), 1)
        self.assertEqual(str(res_bcast["fallback_subnets"][0][0]), "10.20.30.0/24")

    def test_parse_local_bind_address(self):
        self.assertEqual(bacnet_scan.parse_local_bind_address(""), ("0.0.0.0", 47808))
        self.assertEqual(
            bacnet_scan.parse_local_bind_address("10.10.10.5/24"), ("10.10.10.5", 47808)
        )
        self.assertEqual(
            bacnet_scan.parse_local_bind_address("10.10.10.5/24:47809"),
            ("10.10.10.5", 47809),
        )
        self.assertEqual(
            bacnet_scan.parse_local_bind_address("10.10.10.5:47810"),
            ("10.10.10.5", 47810),
        )

    def test_address_matches_target_no_prefix_collision(self):
        self.assertTrue(bacnet_scan.address_matches_target("10.0.0.1", "10.0.0.1"))
        self.assertTrue(
            bacnet_scan.address_matches_target("10.0.0.1:47808", "10.0.0.1")
        )
        self.assertFalse(bacnet_scan.address_matches_target("10.0.0.10", "10.0.0.1"))
        self.assertTrue(
            bacnet_scan.address_matches_target("10.0.0.1:47809", "10.0.0.1", 47809)
        )

    def test_packet_builders_and_parsers(self):
        # Unicast Who-Is without limits
        whois_pkt = bacnet_scan.build_whois_packet()
        self.assertEqual(whois_pkt, b"\x81\x0a\x00\x08\x01\x00\x10\x08")

        # Broadcast Who-Is with limits
        whois_lim = bacnet_scan.build_whois_packet(limits=(1000, 2000), broadcast=True)
        self.assertEqual(whois_lim[:4], b"\x81\x0b\x00\x0e")
        self.assertEqual(whois_lim[4:], b"\x01\x00\x10\x08\x0a\x03\xe8\x1a\x07\xd0")

        # Unicast ReadProperty(device:4194303, objectIdentifier)
        rp_pkt = bacnet_scan.build_read_device_id_packet(invoke_id=7)
        self.assertEqual(
            rp_pkt,
            b"\x81\x0a\x00\x11\x01\x04\x00\x05\x07\x0c\x0c\x02\x3f\xff\xff\x19\x4b",
        )

        # Parse I-Am
        iam_parsed = bacnet_scan.parse_bacnet_response(
            _build_iam_packet(1234), "10.20.30.40", 47808
        )
        self.assertEqual(iam_parsed["kind"], "device")
        self.assertEqual(iam_parsed["address"], "10.20.30.40")
        self.assertEqual(iam_parsed["device_id"], 1234)
        self.assertEqual(iam_parsed["source"], "i-am")

        # Parse routed I-Am (MS/TP device 5 on network 2001 behind router 10.20.30.1)
        routed_iam = bacnet_scan.parse_bacnet_response(
            _build_iam_packet(5555, snet=2001, sadr=b"\x05"), "10.20.30.1", 47808
        )
        self.assertEqual(routed_iam["kind"], "device")
        self.assertEqual(routed_iam["address"], "2001:5")
        self.assertEqual(routed_iam["device_id"], 5555)
        self.assertEqual(routed_iam["router_ip"], "10.20.30.1")
        self.assertEqual(routed_iam["snet"], 2001)

        # Parse ReadProperty-ACK for wildcard 4194303
        rp_ack_parsed = bacnet_scan.parse_bacnet_response(
            _build_read_prop_ack_device_id(9876, invoke_id=7, echo_wildcard=True),
            "10.20.30.41",
            47809,
        )
        self.assertEqual(rp_ack_parsed["kind"], "device")
        self.assertEqual(rp_ack_parsed["address"], "10.20.30.41:47809")
        self.assertEqual(rp_ack_parsed["device_id"], 9876)
        self.assertEqual(rp_ack_parsed["source"], "read-property")

        # Parse I-Am-Router-To-Network
        router_parsed = bacnet_scan.parse_bacnet_response(
            _build_iam_router_packet([2001, 2002]), "10.20.30.1", 47808
        )
        self.assertEqual(router_parsed["kind"], "router")
        self.assertEqual(router_parsed["address"], "10.20.30.1")
        self.assertEqual(router_parsed["networks"], [2001, 2002])

        # Parse BACnet Error response
        err_parsed = bacnet_scan.parse_bacnet_response(
            _build_bacnet_error_packet(invoke_id=7), "10.20.30.42", 47808
        )
        self.assertEqual(err_parsed["kind"], "bacnet_error")
        self.assertEqual(err_parsed["address"], "10.20.30.42")

    def test_probe_bacnet_targets_live_udp_loopback(self):
        """Simulates two remote VLAN devices over real UDP loopback sockets:
        - Device A replies ONLY to confirmed ReadProperty(4194303) (simulating blocked I-Am broadcast)
        - Device B replies with I-Am AND I-Am-Router-To-Network([3001])
        """
        stop_event = threading.Event()

        sock_a = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock_a.bind(("127.0.0.1", 0))
        port_a = sock_a.getsockname()[1]
        sock_a.settimeout(0.05)

        sock_b = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock_b.bind(("127.0.0.1", 0))
        port_b = sock_b.getsockname()[1]
        sock_b.settimeout(0.05)

        def server_a():
            while not stop_event.is_set():
                try:
                    data, addr = sock_a.recvfrom(1024)
                except socket.timeout:
                    continue
                except OSError:
                    break
                # Ignore Who-Is (0x10 0x08); only reply to Confirmed ReadProperty (0x00)
                if len(data) >= 10 and (data[6] >> 4) == 0:
                    invoke_id = data[8]
                    sock_a.sendto(
                        _build_read_prop_ack_device_id(1001, invoke_id=invoke_id), addr
                    )

        def server_b():
            while not stop_event.is_set():
                try:
                    data, addr = sock_b.recvfrom(1024)
                except socket.timeout:
                    continue
                except OSError:
                    break
                if len(data) >= 7 and data[5] == 0x80 and data[6] == 0x00:
                    sock_b.sendto(_build_iam_router_packet([3001]), addr)
                elif len(data) >= 8 and data[6] == 0x10 and data[7] == 0x08:
                    sock_b.sendto(_build_iam_packet(2002), addr)

        t_a = threading.Thread(target=server_a, daemon=True)
        t_b = threading.Thread(target=server_b, daemon=True)
        t_a.start()
        t_b.start()

        try:
            res = bacnet_scan.probe_bacnet_targets(
                hosts=[("127.0.0.1", port_a), ("127.0.0.1", port_b)],
                local_address="127.0.0.1:0",
                timeout=0.5,
                send_delay=0.0,
            )
        finally:
            stop_event.set()
            t_a.join(timeout=1.0)
            t_b.join(timeout=1.0)
            sock_a.close()
            sock_b.close()

        expected_a = (f"127.0.0.1:{port_a}", 1001)
        expected_b = (f"127.0.0.1:{port_b}", 2002)
        self.assertIn(expected_a, res["devices"])
        self.assertIn(expected_b, res["devices"])
        self.assertEqual(res["routers"], {f"127.0.0.1:{port_b}": [3001]})
        self.assertEqual(res["unresolved_hosts"], [])

    def test_create_data_direct_enumeration_fallback_with_index_object_list(self):
        """Verifies point enumeration succeeds via direct unicast reads when BAC0.device
        and bulk objectList/readMultiple both fail (common across VLANs / non-segmented devices).
        """
        fake_bacnet = mock.MagicMock()

        def fake_read(cmd):
            if cmd == "10.20.30.40 device 1234 objectList":
                raise RuntimeError("SegmentationNotSupported")
            responses = {
                "10.20.30.40 device 1234 objectList 0": 3,
                "10.20.30.40 device 1234 objectList 1": ("device", 1234),
                "10.20.30.40 device 1234 objectList 2": ("analogInput", 1),
                "10.20.30.40 device 1234 objectList 3": ("binaryOutput", 2),
                "10.20.30.40 analogInput 1 objectName": "ZN_T",
                "10.20.30.40 analogInput 1 presentValue": 21.8,
                "10.20.30.40 analogInput 1 description": "Zone Temp",
                "10.20.30.40 analogInput 1 units": "degreesCelsius",
                "10.20.30.40 binaryOutput 2 objectName": "FAN_CMD",
                "10.20.30.40 binaryOutput 2 presentValue": "active",
                "10.20.30.40 binaryOutput 2 description": "Supply Fan",
                "10.20.30.40 binaryOutput 2 inactiveText": "OFF",
                "10.20.30.40 binaryOutput 2 activeText": "ON",
            }
            return responses.get(cmd)

        fake_bacnet.read.side_effect = fake_read
        fake_bacnet.readMultiple.side_effect = RuntimeError("ReadPropertyMultiple unsupported")

        with tempfile.TemporaryDirectory() as tmpdir:
            with mock.patch.object(
                bacnet_scan.BAC0,
                "device",
                side_effect=RuntimeError("SegmentationNotSupported"),
            ):
                _, points = bacnet_scan.create_data(
                    output_path=tmpdir,
                    verbose=False,
                    discovered_devices=[("AHU_1", "VendorX", "10.20.30.40", 1234)],
                    network=fake_bacnet,
                    devicesonly=False,
                )

            self.assertIn("1234_AHU_1", points)
            df = points["1234_AHU_1"]
            self.assertEqual(list(df.index), ["ZN_T", "FAN_CMD"])
            self.assertEqual(df.loc["ZN_T", "value"], 21.8)
            self.assertEqual(df.loc["ZN_T", "units_or_states"], "degreesCelsius")
            self.assertEqual(df.loc["ZN_T", "object"], "analogInput:1")
            self.assertEqual(df.loc["FAN_CMD", "value"], "active")
            self.assertEqual(df.loc["FAN_CMD", "units_or_states"], "OFF, ON")
            self.assertEqual(df.loc["FAN_CMD", "object"], "binaryOutput:2")
            self.assertTrue(os.path.exists(os.path.join(tmpdir, "1234_AHU_1.csv")))

    def test_main_cross_vlan_subnet_and_point_enumeration(self):
        fake_bacnet = mock.MagicMock()
        fake_bacnet.devices = []
        fake_bacnet.discoveredDevices = {}

        fake_bacnet.readMultiple.return_value = [
            "VAV_301",
            "VendorY",
            "1.2.3",
            "ModelZ",
            "SN001",
            "Floor 3 VAV",
            "Room 301",
            "2.0",
        ]

        def fake_read(cmd):
            responses = {
                "10.20.30.40 device 4567 objectList": [
                    ("device", 4567),
                    ("analogValue", 1),
                ],
                "10.20.30.40 analogValue 1 objectName": "ZN_T_SP",
                "10.20.30.40 analogValue 1 presentValue": 22.0,
                "10.20.30.40 analogValue 1 description": "Setpoint",
                "10.20.30.40 analogValue 1 units": "degreesCelsius",
            }
            return responses.get(cmd)

        fake_bacnet.read.side_effect = fake_read

        mock_probe = {
            "devices": [("10.20.30.40", 4567)],
            "routers": {},
            "unresolved_hosts": [],
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            orig_cwd = os.getcwd()
            os.chdir(tmpdir)
            try:
                with mock.patch.object(
                    bacnet_scan, "discover_cross_vlan_targets", return_value=mock_probe
                ) as probe_fn, mock.patch.object(
                    bacnet_scan.BAC0, "lite", return_value=fake_bacnet
                ) as lite_fn, mock.patch.object(
                    bacnet_scan.BAC0,
                    "device",
                    side_effect=RuntimeError("fallback to direct"),
                ), mock.patch.object(
                    bacnet_scan, "make_sheet"
                ) as make_sheet_fn:
                    bacnet_scan.main(
                        [
                            "-s",
                            "10.20.30.0/24",
                            "--bbmd",
                            "10.20.30.1",
                            "-x",
                            "vlan30.xlsx",
                        ]
                    )

                probe_fn.assert_called_once()
                lite_fn.assert_called_once_with(
                    deviceId=4194300,
                    modelName="bacnet-scan",
                    bbmdAddress="10.20.30.1:47808",
                    bbmdTTL=900,
                )
                make_sheet_fn.assert_called_once()
                devices_df, points_dict, sheet_path = make_sheet_fn.call_args[0]
                self.assertEqual(sheet_path, os.path.join("bacnet_devices", "vlan30.xlsx"))
                self.assertEqual(len(devices_df), 1)
                self.assertEqual(devices_df.iloc[0]["device_name"], "VAV_301")
                self.assertEqual(devices_df.iloc[0]["ip_address"], "10.20.30.40")
                self.assertIn("4567_VAV_301", points_dict)
                self.assertEqual(
                    points_dict["4567_VAV_301"].loc["ZN_T_SP", "value"], 22.0
                )
                fake_bacnet.disconnect.assert_called_once()
            finally:
                os.chdir(orig_cwd)

    def test_main_cross_vlan_ip_with_explicit_device_id(self):
        fake_bacnet = mock.MagicMock()
        fake_bacnet.devices = []
        fake_bacnet.discoveredDevices = {}
        fake_bacnet.readMultiple.side_effect = RuntimeError("no rpm")

        def fake_read(cmd):
            responses = {
                "10.20.40.15 device 7777 objectName": "CHILLER_1",
                "10.20.40.15 device 7777 vendorName": "Trane",
                "10.20.40.15 device 7777 objectList": [
                    ("device", 7777),
                    ("analogInput", 5),
                ],
                "10.20.40.15 analogInput 5 objectName": "CHW_S_T",
                "10.20.40.15 analogInput 5 presentValue": 6.5,
                "10.20.40.15 analogInput 5 units": "degreesCelsius",
            }
            return responses.get(cmd)

        fake_bacnet.read.side_effect = fake_read

        empty_probe = {"devices": [], "routers": {}, "unresolved_hosts": []}

        with tempfile.TemporaryDirectory() as tmpdir:
            orig_cwd = os.getcwd()
            os.chdir(tmpdir)
            try:
                with mock.patch.object(
                    bacnet_scan, "discover_cross_vlan_targets", return_value=empty_probe
                ), mock.patch.object(
                    bacnet_scan.BAC0, "lite", return_value=fake_bacnet
                ), mock.patch.object(
                    bacnet_scan.BAC0,
                    "device",
                    side_effect=RuntimeError("fallback to direct"),
                ), mock.patch.object(
                    bacnet_scan, "make_sheet"
                ) as make_sheet_fn:
                    bacnet_scan.main(
                        ["-i", "10.20.40.15", "-b", "7777", "-x", "chiller.xlsx"]
                    )

                make_sheet_fn.assert_called_once()
                devices_df, points_dict, _ = make_sheet_fn.call_args[0]
                self.assertEqual(devices_df.iloc[0]["device_name"], "CHILLER_1")
                self.assertEqual(devices_df.iloc[0]["device_vendor"], "Trane")
                self.assertIn("7777_CHILLER_1", points_dict)
                self.assertEqual(
                    points_dict["7777_CHILLER_1"].loc["CHW_S_T", "value"], 6.5
                )
            finally:
                os.chdir(orig_cwd)

    def test_discover_cross_vlan_targets_255_fallback_to_unicast_slash24(self):
        calls = []

        def fake_probe(hosts, broadcasts=None, **kwargs):
            calls.append((list(hosts), list(broadcasts or [])))
            if len(calls) == 1:
                return {"devices": [], "routers": {}, "unresolved_hosts": []}
            return {
                "devices": [("10.20.30.55", 3055)],
                "routers": {},
                "unresolved_hosts": [],
            }

        with mock.patch.object(bacnet_scan, "probe_bacnet_targets", side_effect=fake_probe):
            res = bacnet_scan.discover_cross_vlan_targets(
                "10.20.30.255",
                treat_255_as_broadcast=True,
                timeout=0.5,
            )

        self.assertEqual(len(calls), 2)
        # First call tried directed broadcast only
        self.assertEqual(calls[0][0], [])
        self.assertEqual(calls[0][1], [("10.20.30.255", 47808)])
        # Second call fell back to unicast sweep of all 254 /24 hosts
        self.assertEqual(len(calls[1][0]), 254)
        self.assertEqual(calls[1][0][0], ("10.20.30.1", 47808))
        self.assertEqual(calls[1][0][-1], ("10.20.30.254", 47808))
        self.assertEqual(res["devices"], [("10.20.30.55", 3055)])

    def test_discover_devices_behind_routers(self):
        fake_bacnet = mock.MagicMock()
        fake_bacnet.devices = []
        fake_bacnet.discoveredDevices = {("2001:5", 8005): {}}

        with mock.patch.object(bacnet_scan.time, "sleep"):
            routed = bacnet_scan.discover_devices_behind_routers(
                fake_bacnet,
                routers_map={"10.20.30.1": [2001]},
                limits=(8000, 9000),
                wait_seconds=0,
            )

        fake_bacnet.whois_router_to_network.assert_called_once_with(
            network=None, destination="10.20.30.1"
        )
        fake_bacnet.whois.assert_called_once_with(
            "2001:* 8000 9000", global_broadcast=False
        )
        self.assertEqual(routed, [("Unknown_8005", "", "2001:5", 8005)])


if __name__ == "__main__":
    unittest.main(verbosity=2)
