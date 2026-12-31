## UDMI Commissioning Tools

This repository provides a suite of Python utilities for discovering BACnet devices, reading and writing BACnet points, generating Mango Automation UDMI configuration files, and validating that field device values match cloud telemetry in GCP Pub/Sub.

### Applications Overview

| Application | Description |
| :--- | :--- |
| [`bacnet-scan.py`](#bacnet-scanpy) | Discovers BACnet devices (locally or across VLANs via subnet/IP/BBMD) and enumerates their points, exporting device lists and point spreadsheets (`.xlsx`, `.xls`, `.ods`, `.csv`). |
| [`bacnet-write.py`](#bacnet-writepy) | Discovers BACnet devices and points, reads (checks) current values & active priority arrays, and actuates (writes/relinquishes) points locally or across VLANs (subnet, IP, router, BBMD). |
| [`udmi-commissioning.py`](#udmi-commissioningpy) | Compares local BACnet/Modbus field point values against UDMI telemetry messages received from GCP Pub/Sub and writes validation results to a spreadsheet. |
| [`sheet2mangojson.py`](#sheet2mangojsonpy) | Converts BACnet scan spreadsheets (with BDNS/DBO cloud mappings) into Mango Automation JSON configuration files for BACnet Data Sources and UDMI Publishers (GUI and CLI). |

### Installation

These tools depend on the `BAC0` Python library, which has been tested with Python 3.9 and Python 3.10. It is recommended to create and activate a virtual environment first:

```bash
python3.9 -m venv py39
source py39/bin/activate
```

Install the Python library dependencies:

```bash
python3 -m pip install -r requirements.txt
```

On Linux (Debian/Ubuntu), if you plan to use the graphical interface (Tkinter) of `sheet2mangojson.py`, install:

```bash
sudo apt install python3-tk
```

### Versioning (`version.txt`)

Each application's version is managed individually in [`version.txt`](version.txt):

```ini
bacnet-scan=0.46
bacnet-write=0.46
udmi-commissioning=0.41
sheet2mangojson=0.41
```

Edit any line in `version.txt` to update that program's version independently (used in the startup banner, `--version` output, GUI window title, and PyInstaller `--onefile` builds). You can check any tool's version with:

```bash
./bacnet-scan.py --version
./bacnet-write.py --version
./udmi-commissioning.py --version
./sheet2mangojson.py --version
```

---

## `bacnet-scan.py`

Discovers BACnet devices on the local network or across routed VLANs and exports their device metadata and object/point lists into a spreadsheet (stored under `bacnet_devices/`). The exported spreadsheet can be used as input for `udmi-commissioning.py` and `sheet2mangojson.py`.

For cross-VLAN scans where broadcast traffic (`Who-Is` / `I-Am` and directed broadcasts) is blocked by L3 routers, `bacnet-scan.py` combines unicast `Who-Is`, confirmed unicast wildcard `ReadProperty(device:4194303, objectIdentifier)`, and `Who-Is-Router-To-Network` probing (with optional BBMD foreign-device registration), followed by resilient unicast point enumeration with automatic fallbacks for non-segmented devices.

### Usage

**Local BACnet scan:**

```bash
./bacnet-scan.py -x bacnet-scan-output.xlsx
```

Specify the local BACnet IP interface if needed (for instance `192.168.1.100/24`):

```bash
./bacnet-scan.py -x bacnet-scan-output.xlsx -a 192.168.1.100/24
```

**Cross-VLAN discovery by subnet, IP range, or device IP:**

```bash
# Scan an entire remote VLAN subnet (CIDR) and enumerate all discovered points
./bacnet-scan.py -s 10.20.30.0/24 -x vlan30.xlsx

# Scan multiple remote subnets or an IP range
./bacnet-scan.py -s 10.20.30.0/24,10.20.40.0/24 -x multi-vlan.xlsx
./bacnet-scan.py -s 10.20.30.1-50 -x vlan30-range.xlsx

# Scan a specific device IP (or comma-separated IPs / custom port) across VLANs
./bacnet-scan.py -i 10.20.30.40 -x device40.xlsx
./bacnet-scan.py -i 10.20.30.40,10.20.30.41:47809 -x devices.xlsx

# Scan a specific device IP when its BACnet Device ID is already known (bypasses broadcast discovery)
./bacnet-scan.py -i 10.20.30.40 -b 12345 -x device-12345.xlsx

# Register as a Foreign Device with a BBMD on a remote VLAN
./bacnet-scan.py --bbmd 10.20.30.1:47808 -g -x bbmd-scan.xlsx

# Device-only scan (skip point enumeration)
./bacnet-scan.py -s 10.20.30.0/24 -d -x devices-only.xlsx
```

### Command Line Options

| Flag | Argument | Description | Default |
| :--- | :--- | :--- | :--- |
| `-h`, `--help` | — | Show help message and exit. | — |
| `-v`, `--verbose` | flag | Increase verbosity level. | `False` |
| `-x`, `--export` | `<file>` | Output spreadsheet filename (`.xlsx`, `.xls`, `.ods`). | `bacnet-scan.xlsx` |
| `-a`, `--address` | `<ip[/mask][:port]>` | IP address of the local BACnet interface. | `""` |
| `-n`, `--networks` | `<list>` | Comma-separated list of target BACnet network numbers. | `""` |
| `-b`, `--bacnetid` | `<id>` | Restrict the scan to a single device with this BACnet ID (can be combined with `-i` or `-s`). | `""` |
| `-r`, `--range` | `<start,end>` | Restrict the scan to a BACnet device ID range. | `""` |
| `-d`, `--deviceonly` | flag | Only execute device discovery (skip point enumeration). | `False` |
| `-g`, `--globalscan` | flag | Execute a global broadcast BACnet scan. | `False` |
| `-s`, `--subnet`, `--subnet_broadcast` | `<cidr\|range\|ip>` | Target subnet(s) across VLANs in CIDR notation (`10.20.30.0/24`), IP range (`10.20.30.1-50`), or subnet broadcast (`10.20.30.255`, automatically falls back to `/24` unicast sweep if directed broadcast is blocked). | `""` |
| `-i`, `--ip` | `<ip[:port],...>` | Target device IP address(es) across VLANs (single or comma-separated). | `""` |
| `--port` | `<port>` | Default target BACnet/IP UDP port for `-s`, `-i`, and `--bbmd`. | `47808` |
| `--bbmd` | `<ip[:port]>` | BBMD address to register as a BACnet Foreign Device across VLANs. | `""` |
| `--bbmd-ttl` | `<sec>` | Foreign Device registration TTL in seconds when using `--bbmd`. | `900` |
| `--timeout` | `<sec>` | Response wait timeout in seconds for cross-VLAN subnet/IP discovery. | `3.0` |
| `-e`, `--exclude` | `<list>` | Comma-separated list of BACnet device IDs to exclude from the scan. | `""` |

### Output Example

![BACnet scan output](img/bacnet-scan-output.png)

---

## `bacnet-write.py`

Discovers BACnet devices and points, checks current values and active priorities (`priorityArray` and `relinquishDefault`), and actuates (writes or relinquishes) points on BACnet devices — locally or across routed VLANs using `BAC0`.

For cross-VLAN operation where broadcast traffic (`Who-Is` / `I-Am` and directed broadcasts) is blocked by L3 routers, `bacnet-write.py` combines unicast `Who-Is`, confirmed unicast wildcard `ReadProperty(device:4194303, objectIdentifier)`, `Who-Is-Router-To-Network` router discovery/registration (for MS/TP devices behind remote routers), optional BBMD foreign-device registration, and index-by-index `objectList` fallbacks for non-segmented devices.

### Usage

**Discover devices and points across VLANs:**

```bash
# Discover all BACnet devices on a remote VLAN subnet (CIDR or IP range)
./bacnet-write.py -s 10.20.30.0/24 --list-devices

# Discover devices via a remote BBMD
./bacnet-write.py --bbmd 10.20.30.1:47808 -g --list-devices

# List all points (with values and active priorities) on a remote device
./bacnet-write.py -i 10.20.30.40 --list-points

# List points matching a substring filter on a device discovered by subnet + BACnet ID
./bacnet-write.py -s 10.20.30.0/24 -b 12345 --list-points -p ZN_T
```

**Check the current value and active priority of a point:**

```bash
# Check by device IP and object specification (works across VLANs via unicast)
./bacnet-write.py -i 10.20.30.40 -o analogValue:1 -r

# Check by remote VLAN subnet, BACnet device ID, and point objectName
./bacnet-write.py -s 10.20.30.0/24 -b 12345 -p ZN_T_SP --check
```

When run with `-r` / `--read` / `--check`, the tool prints a summary table containing `current_value`, `active_priority` (the highest-precedence non-null slot 1–16, `none (relinquishDefault)`, or `N/A` for non-commandable objects), `relinquish_default`, and `units`, followed by a table of all non-null `priorityArray` slots.

**Actuate (write) a value to a point across VLANs (with optional priority):**

```bash
# Write 22.5 to analogValue:1 on a remote VLAN IP at priority 8
./bacnet-write.py -i 10.20.30.40 -o av:1 -w 22.5 --priority 8

# Discover device 12345 on remote VLAN 10.20.30.0/24, resolve point name, and write
./bacnet-write.py -s 10.20.30.0/24 -b 12345 -p Fan_Cmd -w active --priority 8

# Actuate a routed MS/TP device (2001:4) behind a BACnet router on another VLAN
./bacnet-write.py -i 2001:4 --router 10.20.30.1 -o av:1 -w 21.5 --priority 8
```

**Relinquish (release) a priority slot:**

```bash
./bacnet-write.py -i 10.20.30.40 -o av:1 -w null --priority 8
# or
./bacnet-write.py -i 10.20.30.40 -o av:1 -w release --priority 8
```

Supported object type shorthand aliases include `ai`, `ao`, `av`, `bi`, `bo`, `bv`, `msi`, `mso`, `msv`, and `csv` (as well as full camelCase names like `analogValue` or `binaryOutput`).

### Command Line Options

| Flag | Argument | Description | Default |
| :--- | :--- | :--- | :--- |
| `-h`, `--help` | — | Show help message and exit. | — |
| `--version` | — | Show program version and exit. | — |
| `-v`, `--verbose` | flag | Increase verbosity level. | `False` |
| `-a`, `--address` | `<ip[/mask][:port]>` | IP address of the local BACnet interface. | `""` |
| `-i`, `--ip` | `<addr>` | IP[:port] or routed BACnet address of the target device (e.g. `10.20.30.40`, `10.20.30.40:47809`, or `2001:4`). | `""` |
| `-b`, `--bacnetid` | `<id>` | BACnet device ID of the target device (e.g. `12345`). | `""` |
| `-o`, `--object` | `<type:inst>` | Target BACnet object as `<objectType>:<instance>` (e.g. `analogValue:1`, `av:1`). | `""` |
| `--instance` | `<num>` | Target BACnet object instance number (optional if included in `--object`). | `""` |
| `-p`, `--point` | `<name>` | Target BACnet point `objectName` (or case-insensitive substring filter with `--list-points`). | `""` |
| `-w`, `--value` | `<val>` | Value to write (use `null`/`release`/`relinquish` to clear a priority). Mutually exclusive with `-r`, `--list-devices`, `--list-points`. | `None` |
| `-r`, `--read`, `--check` | flag | Check (read) the current value and active priority without writing. | `False` |
| `--list-devices`, `--discover-devices` | flag | Discover and list BACnet devices locally or across VLANs. | `False` |
| `--list-points`, `--discover-points` | flag | Discover and list points on the target BACnet device across VLANs. | `False` |
| `--priority` | `<1-16>` | BACnet write priority (1–16). | `None` |
| `--property` | `<prop>` | BACnet property to read or write. | `presentValue` |
| `-n`, `--networks` | `<list>` | Comma-separated target BACnet networks for device discovery. | `""` |
| `-g`, `--globalscan` | flag | Use global broadcast when discovering target device(s). | `False` |
| `-s`, `--subnet`, `--subnet_broadcast` | `<cidr\|range\|ip>` | Target subnet(s) across VLANs in CIDR notation (`10.20.30.0/24`), IP range (`10.20.30.1-50`), or subnet broadcast (`10.20.30.255`, with automatic `/24` unicast fallback). | `""` |
| `--router` | `<ip[:port]>` | Remote VLAN BACnet/IP router IP[:port] for reaching routed MS/TP devices (e.g. `2001:4`). | `""` |
| `--port` | `<port>` | Default target BACnet/IP UDP port for `-s`, `-i`, `--router`, and `--bbmd`. | `47808` |
| `--bbmd` | `<ip[:port]>` | BBMD address to register as a BACnet Foreign Device across VLANs. | `""` |
| `--bbmd-ttl` | `<sec>` | Foreign Device registration TTL in seconds when using `--bbmd`. | `900` |
| `--timeout` | `<sec>` | Response wait timeout in seconds for cross-VLAN subnet/IP discovery. | `3.0` |

---

## `udmi-commissioning.py`

Compares local field device point values (BACnet or Modbus) against UDMI telemetry values appearing in a GCP Pub/Sub subscription, and exports the validation results to a spreadsheet.

### Preparing the Input File

Use the output spreadsheet generated by `bacnet-scan.py` as the input file for `udmi-commissioning.py`. Open it in Excel, LibreOffice, or Google Sheets and add the `cloud_device_id` and `cloud_point_name` columns as shown below:

![UDMI commissioning input file](img/input.png)

### Usage

```bash
./udmi-commissioning.py -p GCP-PROJECT-NAME -s GCP-PUBSUB-SUBSCRIPTION -i input.xlsx -o output.xlsx
```

Leave the tool running until it has received messages for all target points from GCP Pub/Sub. Press `CTRL+C` to stop listening and save the output spreadsheet.

### Command Line Options

| Flag | Argument | Description | Default |
| :--- | :--- | :--- | :--- |
| `-h`, `--help` | — | Show help message and exit. | — |
| `-v`, `--verbose` | flag | Increase verbosity level. | `False` |
| `-p`, `--project` | `<id>` | **[REQUIRED]** GCP project ID. | `""` |
| `-s`, `--sub` | `<name>` | **[REQUIRED]** GCP Pub/Sub subscription name. | `""` |
| `-i`, `--input` | `<file>` | Input spreadsheet containing the point list (`.xlsx`, `.ods`). | `input.xlsx` |
| `-o`, `--output` | `<file>` | Output spreadsheet for validation results (`.xlsx`, `.ods`). | `output.xlsx` |
| `-a`, `--address` | `<ip>` | IP address of the local BACnet interface. | `""` |
| `-t`, `--timeout` | `<sec>` | Time interval in seconds to listen for Pub/Sub messages. | `3600` |

### Output Example

![UDMI commissioning validation output](img/output.png)

---

## `sheet2mangojson.py`

Converts structured BACnet scan spreadsheets (containing BACnet scan results and BDNS/DBO cloud mappings) into Mango Automation JSON configuration files. Supports Mango UDMI driver versions **v5.5.***, **v5.4.***, and **v5.3.***, generating BACnet Data Sources and UDMI Publisher configurations (including proxy devices and key generation).

### Usage

#### Interactive GUI Mode (Default)

Run without command-line arguments to launch the Tkinter configuration window:

```bash
./sheet2mangojson.py
```

#### Command Line Interface (CLI) Mode

Pass the required input spreadsheet and output prefix arguments to run non-interactively:

```bash
./sheet2mangojson.py -i <input_file> -o <output_prefix> [optional_arguments]
```

### Command Line Options

#### Required Arguments (CLI Mode)

| Flag | Argument | Description |
| :--- | :--- | :--- |
| `-i`, `--input` | `<path>` | **[REQUIRED]** Input spreadsheet file path (e.g. `scan.xlsx`). |
| `-o`, `--output` | `<prefix>` | **[REQUIRED]** Output file prefix (e.g. `site_config` generates `site_config_bacnet_config.json`, etc.). |

#### Optional Arguments

| Flag | Argument | Description | Default |
| :--- | :--- | :--- | :--- |
| `-v`, `--verbose` | flag | Enable detailed debug output. | `False` |
| `--udmi-version` | `5.5.*`, `5.4.*`, or `5.3.*` | Target Mango UDMI driver version. | `5.5.*` |
| `-u`, `--unique` | flag | Create a unique BACnet Data Source per device found in the spreadsheet. | `True` |
| `--ds-enabled` | `True` or `False` | Set the BACnet Data Source's initial `enabled` status. | `True` |
| `-l`, `--localdevice` | `<id>` | ID of the BACnet Local Device in Mango. | `98777` |
| `-b`, `--broadcast` | `<ip>` | Broadcast address for the BACnet Local Device. | `255.255.255.255` |
| `--timeout` | `<ms>` | BACnet Local Device `timeout` in milliseconds. | `30000` |
| `--retries` | `<count>` | BACnet Local Device `retries` count. | `0` |
| `--segtimeout` | `<ms>` | BACnet Local Device `segTimeout` in milliseconds. | `10000` |
| `-p`, `--publisher` | `<name>` | Name for the Mango UDMI publisher device. | `CGWV-1` |
| `-j`, `--project` | `<id>` | GCP project ID for the UDMI publisher. | `bos-platform-prod` |
| `-g`, `--region` | `<region>` | GCP region for the UDMI publisher. | `us-central1` |
| `-r`, `--registry` | `<id>` | IoT Core registry ID for the UDMI publisher. | `ZZ-ABC-DEF` |
| `-s`, `--site` | `<name>` | IoT Core site name for the UDMI publisher. | `ZZ-ABC-DEF` |
| `--hostname` | `<host>` | UDMI hostname (used for v5.4.* and v5.5.* templates). | `mqtt.bos.goog` |
