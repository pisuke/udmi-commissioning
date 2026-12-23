## UDMI Commissioning Tools

This repository provides a suite of Python utilities for discovering BACnet devices, reading and writing BACnet points, generating Mango Automation UDMI configuration files, and validating that field device values match cloud telemetry in GCP Pub/Sub.

### Applications Overview

| Application | Description |
| :--- | :--- |
| [`bacnet-scan.py`](#bacnet-scanpy) | Discovers BACnet devices and enumerates their points on the local network, exporting device lists and point spreadsheets (`.xlsx`, `.xls`, `.ods`, `.csv`). |
| [`bacnet-write.py`](#bacnet-writepy) | Reads (checks) the current value and active priority array of a specific BACnet point, or writes/relinquishes a value at an optional BACnet priority (1–16). |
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

---

## `bacnet-scan.py`

Discovers BACnet devices on the network and exports their device metadata and object/point lists into a spreadsheet (stored under `bacnet_devices/`). The exported spreadsheet can be used as input for `udmi-commissioning.py` and `sheet2mangojson.py`.

### Usage

```bash
./bacnet-scan.py -x bacnet-scan-output.xlsx
```

Specify the local BACnet IP interface if needed (for instance `192.168.1.100`):

```bash
./bacnet-scan.py -x bacnet-scan-output.xlsx -a 192.168.1.100
```

Scan a single device by IP or BACnet device ID, or perform a device-only Who-Is scan:

```bash
./bacnet-scan.py -i 192.168.1.50 -x single-device.xlsx
./bacnet-scan.py -b 12345 -x device-12345.xlsx
./bacnet-scan.py -d -g -x devices-only.xlsx
```

### Command Line Options

| Flag | Argument | Description | Default |
| :--- | :--- | :--- | :--- |
| `-h`, `--help` | — | Show help message and exit. | — |
| `-v`, `--verbose` | flag | Increase verbosity level. | `False` |
| `-x`, `--export` | `<file>` | Output spreadsheet filename (`.xlsx`, `.xls`, `.ods`). | `bacnet-scan.xlsx` |
| `-a`, `--address` | `<ip>` | IP address of the local BACnet interface. | `""` |
| `-n`, `--networks` | `<list>` | Comma-separated list of target BACnet network numbers. | `""` |
| `-b`, `--bacnetid` | `<id>` | Restrict the scan to a single device with this BACnet ID. | `""` |
| `-r`, `--range` | `<start,end>` | Restrict the scan to a BACnet device ID range. | `""` |
| `-d`, `--deviceonly` | flag | Only execute a BACnet Who-Is device scan (skip point enumeration). | `False` |
| `-g`, `--globalscan` | flag | Execute a global broadcast BACnet scan. | `False` |
| `-s`, `--subnet_broadcast` | `<ip>` | Restrict the scan to a specific subnet broadcast address. | `""` |
| `-i`, `--ip` | `<ip>` | Restrict the scan to a specific device with this IP address. | `""` |
| `-e`, `--exclude` | `<list>` | Comma-separated list of BACnet device IDs to exclude from the scan. | `""` |

### Output Example

![BACnet scan output](img/bacnet-scan-output.png)

---

## `bacnet-write.py`

Reads (checks) or writes a value on a specific BACnet point/object of a target BACnet device using `BAC0`. Useful during commissioning to verify point values, inspect active BACnet priorities (`priorityArray` and `relinquishDefault`), test commandable overrides, and relinquish priorities.

### Usage

**Check the current value and active priority of a point:**

```bash
# Check by device IP and object specification
./bacnet-write.py -i 192.168.1.50 -o analogValue:1 -r

# Check by BACnet device ID and point objectName
./bacnet-write.py -b 12345 -p ZN_T_SP --check
```

When run with `-r` / `--read` / `--check`, the tool prints a summary table containing `current_value`, `active_priority` (the highest-precedence non-null slot 1–16, `none (relinquishDefault)`, or `N/A` for non-commandable objects), `relinquish_default`, and `units`, followed by a table of all non-null `priorityArray` slots.

**Write a value to a point (with optional priority):**

```bash
# Write 22.5 to analogValue:1 at priority 8
./bacnet-write.py -i 192.168.1.50 -o av:1 -w 22.5 --priority 8

# Write 'active' to a binaryOutput by BACnet device ID and point name
./bacnet-write.py -b 12345 -p Fan_Cmd -w active --priority 8
```

**Relinquish (release) a priority slot:**

```bash
./bacnet-write.py -i 192.168.1.50 -o av:1 -w null --priority 8
# or
./bacnet-write.py -i 192.168.1.50 -o av:1 -w release --priority 8
```

Supported object type shorthand aliases include `ai`, `ao`, `av`, `bi`, `bo`, `bv`, `msi`, `mso`, `msv`, and `csv` (as well as full camelCase names like `analogValue` or `binaryOutput`).

### Command Line Options

| Flag | Argument | Description | Default |
| :--- | :--- | :--- | :--- |
| `-h`, `--help` | — | Show help message and exit. | — |
| `-v`, `--verbose` | flag | Increase verbosity level. | `False` |
| `-a`, `--address` | `<ip>` | IP address of the local BACnet interface. | `""` |
| `-i`, `--ip` | `<addr>` | IP or BACnet address of the target device (e.g. `192.168.1.50` or `2001:4`). | `""` |
| `-b`, `--bacnetid` | `<id>` | BACnet device ID of the target device (e.g. `12345`). | `""` |
| `-o`, `--object` | `<type:inst>` | Target BACnet object as `<objectType>:<instance>` (e.g. `analogValue:1`, `av:1`). | `""` |
| `--instance` | `<num>` | Target BACnet object instance number (optional if included in `--object`). | `""` |
| `-p`, `--point` | `<name>` | Target BACnet point `objectName` (alternative to `--object`). | `""` |
| `-w`, `--value` | `<val>` | Value to write (use `null`/`release`/`relinquish` to clear a priority). Mutually exclusive with `-r`. | `None` |
| `-r`, `--read`, `--check` | flag | Check (read) the current value and active priority without writing. Mutually exclusive with `-w`. | `False` |
| `--priority` | `<1-16>` | BACnet write priority (1–16). | `None` |
| `--property` | `<prop>` | BACnet property to read or write. | `presentValue` |
| `-n`, `--networks` | `<list>` | Comma-separated target BACnet networks for device discovery. | `""` |
| `-g`, `--globalscan` | flag | Use global broadcast when discovering target device by BACnet ID. | `False` |
| `-s`, `--subnet_broadcast` | `<ip>` | Subnet broadcast address when discovering target device by BACnet ID. | `""` |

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
