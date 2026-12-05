#!/usr/bin/env python3
"""Generate synthetic, schema-driven HCBS CSV files. Requires PyYAML."""

import argparse
import csv
import io
import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory


FILE_TIMESTAMP = "%Y%m%d%H%M%S"
DATE_FORMATS = {
    "yyyyMMdd": "%Y%m%d",
    "yyyy-MM-dd": "%Y-%m-%d",
    "yyyyMMddHHmmss": FILE_TIMESTAMP,
    "yyyy-MM-dd HH:mm:ss": "%Y-%m-%d %H:%M:%S",
    "yyyy-MM-dd'T'HH:mm:ss": "%Y-%m-%dT%H:%M:%S",
}
SIZE_UNITS = {
    "B": 1,
    "KB": 1000,
    "MB": 1000**2,
    "GB": 1000**3,
    "KIB": 1024,
    "MIB": 1024**2,
    "GIB": 1024**3,
}
INTEGER_LIMITS = {
    "int": 2**31,
    "IntegerType": 2**31,
    "LongType": 2**63,
    "ShortType": 2**15,
    "ByteType": 2**7,
}
STRING_LITERALS = {
    "usage_service_type": "DATA",
    "service_category": "DATA",
    "call_type": "DATA",
    "service_id": "data",
    "apn": "internet.example",
    "ggsn_address": "192.0.2.10",
    "pdp_address": "198.51.100.2",
    "access_network_address": "203.0.113.15",
    "pay_type": "PREPAID",
    "roam_state": "HOME",
    "3gpp_pdp_type": "IP",
    "3gpp_charging_characteristics": "0800",
}


def parse_size(value):
    match = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([a-zA-Z]+)?", value.strip())
    if not match or (match[2] or "B").upper() not in SIZE_UNITS:
        raise argparse.ArgumentTypeError("use bytes or a size like 50MB or 50MiB")
    size = Decimal(match[1]) * SIZE_UNITS[(match[2] or "B").upper()]
    if size < 1 or size != size.to_integral_value():
        raise argparse.ArgumentTypeError("size must be a positive whole number of bytes")
    return int(size)


def load_source(path, yaml):
    source = yaml.safe_load(path.read_text(encoding="utf-8"))["source"]
    if source.get("format", "csv").lower() != "csv":
        raise ValueError("source.format must be csv")
    schema = source["schema"]
    if not isinstance(schema, list) or not schema:
        raise ValueError("source.schema must be a nonempty list")
    options = source.get("options", {})
    delimiter = options.get("sep", options.get("delimiter", ","))
    if not isinstance(delimiter, str) or len(delimiter) != 1 or delimiter in '\r\n"':
        raise ValueError("source.options.sep must be a single CSV delimiter")
    header = str(options.get("header", False)).lower()
    if header not in {"true", "false"}:
        raise ValueError("source.options.header must be true or false")
    return schema, options, delimiter, header == "true"


def field_generator(field, options):
    name = field["name"]
    type_name = re.sub(r"\(\)$", "", field["type"].strip())
    if type_name == "StringType":
        if name == "src_file_name":
            return lambda row, row_id, filename, start, end: filename
        if name in {"session_id", "charging_id", "cdr_id"}:
            prefix = {"session_id": "test-session-", "charging_id": "test-charge-", "cdr_id": ""}[name]
            return lambda row, row_id, filename, start, end: prefix + row_id
        if name in {"pri_identity", "calling_party_number", "charging_party_number", "imei", "calling_party_imsi"}:
            return lambda row, row_id, filename, start, end: f"{1 + row % 50_000:012d}"
        if name in STRING_LITERALS or name.startswith("reserved_"):
            value = STRING_LITERALS.get(name, options.get("nullValue", ""))
            return lambda row, row_id, filename, start, end: value
        return lambda row, row_id, filename, start, end: f"test-{name}-{row % 50_000:05d}"

    if type_name in {"TimestampType", "TimestampNTZType", "DateType"}:
        option = "dateFormat" if type_name == "DateType" else "timestampFormat"
        default = "yyyy-MM-dd" if type_name == "DateType" else "yyyy-MM-dd'T'HH:mm:ss"
        date_format = options.get(option, default)
        if date_format not in DATE_FORMATS:
            raise ValueError(f"unsupported {option} {date_format!r} for {name}")
        pattern = DATE_FORMATS[date_format]
        use_end = "end" in name
        return lambda row, row_id, filename, start, end: (end if use_end else start).strftime(pattern)

    decimal_type = re.fullmatch(r"DecimalType\(\s*(\d+)\s*,\s*(\d+)\s*\)", type_name)
    if decimal_type:
        precision, scale = map(int, decimal_type.groups())
        if not 0 <= scale <= precision <= 38 or not precision:
            raise ValueError(f"invalid decimal precision or scale for {name}")
        if name == "cdr_id" and precision >= 20 and scale == 0:
            return lambda row, row_id, filename, start, end: row_id
        if name == "session_duration" and precision >= 3 and scale == 0:
            return lambda row, row_id, filename, start, end: (end - start).seconds
        if name == "cdr_sub_id":
            return lambda row, row_id, filename, start, end: 0
        limit = min(10**precision, 100_000)
        if scale == 0:
            return lambda row, row_id, filename, start, end: row % limit
        decimal_places = 10**scale

        def scaled_value(row, row_id, filename, start, end):
            integer, fraction = divmod(row % limit, decimal_places)
            return f"{integer}.{fraction:0{scale}d}"

        return scaled_value

    if type_name in INTEGER_LIMITS:
        limit = min(INTEGER_LIMITS[type_name], 100_000)
        return lambda row, row_id, filename, start, end: row % limit
    if type_name in {"DoubleType", "FloatType"}:
        return lambda row, row_id, filename, start, end: (row % 100_000) / 100
    if type_name == "BooleanType":
        return lambda row, row_id, filename, start, end: "true" if row % 2 else "false"
    raise ValueError(f"unsupported type {field['type']!r} for {name}")


def next_file(output_dir, prefix):
    pattern = re.compile(rf"{re.escape(prefix)}_(\d{{14}})_synthetic_(\d+)\.csv")
    existing = [
        (datetime.strptime(match[1], FILE_TIMESTAMP), int(match[2]))
        for path in output_dir.glob(f"{prefix}_*_synthetic_*.csv")
        if (match := pattern.fullmatch(path.name))
    ]
    if existing:
        return max(timestamp for timestamp, _ in existing) + timedelta(hours=1), max(
            sequence for _, sequence in existing
        ) + 1
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0, tzinfo=None)
    return now, 1


def write_file(path, size, columns, generators, delimiter, header, file_hour):
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, delimiter=delimiter, lineterminator="\n")

    def encode_row(values):
        buffer.seek(0)
        buffer.truncate()
        writer.writerow(values)
        return buffer.getvalue().encode("utf-8")

    header_bytes = encode_row(columns) if header else b""
    size_written = len(header_bytes)
    row_count = 0
    id_prefix = f"91{file_hour:%Y%m%d%H}"
    with path.open("xb") as output:
        output.write(header_bytes)
        while size_written < size:
            row = row_count + 1
            if row >= 10**8:
                raise ValueError("size exceeds the per-file limit of 99,999,999 rows")
            start = file_hour + timedelta(seconds=row % 3_300)
            end = start + timedelta(seconds=15 + row % 180)
            row_id = f"{id_prefix}{row:08d}"
            record = encode_row(
                generate(row, row_id, path.name, start, end) for generate in generators
            )
            if size_written + len(record) > size:
                break
            output.write(record)
            size_written += len(record)
            row_count += 1
    if not row_count:
        raise ValueError(f"{size:,} bytes is too small for one record and any CSV header")
    return row_count, size_written


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source_yaml", type=Path, help="Spark source schema YAML file")
    parser.add_argument("count", type=int, help="number of CSV files to generate")
    parser.add_argument("size", type=parse_size, help="target size per file, e.g. 50MB or 50MiB")
    parser.add_argument("--output-dir", type=Path, help="defaults to spark/data/<YAML stem in uppercase>")
    args = parser.parse_args()
    if args.count < 1:
        parser.error("count must be positive")
    try:
        import yaml
    except ImportError:
        parser.error("PyYAML is required. Install it with python3 -m pip install PyYAML.")

    try:
        prefix = args.source_yaml.stem.upper()
        output_dir = args.output_dir or Path(__file__).resolve().parent.parent / prefix
        schema, options, delimiter, header = load_source(args.source_yaml, yaml)
        columns = [field["name"] for field in schema]
        generators = [field_generator(field, options) for field in schema]
        output_dir.mkdir(parents=True, exist_ok=True)
        hour, sequence = next_file(output_dir, prefix)
        published = []
        with TemporaryDirectory(prefix=".generating-", dir=output_dir) as temporary:
            staging = Path(temporary)
            results = []
            for offset in range(args.count):
                file_hour = hour + timedelta(hours=offset)
                name = f"{prefix}_{file_hour:{FILE_TIMESTAMP}}_synthetic_{sequence + offset:02d}.csv"
                staged_file = staging / name
                rows, actual_size = write_file(
                    staged_file, args.size, columns, generators, delimiter, header, file_hour
                )
                results.append((staged_file, rows, actual_size))
            try:
                for staged_file, _, _ in results:
                    destination = output_dir / staged_file.name
                    destination.hardlink_to(staged_file)
                    published.append(destination)
            except (OSError, KeyboardInterrupt):
                for destination in published:
                    destination.unlink()
                raise
        for staged_file, rows, actual_size in results:
            print(f"{output_dir / staged_file.name}  {rows:,} rows  {actual_size:,} bytes")
    except (KeyError, TypeError, AttributeError, ValueError, OSError, yaml.YAMLError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
