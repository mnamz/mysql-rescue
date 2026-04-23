#!/usr/bin/env python3
"""
mysql-rescue: Recover data from MySQL/MariaDB data directories without a running server.

Reads .frm files (table schema) and .ibd files (InnoDB row data) directly from disk,
and outputs a complete SQL file with CREATE TABLE statements and INSERT data.

Supports MariaDB 10.x / MySQL 5.x .frm format and InnoDB DYNAMIC/COMPACT row format
with 16KB pages, file-per-table tablespaces, utf8mb4 charset.

Usage:
    python recover.py /path/to/datadir/database_name -o output.sql
    python recover.py /path/to/datadir/database_name  # prints to stdout
"""

import argparse
import csv
import datetime
import io
import os
import re
import struct
import sys
from pathlib import Path


# ===========================================================================
# .frm parser — extract CREATE TABLE from binary .frm files
# ===========================================================================

MYSQL_TYPES = {
    0: "DECIMAL", 1: "TINY", 2: "SHORT", 3: "LONG", 4: "FLOAT", 5: "DOUBLE",
    6: "NULL", 7: "TIMESTAMP", 8: "LONGLONG", 9: "INT24", 10: "DATE", 11: "TIME",
    12: "DATETIME", 13: "YEAR", 14: "NEWDATE", 15: "VARCHAR", 16: "BIT",
    17: "TIMESTAMP2", 18: "DATETIME2", 19: "TIME2",
    246: "NEWDECIMAL", 247: "ENUM", 248: "SET", 249: "TINY_BLOB",
    250: "MEDIUM_BLOB", 251: "LONG_BLOB", 252: "BLOB", 253: "VAR_STRING",
    254: "STRING", 255: "GEOMETRY",
}

CHARSETS = {
    8: ("latin1", 1), 11: ("ascii", 1), 24: ("gb2312", 2),
    28: ("gbk", 2), 33: ("utf8", 3), 45: ("utf8mb4", 4),
    63: ("binary", 1), 83: ("utf8", 3), 224: ("utf8mb4", 4),
    255: ("utf8mb4", 4),
}

DB_TYPES = {
    0: "UNKNOWN", 9: "MyISAM", 10: "MRG_MYISAM", 12: "InnoDB",
    27: "Aria", 127: "DEFAULT",
}

UTYPE_NEXT_NUMBER = 15
UTYPE_TIMESTAMP_DN = 21
UTYPE_TIMESTAMP_UN = 22
UTYPE_TIMESTAMP_DNUN = 23

FLAG_DECIMAL = 1
FLAG_ZEROFILL = 4
FLAG_INTERVAL = 256
FLAG_BLOB = 1024
FLAG_NO_DEFAULT = 16384
FLAG_MAYBE_NULL = 32768


def _uint16(data, offset):
    return struct.unpack_from("<H", data, offset)[0]


def _uint24(data, offset):
    return data[offset] | (data[offset + 1] << 8) | (data[offset + 2] << 16)


def _uint32(data, offset):
    return struct.unpack_from("<I", data, offset)[0]


def _get_charset_info(charset_id):
    if charset_id in CHARSETS:
        return CHARSETS[charset_id]
    return ("latin1", 1) if charset_id < 64 else ("utf8mb4", 4)


def _format_column_type(type_code, length, flags, charset_id, interval_nr, labels):
    type_name = MYSQL_TYPES.get(type_code, f"UNKNOWN_{type_code}")
    charset_name, maxlen = _get_charset_info(charset_id)
    is_binary = charset_name == "binary"

    if type_name == "TINY":
        display = f"tinyint({length})"
    elif type_name == "SHORT":
        display = f"smallint({length})"
    elif type_name == "INT24":
        display = f"mediumint({length})"
    elif type_name == "LONG":
        display = f"int({length})"
    elif type_name == "LONGLONG":
        display = f"bigint({length})"
    elif type_name == "FLOAT":
        display = "float"
    elif type_name == "DOUBLE":
        display = "double"
    elif type_name in ("DECIMAL", "NEWDECIMAL"):
        scale = (flags >> 8) & 31
        precision = length
        if scale:
            precision -= 1
        if flags & FLAG_DECIMAL:
            precision -= 1
        display = f"decimal({precision},{scale})"
    elif type_name in ("VARCHAR", "VAR_STRING"):
        char_len = length // maxlen if maxlen > 0 else length
        display = f"varbinary({char_len})" if is_binary else f"varchar({char_len})"
    elif type_name == "STRING":
        char_len = length // maxlen if maxlen > 0 else length
        display = f"binary({char_len})" if is_binary else f"char({char_len})"
    elif type_name == "TINY_BLOB":
        display = "tinyblob" if is_binary else "tinytext"
    elif type_name == "BLOB":
        display = "blob" if is_binary else "text"
    elif type_name == "MEDIUM_BLOB":
        display = "mediumblob" if is_binary else "mediumtext"
    elif type_name == "LONG_BLOB":
        display = "longblob" if is_binary else "longtext"
    elif type_name in ("DATE", "NEWDATE"):
        display = "date"
    elif type_name in ("TIME", "TIME2"):
        display = "time"
    elif type_name in ("DATETIME", "DATETIME2"):
        display = "datetime"
    elif type_name in ("TIMESTAMP", "TIMESTAMP2"):
        display = "timestamp"
    elif type_name == "YEAR":
        display = f"year({length})"
    elif type_name == "ENUM":
        if labels:
            display = "enum(" + ",".join(f"'{v}'" for v in labels) + ")"
        else:
            display = "enum(/* labels not found */)"
    elif type_name == "SET":
        if labels:
            display = "set(" + ",".join(f"'{v}'" for v in labels) + ")"
        else:
            display = "set(/* labels not found */)"
    elif type_name == "BIT":
        display = f"bit({length})"
    elif type_name == "GEOMETRY":
        display = "geometry"
    else:
        display = f"{type_name}({length})"

    if type_name in (
        "TINY", "SHORT", "INT24", "LONG", "LONGLONG",
        "FLOAT", "DOUBLE", "DECIMAL", "NEWDECIMAL",
    ):
        if not (flags & FLAG_DECIMAL):
            display += " unsigned"
        if flags & FLAG_ZEROFILL:
            display += " zerofill"

    return display


def _parse_labels(labels_data):
    if not labels_data:
        return []
    groups = []
    for group in labels_data.split(b"\x00"):
        if not group:
            continue
        values = [p.decode("utf8", errors="replace") for p in group.split(b"\xff") if p]
        if values:
            groups.append(values)
    return groups


def _parse_keys(keyinfo_data, col_names):
    HA_NOSAME = 1
    HA_FULLTEXT = 128
    HA_SPATIAL = 1024

    if len(keyinfo_data) < 6:
        return []

    pos = 0
    key_count = keyinfo_data[pos]
    pos += 1

    if key_count < 128:
        key_parts_count = keyinfo_data[pos]
        pos += 1
        pos += 2
    else:
        key_count = (key_count & 0x7F) | (keyinfo_data[pos] << 7)
        pos += 1
        key_parts_count = _uint16(keyinfo_data, pos)
        pos += 2

    key_extra_length = _uint16(keyinfo_data, pos)
    pos += 2

    if key_count == 0:
        return []

    names_offset = pos + key_count * 8 + key_parts_count * 9
    key_extra_data = keyinfo_data[names_offset : names_offset + key_extra_length]

    key_names = []
    if key_extra_data:
        parts = key_extra_data.split(b"\x00", 1)
        key_names = [p.decode("utf8", errors="replace") for p in parts[0].split(b"\xff") if p]

    keys = []
    for k_idx in range(key_count):
        if pos + 8 > len(keyinfo_data):
            break

        flags = _uint16(keyinfo_data, pos) ^ HA_NOSAME
        parts_count = keyinfo_data[pos + 4]
        pos += 8

        col_refs = []
        for _ in range(parts_count):
            if pos + 9 > len(keyinfo_data):
                break
            fieldnr = _uint16(keyinfo_data, pos) & 0x3FFF
            pos += 9
            col_idx = fieldnr - 1
            if 0 <= col_idx < len(col_names):
                col_refs.append(f"`{col_names[col_idx]}`")
            else:
                col_refs.append(f"`col_{col_idx}`")

        key_name = key_names[k_idx] if k_idx < len(key_names) else f"key_{k_idx}"
        cols_str = ",".join(col_refs)

        is_unique = bool(flags & HA_NOSAME)
        is_fulltext = bool(flags & HA_FULLTEXT)
        is_spatial = bool(flags & HA_SPATIAL)

        if key_name == "PRIMARY":
            keys.append(f"  PRIMARY KEY ({cols_str})")
        elif is_fulltext:
            keys.append(f"  FULLTEXT KEY `{key_name}` ({cols_str})")
        elif is_spatial:
            keys.append(f"  SPATIAL KEY `{key_name}` ({cols_str})")
        elif is_unique:
            keys.append(f"  UNIQUE KEY `{key_name}` ({cols_str})")
        else:
            keys.append(f"  KEY `{key_name}` ({cols_str})")

    return keys


def parse_frm(filepath):
    """Parse a .frm file and return a CREATE TABLE statement."""
    with open(filepath, "rb") as f:
        data = f.read()

    if len(data) < 64 or data[0] != 0xFE or data[1] != 0x01:
        raise ValueError(f"{filepath} is not a valid .frm file")

    table_name = Path(filepath).stem
    legacy_db_type = data[3]
    names_length_hdr = _uint16(data, 0x04)
    keyinfo_offset = _uint16(data, 0x06)
    keyinfo_length = _uint16(data, 0x0E)
    if keyinfo_length == 0xFFFF:
        keyinfo_length = _uint32(data, 0x2F)
    defaults_length = _uint16(data, 0x10)
    extrainfo_length = _uint32(data, 0x37)
    table_charset_id = data[0x26]

    defaults_offset = keyinfo_offset + keyinfo_length
    extrainfo_offset = defaults_offset + defaults_length

    engine_name = DB_TYPES.get(legacy_db_type, "InnoDB")
    if extrainfo_offset + extrainfo_length <= len(data):
        extra = data[extrainfo_offset : extrainfo_offset + extrainfo_length]
        if len(extra) >= 2:
            conn_len = _uint16(extra, 0)
            pos = 2 + conn_len
            if pos + 2 <= len(extra):
                engine_len = _uint16(extra, pos)
                pos += 2
                if pos + engine_len <= len(extra):
                    engine_name = extra[pos : pos + engine_len].decode("utf8", errors="replace")

    header_size = 64
    forminfo_offset = _uint32(data, header_size + names_length_hdr)
    if forminfo_offset >= len(data) or forminfo_offset == 0:
        raise ValueError(f"Invalid forminfo offset in {filepath}")

    column_count = _uint16(data, forminfo_offset + 258)
    screens_length = _uint16(data, forminfo_offset + 260)
    fi_names_length = _uint16(data, forminfo_offset + 268)
    labels_length = _uint16(data, forminfo_offset + 274)

    metadata_offset = forminfo_offset + 288 + screens_length
    names_start = metadata_offset + 17 * column_count
    names_data = data[names_start : names_start + fi_names_length]

    col_names = [p.decode("utf8", errors="replace") for p in names_data.split(b"\xff") if p and p != b"\x00"]

    labels_start = names_start + fi_names_length
    labels_data = data[labels_start : labels_start + labels_length]
    all_labels = _parse_labels(labels_data) if labels_length > 0 else []

    keyinfo_data = data[keyinfo_offset : keyinfo_offset + keyinfo_length]
    keys = _parse_keys(keyinfo_data, col_names)

    columns = []
    for i in range(column_count):
        off = metadata_offset + i * 17
        meta = data[off : off + 17]

        length = _uint16(meta, 3)
        flags = _uint16(meta, 8)
        unireg = meta[10]
        charset_high = meta[11]
        interval_nr = meta[12]
        type_code = meta[13]
        charset_low = meta[14]

        charset_id = (charset_high << 8) | charset_low
        col_name = col_names[i] if i < len(col_names) else f"column_{i}"
        labels = all_labels[interval_nr - 1] if 0 < interval_nr <= len(all_labels) else None

        type_str = _format_column_type(type_code, length, flags, charset_id, interval_nr, labels)
        is_nullable = bool(flags & FLAG_MAYBE_NULL)
        is_auto_inc = unireg == UTYPE_NEXT_NUMBER

        ts_extra = ""
        if unireg == UTYPE_TIMESTAMP_DN:
            ts_extra = " DEFAULT current_timestamp()"
        elif unireg == UTYPE_TIMESTAMP_UN:
            ts_extra = " ON UPDATE current_timestamp()"
        elif unireg == UTYPE_TIMESTAMP_DNUN:
            ts_extra = " DEFAULT current_timestamp() ON UPDATE current_timestamp()"

        col_def = f"  `{col_name}` {type_str}"
        if not is_nullable:
            col_def += " NOT NULL"
        else:
            col_def += " DEFAULT NULL"
        if is_auto_inc:
            col_def += " AUTO_INCREMENT"
        if ts_extra:
            col_def += ts_extra

        columns.append(col_def)

    lines = [f"CREATE TABLE `{table_name}` ("]
    all_lines = columns + keys
    for i, line in enumerate(all_lines):
        lines.append(line + "," if i < len(all_lines) - 1 else line)
    lines.append(f") ENGINE={engine_name} DEFAULT CHARSET={_get_charset_info(table_charset_id)[0]};")

    return "\n".join(lines)


# ===========================================================================
# Schema parser — parse CREATE TABLE SQL into column metadata for .ibd extraction
# ===========================================================================

def parse_schema_sql(sql_text):
    """Parse CREATE TABLE statements and return table definitions."""
    tables = {}
    pattern = r"CREATE TABLE `(\w+)`\s*\((.*?)\)\s*ENGINE=\w+"
    for m in re.finditer(pattern, sql_text, re.DOTALL):
        table_name = m.group(1)
        body = m.group(2)

        columns = []
        pk_columns = []

        for line in body.split("\n"):
            line = line.strip().rstrip(",")
            if not line:
                continue

            pk_match = re.match(r"PRIMARY KEY \((.+)\)", line)
            if pk_match:
                pk_columns = [c.strip().strip("`") for c in pk_match.group(1).split(",")]
                continue

            if re.match(r"(UNIQUE\s+)?KEY\s+|INDEX\s+|CONSTRAINT\s+", line):
                continue

            col_match = re.match(r"`(\w+)`\s+(\w+)(?:\(([^)]+)\))?\s*(.*)", line)
            if col_match:
                col_name = col_match.group(1)
                col_type = col_match.group(2).lower()
                col_size = col_match.group(3)
                col_rest = col_match.group(4)

                columns.append({
                    "name": col_name,
                    "type": col_type,
                    "size": int(col_size) if col_size and col_size.isdigit() else None,
                    "nullable": "NOT NULL" not in col_rest,
                    "auto_increment": "AUTO_INCREMENT" in col_rest,
                })

        tables[table_name] = {"columns": columns, "pk_columns": pk_columns}

    return tables


# ===========================================================================
# .ibd extractor — read InnoDB row data from tablespace files
# ===========================================================================

PAGE_SIZE = 16384
FIL_PAGE_INDEX = 0x45BF
PAGE_TYPE_OFFSET = 24
PAGE_LEVEL_OFFSET = 64
PAGE_N_RECS_OFFSET = 54
INFIMUM_OFFSET = 99
SUPREMUM_OFFSET = 112


def _is_variable_length(col):
    return col["type"] in (
        "varchar", "text", "tinytext", "mediumtext", "longtext",
        "blob", "mediumblob", "longblob",
    )


def _fixed_col_size(col):
    sizes = {
        "int": 4, "bigint": 8, "smallint": 2, "tinyint": 1,
        "double": 8, "float": 4, "date": 3, "timestamp": 4, "datetime": 5,
    }
    return sizes.get(col["type"])


def _decode_signed_int(raw):
    val = struct.unpack(">I", raw)[0] ^ 0x80000000
    return val - 0x100000000 if val >= 0x80000000 else val


def _decode_signed_bigint(raw):
    val = struct.unpack(">Q", raw)[0] ^ 0x8000000000000000
    return val - 0x10000000000000000 if val >= 0x8000000000000000 else val


def _decode_date(raw):
    val = ((raw[0] << 16) | (raw[1] << 8) | raw[2]) ^ 0x800000
    if val == 0:
        return "0000-00-00"
    day = val & 0x1F
    month = (val >> 5) & 0x0F
    year = val >> 9
    return f"{year:04d}-{month:02d}-{day:02d}"


def _decode_timestamp(raw):
    ts = struct.unpack(">I", raw)[0]
    if ts == 0:
        return "0000-00-00 00:00:00"
    try:
        dt = datetime.datetime.fromtimestamp(ts, tz=datetime.timezone.utc)
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except (OSError, OverflowError, ValueError):
        return str(ts)


def _decode_column_value(col, data_bytes):
    t = col["type"]
    if t == "int":
        return _decode_signed_int(data_bytes)
    elif t == "bigint":
        return _decode_signed_bigint(data_bytes)
    elif t == "smallint":
        val = struct.unpack(">H", data_bytes)[0] ^ 0x8000
        return val - 0x10000 if val >= 0x8000 else val
    elif t == "tinyint":
        val = data_bytes[0] ^ 0x80
        return val - 0x100 if val >= 0x80 else val
    elif t == "double":
        return struct.unpack("<d", data_bytes)[0]
    elif t == "float":
        return struct.unpack("<f", data_bytes)[0]
    elif t == "date":
        return _decode_date(data_bytes)
    elif t == "timestamp":
        return _decode_timestamp(data_bytes)
    elif t in ("varchar", "text", "tinytext", "mediumtext", "longtext"):
        try:
            return data_bytes.decode("utf-8", errors="replace")
        except Exception:
            return data_bytes.hex()
    else:
        return data_bytes.hex()


def _parse_single_record(page_data, rec_ptr, pk_cols, non_pk_cols, all_cols_ordered,
                          nullable_indices, null_bitmap_size, varlen_indices):
    info_byte = page_data[rec_ptr - 5]
    if (info_byte >> 5) & 1:  # delete mark
        return None

    rec_type = page_data[rec_ptr - 3] & 0x07
    if rec_type != 0:  # not ordinary record
        return None

    null_bitmap_start = rec_ptr - 5 - null_bitmap_size
    null_flags = int.from_bytes(page_data[null_bitmap_start : null_bitmap_start + null_bitmap_size], "little")

    null_set = set()
    for bit_idx, col_idx in enumerate(nullable_indices):
        if null_flags & (1 << bit_idx):
            null_set.add(col_idx)

    pos = null_bitmap_start
    varlen_lengths = {}
    for col_idx in varlen_indices:
        if col_idx in null_set:
            varlen_lengths[col_idx] = 0
            continue
        pos -= 1
        if pos < 0:
            return None
        first_byte = page_data[pos]
        if first_byte & 0x80:
            pos -= 1
            if pos < 0:
                return None
            second_byte = page_data[pos]
            length = ((first_byte & 0x3F) << 8) | second_byte
            varlen_lengths[col_idx] = -1 if (first_byte & 0x40) else length
        else:
            varlen_lengths[col_idx] = first_byte

    data_pos = rec_ptr
    values = {}

    for col in pk_cols:
        col_idx = all_cols_ordered.index(col)
        if _is_variable_length(col):
            length = varlen_lengths.get(col_idx, 0)
            if length == -1:
                values[col["name"]] = "[OVERFLOW]"
                data_pos += 20
            elif length > 0:
                values[col["name"]] = _decode_column_value(col, page_data[data_pos : data_pos + length])
                data_pos += length
            else:
                values[col["name"]] = ""
        else:
            sz = _fixed_col_size(col)
            if sz is None:
                return None
            values[col["name"]] = _decode_column_value(col, page_data[data_pos : data_pos + sz])
            data_pos += sz

    data_pos += 13  # DB_TRX_ID (6) + DB_ROLL_PTR (7)

    for col in non_pk_cols:
        col_idx = all_cols_ordered.index(col)
        if col_idx in null_set:
            values[col["name"]] = None
            continue
        if _is_variable_length(col):
            length = varlen_lengths.get(col_idx, 0)
            if length == -1:
                values[col["name"]] = "[OVERFLOW]"
                data_pos += 20
            elif length > 0:
                if data_pos + length > PAGE_SIZE:
                    values[col["name"]] = "[TRUNCATED]"
                    break
                values[col["name"]] = _decode_column_value(col, page_data[data_pos : data_pos + length])
                data_pos += length
            else:
                values[col["name"]] = ""
        else:
            sz = _fixed_col_size(col)
            if sz is None:
                return None
            if data_pos + sz > PAGE_SIZE:
                values[col["name"]] = "[TRUNCATED]"
                break
            values[col["name"]] = _decode_column_value(col, page_data[data_pos : data_pos + sz])
            data_pos += sz

    return values


def _parse_leaf_page(page_data, table_def):
    pk_cols = [col_map for name in table_def["pk_columns"]
               for col_map in [next(c for c in table_def["columns"] if c["name"] == name)]]
    pk_set = set(table_def["pk_columns"])
    non_pk_cols = [c for c in table_def["columns"] if c["name"] not in pk_set]
    all_cols_ordered = pk_cols + non_pk_cols

    nullable_indices = [i for i, col in enumerate(all_cols_ordered) if col["nullable"]]
    null_bitmap_size = (len(nullable_indices) + 7) // 8
    varlen_indices = [i for i, col in enumerate(all_cols_ordered) if _is_variable_length(col)]

    next_off = struct.unpack(">h", page_data[INFIMUM_OFFSET - 2 : INFIMUM_OFFSET])[0]
    rec_ptr = INFIMUM_OFFSET + next_off

    records = []
    for _ in range(10000):
        if rec_ptr == SUPREMUM_OFFSET:
            break
        try:
            record = _parse_single_record(
                page_data, rec_ptr, pk_cols, non_pk_cols, all_cols_ordered,
                nullable_indices, null_bitmap_size, varlen_indices,
            )
            if record is not None:
                records.append(record)
        except Exception:
            pass

        try:
            next_off = struct.unpack(">h", page_data[rec_ptr - 2 : rec_ptr])[0]
            if next_off == 0:
                break
            rec_ptr += next_off
            if rec_ptr < 0 or rec_ptr >= PAGE_SIZE:
                break
        except Exception:
            break

    return records


def extract_table_data(ibd_path, table_def):
    """Extract all records from an .ibd file. Returns list of row dicts."""
    with open(ibd_path, "rb") as f:
        file_data = f.read()

    num_pages = len(file_data) // PAGE_SIZE
    all_records = []

    for page_num in range(num_pages):
        page_offset = page_num * PAGE_SIZE
        page_data = file_data[page_offset : page_offset + PAGE_SIZE]

        page_type = struct.unpack(">H", page_data[PAGE_TYPE_OFFSET : PAGE_TYPE_OFFSET + 2])[0]
        if page_type != FIL_PAGE_INDEX:
            continue

        page_level = struct.unpack(">H", page_data[PAGE_LEVEL_OFFSET : PAGE_LEVEL_OFFSET + 2])[0]
        if page_level != 0:
            continue

        n_recs = struct.unpack(">H", page_data[PAGE_N_RECS_OFFSET : PAGE_N_RECS_OFFSET + 2])[0]
        if n_recs == 0:
            continue

        try:
            records = _parse_leaf_page(page_data, table_def)
            all_records.extend(records)
        except Exception as e:
            print(f"  WARNING: Error on page {page_num}: {e}", file=sys.stderr)

    return all_records


# ===========================================================================
# SQL generation — produce INSERT statements from extracted data
# ===========================================================================

NUMERIC_TYPES = {"int", "bigint", "smallint", "tinyint", "float", "double", "decimal", "mediumint"}


def _sql_escape(value):
    """Escape a string value for SQL."""
    return value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r").replace("\0", "")


def format_sql_value(value, col):
    """Format a single value for an INSERT statement."""
    if value is None:
        if col["nullable"]:
            return "NULL"
        return "0" if col["type"] in NUMERIC_TYPES else "''"

    if col["type"] in NUMERIC_TYPES:
        try:
            if col["type"] in ("float", "double", "decimal"):
                return str(float(value))
            return str(int(value))
        except (ValueError, TypeError):
            return "0"

    return f"'{_sql_escape(str(value))}'"


def generate_inserts(table_name, table_def, records, batch_size=500):
    """Generate INSERT statements for a table's records."""
    if not records:
        return ""

    col_names = [c["name"] for c in table_def["columns"]]
    cols_sql = ", ".join(f"`{name}`" for name in col_names)

    lines = []
    for i in range(0, len(records), batch_size):
        batch = records[i : i + batch_size]
        lines.append(f"INSERT INTO `{table_name}` ({cols_sql}) VALUES")

        value_rows = []
        for rec in batch:
            vals = []
            for col in table_def["columns"]:
                vals.append(format_sql_value(rec.get(col["name"]), col))
            value_rows.append("(" + ", ".join(vals) + ")")

        lines.append(",\n".join(value_rows) + ";")
        lines.append("")

    return "\n".join(lines)


# ===========================================================================
# Main CLI
# ===========================================================================

def recover(data_dir, database_name=None, output_file=None):
    """Run the full recovery pipeline on a data directory."""
    data_dir = Path(data_dir)

    if not data_dir.is_dir():
        print(f"Error: {data_dir} is not a directory", file=sys.stderr)
        sys.exit(1)

    frm_files = sorted(data_dir.glob("*.frm"))
    ibd_files = sorted(data_dir.glob("*.ibd"))

    if not frm_files:
        print(f"Error: No .frm files found in {data_dir}", file=sys.stderr)
        sys.exit(1)

    if database_name is None:
        database_name = data_dir.name.replace("@002d", "-")

    out = open(output_file, "w", encoding="utf-8") if output_file else sys.stdout

    # Header
    out.write(f"-- mysql-rescue: recovered from {data_dir}\n")
    out.write(f"-- Tables: {len(frm_files)}\n")
    out.write(f"--\n\n")
    out.write("SET NAMES utf8mb4;\n")
    out.write("SET FOREIGN_KEY_CHECKS = 0;\n\n")
    out.write(f"CREATE DATABASE IF NOT EXISTS `{database_name}` CHARACTER SET utf8mb4;\n")
    out.write(f"USE `{database_name}`;\n\n")

    # Phase 1: Parse all .frm files for schema
    print(f"Parsing {len(frm_files)} .frm files...", file=sys.stderr)
    schema_statements = {}
    for frm_file in frm_files:
        try:
            sql = parse_frm(str(frm_file))
            table_name = frm_file.stem
            schema_statements[table_name] = sql
            print(f"  {table_name}: OK", file=sys.stderr)
        except Exception as e:
            print(f"  {frm_file.name}: ERROR - {e}", file=sys.stderr)

    # Write schema
    for table_name in sorted(schema_statements):
        out.write(f"-- Table: {table_name}\n")
        out.write(f"DROP TABLE IF EXISTS `{table_name}`;\n")
        out.write(schema_statements[table_name] + "\n\n")

    # Phase 2: Parse schema SQL to get column metadata for .ibd extraction
    full_schema_sql = "\n".join(schema_statements.values())
    table_defs = parse_schema_sql(full_schema_sql)

    # Phase 3: Extract data from .ibd files
    total_records = 0
    ibd_map = {f.stem: f for f in ibd_files}

    for table_name in sorted(table_defs):
        table_def = table_defs[table_name]

        if not table_def["pk_columns"]:
            print(f"  {table_name}: skipped (no primary key)", file=sys.stderr)
            continue

        ibd_path = ibd_map.get(table_name)
        if ibd_path is None:
            print(f"  {table_name}: no .ibd file found", file=sys.stderr)
            continue

        print(f"  {table_name}: extracting data...", file=sys.stderr)
        try:
            records = extract_table_data(str(ibd_path), table_def)
            if records:
                insert_sql = generate_inserts(table_name, table_def, records)
                out.write(f"-- Data: {table_name} ({len(records)} rows)\n")
                out.write(insert_sql + "\n")
                total_records += len(records)
                print(f"  {table_name}: {len(records)} rows recovered", file=sys.stderr)
            else:
                print(f"  {table_name}: empty (0 rows)", file=sys.stderr)
        except Exception as e:
            print(f"  {table_name}: ERROR - {e}", file=sys.stderr)

    out.write("SET FOREIGN_KEY_CHECKS = 1;\n")

    if output_file:
        out.close()

    print(f"\nRecovery complete: {len(schema_statements)} tables, {total_records} rows", file=sys.stderr)
    if output_file:
        print(f"Output: {output_file}", file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(
        prog="mysql-rescue",
        description="Recover data from MySQL/MariaDB data directories without a running server.",
        epilog="Example: python recover.py /path/to/data/mydb -o recovered.sql",
    )
    parser.add_argument(
        "datadir",
        help="Path to the database data directory containing .frm and .ibd files",
    )
    parser.add_argument(
        "-o", "--output",
        help="Output SQL file path (default: stdout)",
    )
    parser.add_argument(
        "-n", "--name",
        help="Database name for the output SQL (default: derived from directory name)",
    )

    args = parser.parse_args()
    recover(args.datadir, database_name=args.name, output_file=args.output)


if __name__ == "__main__":
    main()
