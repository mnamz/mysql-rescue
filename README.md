# mysql-rescue

Recover data from MySQL/MariaDB data directories **without a running server**.

Reads `.frm` files (table schema) and `.ibd` files (InnoDB row data) directly from disk and outputs a complete `.sql` file ready for import.

## When to use this

Your MySQL/MariaDB server won't start, but the data directory is still intact. You have the raw `data/` folder with `.frm` and `.ibd` files and need to get your data back as SQL.

No server, no passwords, no dependencies beyond Python 3.

## Supported formats

- MariaDB 10.x / MySQL 5.x `.frm` binary format
- InnoDB `DYNAMIC` / `COMPACT` row format
- 16 KB page size, file-per-table tablespaces
- utf8mb4, utf8, latin1, binary charsets
- Column types: int, bigint, smallint, tinyint, float, double, decimal, varchar, text, blob, date, datetime, timestamp, enum, set

## Usage

```
python3 recover.py /path/to/data/database_name -o recovered.sql
```

### Arguments

| Argument | Description |
|----------|-------------|
| `datadir` | Path to directory containing `.frm` and `.ibd` files |
| `-o`, `--output` | Output SQL file (default: stdout) |
| `-n`, `--name` | Database name in output SQL (default: derived from directory name) |

### Examples

```bash
# Recover to a file
python3 recover.py /var/lib/mysql/myapp -o myapp_recovered.sql

# Pipe to stdout
python3 recover.py /var/lib/mysql/myapp > recovered.sql

# Specify database name
python3 recover.py /var/lib/mysql/myapp -n my_database -o output.sql
```

### Import the recovered SQL

```bash
mysql -u root -p < recovered.sql
```

## How it works

1. **Schema recovery** -- Parses binary `.frm` files to reconstruct `CREATE TABLE` statements, including column types, indexes, primary keys, and engine info.

2. **Data extraction** -- Reads `.ibd` tablespace files page by page, locates InnoDB B-tree leaf pages, and decodes each row using the recovered schema. Handles InnoDB's internal encoding: high-bit-flipped signed integers, packed dates, variable-length field headers, null bitmaps, and the clustered index record format.

3. **SQL output** -- Generates a single `.sql` file with `CREATE TABLE` statements and batched `INSERT` statements, ready for direct import.

## Limitations

- Requires file-per-table tablespaces (`.ibd` files). Shared tablespace (`ibdata1`-only) is not supported.
- Tables without a primary key are skipped (InnoDB uses the PK for its clustered index).
- Overflow/external pages (for very large text/blob values) are not followed -- these appear as `[OVERFLOW]`.
- Only 16 KB page size is supported.
- `DECIMAL` type extraction is limited.

## License

MIT
