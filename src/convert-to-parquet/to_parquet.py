"""Czyta CSV ze stdin, wykonuje SQL, zapisuje Parquet+ZSTD. Wolowy robotnik pipeline'u."""

import os
import pathlib
import sys

import duckdb

out_path, sql_path = sys.argv[1], sys.argv[2]
sql = pathlib.Path(sql_path).read_text()
con = duckdb.connect()
con.execute(f"SET memory_limit='{os.environ.get('DUCK_MEM', '5GB')}'")
con.execute(f"SET threads={os.environ.get('DUCK_THREADS', '4')}")
con.execute("SET preserve_insertion_order=false")
con.execute(f"SET temp_directory='{os.environ.get('MOVER_ROOT', '.')}/tmp'")
con.execute(f"COPY ({sql}) TO '{out_path}' (FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL 6)")
n = con.execute(f"SELECT count(*) FROM '{out_path}'").fetchone()[0]
print(n)
