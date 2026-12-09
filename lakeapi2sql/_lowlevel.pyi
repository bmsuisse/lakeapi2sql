from typing import Any

import pyarrow as pa

class MsSqlConnection: ...

async def connect_sql(connection_string: str, aad_token: str | None = None) -> MsSqlConnection: ...
async def execute_sql(conn: MsSqlConnection, query: str, args: list[Any]) -> list[int]: ...
async def execute_sql_with_result(conn: MsSqlConnection, query: str, args: list[Any]) -> Any: ...
async def insert_arrow_reader_to_sql(
    connection_string: str,
    record_batch_reader: pa.RecordBatchReader,
    table_name: str,
    column_names: list[str],
    aad_token: str | None = None,
) -> Any: ...
async def insert_arrow_stream_to_sql(
    connection_string: str,
    table_name: str,
    column_names: list[str],
    url: str,
    user: str,
    password: str,
    aad_token: str | None = None,
) -> Any: ...
