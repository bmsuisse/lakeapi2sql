from typing import TYPE_CHECKING
import pytest

if TYPE_CHECKING:
    from .conftest import DB_Connection


@pytest.mark.asyncio
async def test_insert_simple(connection: "DB_Connection"):
    import pyarrow as pa
    from lakeapi2sql.bulk_insert import insert_record_batch_to_sql

    data = [pa.array([1, 2, 3, 4]), pa.array(["foo", "bar", "$ä,àE", None]), pa.array([True, None, False, True])]

    batch = pa.record_batch(data, names=["f0", "f1", "f2"])

    batchreader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
    async with connection.new_connection() as con:
        await con.execute_sql(
            "drop table if exists dbo.test1;create table dbo.test1(f0 bigint, f1 nvarchar(100), f2 bit)"
        )

    await insert_record_batch_to_sql(
        connection.conn_str,
        "dbo.test1",
        batchreader,
        ["f0", "f1", "f2"],
    )
    async with connection.new_connection() as con:
        res = await con.execute_sql_with_result("select * from dbo.test1")
        print(res["columns"])
        assert [c["name"] for c in res["columns"]] == ["f0", "f1", "f2"]
        assert res["rows"] == [(1, "foo", True), (2, "bar", None), (3, "$ä,àE", False), (4, None, True)]


@pytest.mark.asyncio
async def test_insert_special_column_names(connection: "DB_Connection"):
    import pyarrow as pa
    from lakeapi2sql.bulk_insert import insert_record_batch_to_sql

    names = ["User_-_iD", "with space", "br]acket", "ünï"]
    batch = pa.record_batch([pa.array([1, 2]), pa.array(["a", "b"]), pa.array([3, 4]), pa.array([5, 6])], names=names)
    async with connection.new_connection() as con:
        await con.execute_sql(
            "drop table if exists dbo.test_special;"
            "create table dbo.test_special([User_-_iD] bigint, [with space] nvarchar(10), [br]]acket] bigint, [ünï] bigint)"
        )
    res = await insert_record_batch_to_sql(
        connection.conn_str,
        "dbo.test_special",
        pa.RecordBatchReader.from_batches(batch.schema, [batch]),
        names,
    )
    assert [f["name"] for f in res["fields"]] == names
    async with connection.new_connection() as con:
        res = await con.execute_sql_with_result("select * from dbo.test_special order by 1")
        assert [c["name"] for c in res["columns"]] == names
        assert res["rows"] == [(1, "a", 3, 5), (2, "b", 4, 6)]


@pytest.mark.asyncio
async def test_insert_timestamps(connection: "DB_Connection"):
    import datetime as dt
    import pyarrow as pa
    from lakeapi2sql.bulk_insert import insert_record_batch_to_sql

    ts = dt.datetime(2024, 5, 3, 12, 30, 15, 123456)
    batch = pa.record_batch(
        [pa.array([ts, None], pa.timestamp("us")), pa.array([ts, None], pa.timestamp("us", tz="UTC"))],
        names=["plain", "with_tz"],
    )
    async with connection.new_connection() as con:
        await con.execute_sql(
            "drop table if exists dbo.test_ts;create table dbo.test_ts(plain datetime2, with_tz datetimeoffset)"
        )
    await insert_record_batch_to_sql(
        connection.conn_str,
        "dbo.test_ts",
        pa.RecordBatchReader.from_batches(batch.schema, [batch]),
        ["plain", "with_tz"],
    )
    async with connection.new_connection() as con:
        res = await con.execute_sql_with_result("select convert(varchar(40), with_tz, 127) as tz, plain from dbo.test_ts")
        assert res["rows"][0][0].startswith("2024-05-03T12:30:15.123456")
        assert res["rows"][0][1].startswith("2024-05-03 12:30:15.123456")
        assert res["rows"][1] == (None, None)


@pytest.mark.asyncio
async def test_execute_sql_args(connection: "DB_Connection"):
    async with connection.new_connection() as con:
        await con.execute_sql("drop table if exists dbo.test_args;create table dbo.test_args(a bigint, b bit, c nvarchar(10), d float)")
        await con.execute_sql("insert into dbo.test_args values (@P1, @P2, @P3, @P4)", [1, True, "x", 1.5])
        await con.execute_sql("insert into dbo.test_args values (@P1, @P2, @P3, @P4)", [2, False, None, None])
        res = await con.execute_sql_with_result("select * from dbo.test_args where a >= @P1 order by a", [1])
        assert res["rows"] == [(1, True, "x", 1.5), (2, False, None, None)]
