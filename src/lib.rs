use std::sync::Arc;

use arrow::datatypes::{Field, Schema};
use arrow::ffi_stream::RecordBatchStreamReader;
use arrow::pyarrow::FromPyArrow;

use futures::TryStreamExt;
use pyo3::exceptions::{PyConnectionError, PyIOError, PyTypeError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyTuple};
use pyo3::BoundObject;
mod arrow_convert;
pub mod bulk_insert;
pub mod connect;
pub mod error;
use tiberius::{FromSql, QueryItem, ResultMetadata, Row, ToSql};
use tokio::net::TcpStream;

fn field_into_dict<'py>(py: Python<'py>, field: &Field) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    d.set_item("name", field.name().clone())?;
    d.set_item("arrow_type", field.data_type().to_string())?;
    Ok(d)
}

fn into_dict<'py>(py: Python<'py>, schema: Arc<Schema>) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    let fields = schema
        .fields
        .iter()
        .map(|f| field_into_dict(py, f))
        .collect::<PyResult<Vec<_>>>()?;
    d.set_item("fields", fields)?;

    let metadata = PyDict::new(py);
    for (key, value) in schema.metadata.iter() {
        metadata.set_item(key, value)?;
    }
    d.set_item("metadata", metadata)?;
    Ok(d)
}

fn column_to_py<'py>(
    py: Python<'py>,
    val: &tiberius::ColumnData<'static>,
) -> PyResult<Bound<'py, PyAny>> {
    fn conv<'py, T: IntoPyObject<'py>>(py: Python<'py>, v: T) -> PyResult<Bound<'py, PyAny>> {
        v.into_pyobject(py)
            .map(BoundObject::into_any)
            .map(BoundObject::into_bound)
            .map_err(Into::into)
    }
    use tiberius::time::time::{Date, PrimitiveDateTime, Time};
    match val {
        tiberius::ColumnData::U8(o) => conv(py, *o),
        tiberius::ColumnData::I16(o) => conv(py, *o),
        tiberius::ColumnData::I32(o) => conv(py, *o),
        tiberius::ColumnData::I64(o) => conv(py, *o),
        tiberius::ColumnData::F32(o) => conv(py, *o),
        tiberius::ColumnData::F64(o) => conv(py, *o),
        tiberius::ColumnData::Bit(o) => conv(py, *o),
        tiberius::ColumnData::String(o) => conv(py, o.as_ref().map(|x| x.to_string())),
        tiberius::ColumnData::Guid(o) => conv(py, o.map(|x| x.to_string())),
        tiberius::ColumnData::Binary(o) => conv(py, o.as_ref().map(|x| x.to_vec())),
        tiberius::ColumnData::Numeric(o) => conv(py, o.map(|x| x.to_string())),
        tiberius::ColumnData::Xml(o) => conv(py, o.as_ref().map(|x| x.to_string())),
        tiberius::ColumnData::DateTime(o) => conv(
            py,
            o.map(|_| {
                PrimitiveDateTime::from_sql(val)
                    .unwrap()
                    .unwrap()
                    .to_string()
            }),
        ),
        tiberius::ColumnData::SmallDateTime(o) => conv(
            py,
            o.map(|_| {
                PrimitiveDateTime::from_sql(val)
                    .unwrap()
                    .unwrap()
                    .to_string()
            }),
        ),
        tiberius::ColumnData::Time(o) => conv(
            py,
            o.map(|_| Time::from_sql(val).unwrap().unwrap().to_string()),
        ),
        tiberius::ColumnData::Date(o) => conv(
            py,
            o.map(|_| Date::from_sql(val).unwrap().unwrap().to_string()),
        ),
        tiberius::ColumnData::DateTime2(o) => conv(
            py,
            o.map(|_| {
                PrimitiveDateTime::from_sql(val)
                    .unwrap()
                    .unwrap()
                    .to_string()
            }),
        ),
        tiberius::ColumnData::DateTimeOffset(o) => conv(
            py,
            o.map(|_| {
                PrimitiveDateTime::from_sql(val)
                    .unwrap()
                    .unwrap()
                    .to_string()
            }),
        ),
    }
}

fn into_dict_result<'py>(
    py: Python<'py>,
    meta: Option<ResultMetadata>,
    rows: Vec<Row>,
) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    if let Some(meta) = meta {
        let fields = meta
            .columns()
            .iter()
            .map(|f| {
                let d = PyDict::new(py);
                d.set_item("name", f.name())?;
                d.set_item("column_type", format!("{0:?}", f.column_type()))?;
                Ok(d)
            })
            .collect::<PyResult<Vec<_>>>()?;
        d.set_item("columns", fields)?;
    }
    let py_rows = rows
        .iter()
        .map(|row| {
            let cells = row
                .cells()
                .map(|(_c, val)| column_to_py(py, val))
                .collect::<PyResult<Vec<_>>>()?;
            PyTuple::new(py, cells)
        })
        .collect::<PyResult<Vec<_>>>()?;
    d.set_item("rows", PyList::new(py, py_rows)?)?;
    Ok(d)
}

async fn insert_arrow_stream_to_sql_rs(
    connection_string: String,
    table_name: String,
    column_names: Vec<String>,
    url: String,
    user: String,
    password: String,
    aad_token: Option<String>,
) -> Result<Arc<Schema>, PyErr> {
    let db_client = connect::connect_sql(&connection_string, aad_token).await;
    if let Err(er) = db_client {
        return Err(PyErr::new::<PyConnectionError, _>(format!(
            "Error connecting: {er}"
        )));
    }
    let mut db_client = db_client.unwrap();
    let bres = bulk_insert::bulk_insert(
        &mut db_client,
        &table_name,
        &column_names
            .iter()
            .map(|x| x.as_str())
            .collect::<Vec<&str>>(),
        &url,
        &user,
        &password,
    )
    .await;
    if let Err(er) = bres {
        return Err(PyErr::new::<PyIOError, _>(format!(
            "Error connecting: {er}"
        )));
    }
    Ok(bres.unwrap())
}

#[pyfunction]
#[pyo3(signature = (connection_string, table_name, column_names, url, user, password, aad_token=None))]
fn insert_arrow_stream_to_sql<'py>(
    py: Python<'py>,
    connection_string: String,
    table_name: String,
    column_names: Vec<String>,
    url: String,
    user: String,
    password: String,
    aad_token: Option<String>,
) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let res = insert_arrow_stream_to_sql_rs(
            connection_string,
            table_name,
            column_names,
            url,
            user,
            password,
            aad_token,
        )
        .await?;
        Python::attach(|py| Ok(into_dict(py, res)?.unbind()))
    })
}

/// Opaque type to transport connection to an MsSqlConnection over language boundry
#[pyclass]
pub struct MsSqlConnection(
    Arc<tokio::sync::Mutex<tiberius::Client<tokio_util::compat::Compat<TcpStream>>>>,
);

#[pyfunction]
#[pyo3(signature = (connection_string, aad_token=None))]
fn connect_sql<'py>(
    py: Python<'py>,
    connection_string: String,
    aad_token: Option<String>,
) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let res = connect::connect_sql(&connection_string, aad_token).await;

        match res {
            Ok(re) => Python::attach(|py| {
                Py::new(py, MsSqlConnection(Arc::new(tokio::sync::Mutex::new(re))))
            }),
            Err(er) => Err(PyErr::new::<PyConnectionError, _>(format!(
                "Error connecting: {er}"
            ))),
        }
    })
}

struct ValueWrap(Box<dyn ToSql + Send + Sync>);

impl ToSql for ValueWrap {
    fn to_sql(&self) -> tiberius::ColumnData<'_> {
        self.0.to_sql()
    }
}

fn to_exec_args(args: Vec<Bound<'_, PyAny>>) -> Result<Vec<ValueWrap>, PyErr> {
    let mut res: Vec<ValueWrap> = Vec::new();
    for x in args.iter() {
        res.push(ValueWrap(if x.is_none() {
            Box::new(Option::<i64>::None)
        } else if let Ok(v) = x.extract::<bool>() {
            // bool must be checked before int: Python's bool is an int subclass
            Box::new(v)
        } else if let Ok(v) = x.extract::<i64>() {
            Box::new(v)
        } else if let Ok(v) = x.extract::<f64>() {
            Box::new(v)
        } else if let Ok(v) = x.extract::<String>() {
            Box::new(v)
        } else {
            return Err(PyErr::new::<PyTypeError, _>("Unsupported type"));
        }))
    }
    Ok(res)
}

#[pyfunction]
#[pyo3(signature = (conn, query, args))]
fn execute_sql<'py>(
    py: Python<'py>,
    conn: &MsSqlConnection,
    query: String,
    args: Vec<Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let nr_args = args.len();
    let tds_args = to_exec_args(args)?;

    let mutex = conn.0.clone();
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let res = if nr_args > 0 {
            mutex
                .lock()
                .await
                .execute(
                    query,
                    tds_args
                        .iter()
                        .map(|x| x as &dyn ToSql)
                        .collect::<Vec<&dyn ToSql>>()
                        .as_slice(),
                )
                .await
                .map(|x| x.rows_affected().to_owned())
        } else {
            let mut conn = mutex.lock().await;
            let res = conn.simple_query(query).await;
            match res {
                Ok(mut stream) => {
                    let mut row_count: u64 = 0;
                    while let Some(item) = stream.try_next().await.map_err(|er| {
                        PyErr::new::<PyIOError, _>(format!("Error executing: {er}"))
                    })? {
                        if let QueryItem::Row(_) = item {
                            row_count += 1;
                        }
                    }
                    Ok(vec![row_count])
                }
                Err(a) => Err(a),
            }
        };

        match res {
            Ok(re) => Ok(re),
            Err(er) => Err(PyErr::new::<PyIOError, _>(format!("Error executing: {er}"))),
        }
    })
}

#[pyfunction]
#[pyo3(signature = (conn, query, args))]
fn execute_sql_with_result<'py>(
    py: Python<'py>,
    conn: &MsSqlConnection,
    query: String,
    args: Vec<Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let tds_args = to_exec_args(args)?;

    let mutex = conn.0.clone();
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let mut conn = mutex.lock().await;
        let res = conn
            .query(
                query,
                tds_args
                    .iter()
                    .map(|x| x as &dyn ToSql)
                    .collect::<Vec<&dyn ToSql>>()
                    .as_slice(),
            )
            .await;

        match res {
            Ok(mut stream) => {
                let mut meta = None;
                let mut rows = vec![];
                while let Some(item) = stream
                    .try_next()
                    .await
                    .map_err(|er| PyErr::new::<PyIOError, _>(format!("Error executing: {er}")))?
                {
                    match item {
                        // our first item is the column data always
                        QueryItem::Metadata(m) if m.result_index() == 0 => {
                            meta = Some(m);
                            // the first result column info can be handled here
                        }
                        // ... and from there on from 0..N rows
                        QueryItem::Row(row) if row.result_index() == 0 => rows.push(row),
                        // the second result set returns first another metadata item
                        QueryItem::Metadata(_meta) => {
                            break;
                        }
                        // ...and, again, we get rows from the second resultset
                        QueryItem::Row(_row) => {
                            break;
                        }
                    }
                }
                Python::attach(|py| Ok(into_dict_result(py, meta, rows)?.unbind()))
            }
            Err(er) => Err(PyErr::new::<PyIOError, _>(format!("Error executing: {er}"))),
        }
    })
}

#[pyfunction]
#[pyo3(signature = (connection_string, record_batch_reader, table_name, column_names, aad_token=None))]
fn insert_arrow_reader_to_sql<'py>(
    py: Python<'py>,
    connection_string: String,
    record_batch_reader: &Bound<'py, PyAny>,
    table_name: String,
    column_names: Vec<String>,
    aad_token: Option<String>,
) -> PyResult<Bound<'py, PyAny>> {
    let mut reader = RecordBatchStreamReader::from_pyarrow_bound(record_batch_reader)?;

    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let mut db_client = connect::connect_sql(&connection_string, aad_token).await?;
        let bres = bulk_insert::bulk_insert_reader(
            &mut db_client,
            &table_name,
            &column_names
                .iter()
                .map(|x| x.as_str())
                .collect::<Vec<&str>>(),
            &mut reader,
        )
        .await?;

        Python::attach(|py| Ok(into_dict(py, bres)?.unbind()))
    })
}

/// A Python module implemented in Rust.
#[pymodule]
fn _lowlevel(m: &Bound<'_, PyModule>) -> PyResult<()> {
    pyo3_log::init();
    m.add_function(wrap_pyfunction!(insert_arrow_stream_to_sql, m)?)?;
    m.add_function(wrap_pyfunction!(connect_sql, m)?)?;
    m.add_function(wrap_pyfunction!(execute_sql, m)?)?;
    m.add_function(wrap_pyfunction!(execute_sql_with_result, m)?)?;
    m.add_function(wrap_pyfunction!(insert_arrow_reader_to_sql, m)?)?;

    Ok(())
}
