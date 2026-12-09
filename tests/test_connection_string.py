import pytest

from lakeapi2sql.utils import _normalize_windows_auth, prepare_connection_string


@pytest.mark.parametrize(
    "conn_str, expected",
    [
        ("Server=x;Database=y", "Server=x;Database=y"),
        ("Server=x;Trusted_Connection=yes;Encrypt=no", "Server=x;Encrypt=no;Integrated Security=true"),
        ("Server=x;trusted_connection=True", "Server=x;Integrated Security=true"),
        ("Server=x;Trusted_Connection=SSPI;", "Server=x;Integrated Security=true"),
        ("Server=x;Trusted_Connection=no;UID=a;PWD=b", "Server=x;UID=a;PWD=b"),
        (
            "Server=x;Integrated Security=True;Trusted_Connection=yes",
            "Server=x;Integrated Security=True",
        ),
        ("Server=x;IntegratedSecurity=true;Trusted_Connection=yes", "Server=x;IntegratedSecurity=true"),
    ],
)
def test_normalize_windows_auth(conn_str: str, expected: str):
    assert _normalize_windows_auth(conn_str) == expected


@pytest.mark.asyncio
async def test_prepare_connection_string_translates_trusted_connection():
    conn_str, token = await prepare_connection_string("Server=x;Trusted_Connection=yes", None)
    assert conn_str == "Server=x;Integrated Security=true"
    assert token is None
