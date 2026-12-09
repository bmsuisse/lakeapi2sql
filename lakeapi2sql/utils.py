import inspect


_INTEGRATED_SECURITY_KEYS = ("integrated security", "integratedsecurity")


def _normalize_windows_auth(connection_string: str) -> str:
    """ODBC drivers (and mssql-python) spell Windows authentication `Trusted_Connection=yes`, while tiberius only
    knows `Integrated Security`. Translate the former so one connection string works for both."""
    if "trusted_connection" not in connection_string.casefold():
        return connection_string
    parts: list[str] = []
    integrated = False
    has_integrated_key = False
    for part in connection_string.split(";"):
        key, sep, value = part.partition("=")
        key = key.strip().casefold()
        if sep and key == "trusted_connection":
            integrated = integrated or value.strip().casefold() in ("yes", "true", "sspi")
            continue
        if sep and key in _INTEGRATED_SECURITY_KEYS:
            has_integrated_key = True
        if part.strip():
            parts.append(part)
    if integrated and not has_integrated_key:
        parts.append("Integrated Security=true")
    return ";".join(parts)


async def prepare_connection_string(connection_string: str, aad_token: str | None) -> tuple[str, str | None]:
    connection_string = _normalize_windows_auth(connection_string)
    if "authentication" in connection_string.lower():
        parts = [(kv[0 : kv.index("=")], kv[kv.index("=") + 1 :]) for kv in connection_string.split(";")]
        auth_part = next((p for p in parts if p[0].casefold() == "Authentication".casefold()))
        parts.remove(auth_part)
        credential = None
        auth_method = auth_part[1].lower()
        if auth_method in ["ActiveDirectoryDefault".lower()]:
            from azure.identity.aio import DefaultAzureCredential

            credential = DefaultAzureCredential()
        elif auth_method in ["ActiveDirectoryMSI".lower(), "ActiveDirectoryManagedIdentity".lower()]:
            from azure.identity.aio import ManagedIdentityCredential

            client_part = next((p for p in parts if p[0].lower() in ["user", "msiclientid"]), None)
            if client_part:
                parts.remove(client_part)
            credential = ManagedIdentityCredential(client_id=client_part[1] if client_part else None)
        elif auth_method == "ActiveDirectoryInteractive".lower():
            from azure.identity import InteractiveBrowserCredential

            credential = InteractiveBrowserCredential()
        elif auth_method == "SqlPassword":  # that's kind of an no-op
            return ";".join((p[0] + "=" + p[1] for p in parts)), None
        if credential is not None:
            from azure.core.credentials import AccessToken

            res = credential.get_token("https://database.windows.net/.default")
            token: AccessToken = await res if inspect.isawaitable(res) else res
            aad_token = token.token
            return ";".join((p[0] + "=" + p[1] for p in parts)), aad_token
    return connection_string, aad_token
