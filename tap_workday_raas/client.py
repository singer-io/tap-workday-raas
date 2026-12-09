import base64
import json
import socket
import time
import jwt
import requests
from requests.adapters import HTTPAdapter
import ijson.backends.yajl2_c as ijson
import ijson as ijson_core
import singer

from tap_workday_raas.exceptions import WorkdayRaasAuthenticationError

LOGGER = singer.get_logger()

_AUTH_FAILURE_CODES = (401, 403)
_EXPIRY_BUFFER_SECS = 60  # refresh proactively 60 s before actual expiry
# A read timeout can interrupt a valid report while Workday is still
# generating it, forcing each retry to repeat the same work.
_REPORT_TIMEOUT_SECS = (30, None)
# Workday sends nothing until the whole report is built. Keepalive probes stop
# a load balancer or NAT on the path from dropping the silent connection (AWS
# drops flows idle for 350 s without notice), and fail a dead connection after
# 60 + 5 x 30 s instead of waiting forever.
_KEEPALIVE_IDLE_SECS = 60
_KEEPALIVE_INTERVAL_SECS = 30
_KEEPALIVE_PROBES = 5


class _WorkdayTokenAuthClientBase:
    """Shared OAuth 2.0 access-token lifecycle for grant types that exchange
    grant credentials for a Bearer access token: caching, proactive refresh
    60 s before expiry, and a single retry on HTTP 401/403.

    Subclasses provide the grant-specific pieces by implementing
    ``_default_token_endpoint()`` (derive the endpoint from config),
    ``_token_request_kwargs()`` (the ``requests.post`` kwargs for the grant),
    and optionally ``_unauthorized_message()`` / ``_on_token_response()``.
    """

    _GRANT_LABEL = "OAuth"

    def __init__(self, config, config_path=None):
        self.config = config
        self._config_path = config_path
        self._token_endpoint = config.get("token_endpoint") or self._default_token_endpoint(config)
        self._access_token = None
        self._expires_at = 0.0

    def _default_token_endpoint(self, config):
        raise NotImplementedError

    def _token_request_kwargs(self):
        raise NotImplementedError

    def _unauthorized_message(self):
        return "{} token request rejected (HTTP 401).".format(self._GRANT_LABEL)

    def _on_token_response(self, token_data):
        """Hook for grant-specific handling of a successful token response."""

    def __enter__(self):
        self._refresh_access_token()
        return self

    def __exit__(self, exception_type, exception_value, traceback):
        pass  # no persistent session to close

    def _refresh_access_token(self) -> None:
        """Exchange the grant-specific credentials for a new access token."""
        LOGGER.info("Requesting %s access token.", self._GRANT_LABEL)
        try:
            resp = requests.post(self._token_endpoint, timeout=30, **self._token_request_kwargs())
        except requests.RequestException as exc:
            raise WorkdayRaasAuthenticationError(
                "{} token request failed (network error): {}".format(self._GRANT_LABEL, exc)
            ) from exc

        if not resp.ok:
            try:
                error_data = resp.json()
                error_detail = (
                    error_data.get("error_description")
                    or error_data.get("error")
                )
            except ValueError:
                error_detail = None
            message = "{} token request failed (HTTP {})".format(self._GRANT_LABEL, resp.status_code)
            if resp.status_code == 401:
                message = self._unauthorized_message()
            if error_detail:
                message += ": {}".format(error_detail)
            raise WorkdayRaasAuthenticationError(message)

        try:
            token_data = resp.json()
        except ValueError as exc:
            raise WorkdayRaasAuthenticationError(
                "Token endpoint returned a non-JSON response during {} exchange.".format(
                    self._GRANT_LABEL
                )
            ) from exc
        new_token = token_data.get("access_token")
        if not new_token:
            raise WorkdayRaasAuthenticationError(
                "Token endpoint response is missing the 'access_token' field."
            )
        expires_in = int(token_data.get("expires_in", 3600))
        self._access_token = new_token
        self._expires_at = time.monotonic() + expires_in
        self._on_token_response(token_data)

        LOGGER.info("%s access token obtained.", self._GRANT_LABEL)

    def get_access_token(self) -> str:
        """Return a valid access token, refreshing proactively when near expiry."""
        if (
            self._access_token
            and time.monotonic() < self._expires_at - _EXPIRY_BUFFER_SECS
        ):
            return self._access_token
        self._refresh_access_token()
        return self._access_token

    def _auth_headers(self):
        return {"Authorization": "Bearer {}".format(self.get_access_token())}

    def get(self, url, **kwargs):
        """Make an authenticated GET request, retrying once on 401/403."""
        resp = requests.get(url, headers=self._auth_headers(), **kwargs)
        if resp.status_code in _AUTH_FAILURE_CODES:
            resp.close()
            LOGGER.info(
                "Access token rejected (HTTP %s). Attempting token refresh.",
                resp.status_code,
            )
            self._refresh_access_token()
            resp = requests.get(url, headers=self._auth_headers(), **kwargs)
        return resp


class WorkdayOAuthClient(_WorkdayTokenAuthClientBase):
    """Manages OAuth 2.0 token lifecycle for Workday RaaS requests using the
    ``authorization_code`` grant (refresh_token exchange).

      - Token endpoint is derived from ``hostname`` + ``tenant`` when
        ``token_endpoint`` is not explicitly provided.
      - Refresh uses HTTP Basic auth for ``client_id``/``client_secret``.
      - Workday rotating refresh tokens are persisted back to the config
        file so the next tap process uses the updated token.
      - Use as a context manager: token is always refreshed on ``__enter__``.
      - ``get_access_token()`` proactively refreshes 60 s before expiry.
    """

    _GRANT_LABEL = "OAuth"

    def __init__(self, config, config_path=None):
        self._client_id = config["client_id"]
        self._client_secret = config["client_secret"]
        self._refresh_token = config["refresh_token"]
        super().__init__(config, config_path)

    def _default_token_endpoint(self, config):
        return "https://{}/ccx/oauth2/{}/token".format(config["hostname"], config["tenant"])

    def _token_request_kwargs(self):
        return {
            "auth": (self._client_id, self._client_secret),
            "data": {
                "grant_type": "refresh_token",
                "refresh_token": self._refresh_token,
            },
        }

    def _unauthorized_message(self):
        return (
            "OAuth token request rejected (HTTP 401): "
            "verify client_id, client_secret, and refresh_token in the tap config."
        )

    def _on_token_response(self, token_data):
        # Workday rotates refresh tokens: persist the new one immediately so the
        # next tap process reads the valid token from the config file.
        new_refresh_token = token_data.get("refresh_token")
        if new_refresh_token:
            self._refresh_token = new_refresh_token
            self.config["refresh_token"] = new_refresh_token
            self._write_config(token_data)

    def _write_config(self, token) -> None:
        """Write the rotated refresh_token (and access_token) back to the config file.
        """
        if not self._config_path:
            LOGGER.debug("No config_path set; skipping refresh token persistence to disk")
            return
        try:
            with open(self._config_path, encoding="utf-8") as fh:
                config = json.load(fh)
            config["refresh_token"] = token["refresh_token"]
            config["access_token"] = token.get("access_token", "")
            with open(self._config_path, "w", encoding="utf-8") as fh:
                json.dump(config, fh, indent=2)
            LOGGER.debug("Persisted rotated refresh token to %s", self._config_path)
        except OSError as exc:
            LOGGER.warning("Failed to persist rotated refresh token: %s", exc)


class WorkdayJWTBearerClient(_WorkdayTokenAuthClientBase):
    """Manages OAuth 2.0 token lifecycle for Workday RaaS requests using the
    JWT Bearer Token grant (RFC 7523).

      - Intended for Workday Integration System User (ISU) setups where the
        public key half of ``private_key`` has been registered in Workday -
        no refresh token or interactive authorization step is required.
      - Token endpoint is derived from ``jwt_hostname`` + ``jwt_tenant`` when
        ``token_endpoint`` is not explicitly provided (same convention as
        ``WorkdayOAuthClient``).
      - A new short-lived JWT assertion is signed (RS256) with
        ``private_key`` for every token request. The assertion audience is
        the fixed value ``"wd"`` per Workday's JWT Bearer spec (not the
        token endpoint URL).
      - Use as a context manager: token is always fetched on ``__enter__``.
      - ``get_access_token()`` proactively refreshes 60 s before expiry.
    """

    _GRANT_LABEL = "JWT Bearer"
    _DEFAULT_ASSERTION_TTL_SECS = 300
    _ASSERTION_AUDIENCE = "wd"

    def __init__(self, config, config_path=None):
        self._client_id = config["jwt_client_id"]
        self._private_key = config["private_key"]
        self._isu = config["isu"]
        self._assertion_ttl_secs = int(
            config.get("jwt_assertion_ttl_secs", self._DEFAULT_ASSERTION_TTL_SECS)
        )
        super().__init__(config, config_path)

    def _default_token_endpoint(self, config):
        return "https://{}/ccx/oauth2/{}/token".format(config["jwt_hostname"], config["jwt_tenant"])

    def _build_assertion(self) -> str:
        """Build and sign a short-lived JWT bearer assertion (RS256)."""
        payload = {
            "iss": self._client_id,
            "sub": self._isu,
            "aud": self._ASSERTION_AUDIENCE,
            "exp": int(time.time()) + self._assertion_ttl_secs,
        }
        try:
            return jwt.encode(payload, self._private_key, algorithm="RS256")
        except (ValueError, TypeError, jwt.exceptions.InvalidKeyError) as exc:
            raise WorkdayRaasAuthenticationError(
                "Failed to sign JWT bearer assertion: {}".format(exc)
            ) from exc

    def _token_request_kwargs(self):
        return {
            "data": {
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": self._build_assertion(),
            },
        }

    def _unauthorized_message(self):
        return (
            "JWT Bearer token request rejected (HTTP 401): verify "
            "client_id and private_key, and that the corresponding "
            "public key is registered on the Workday API client/ISU."
        )


class WorkdayBasicAuthClient:
    """Authenticates Workday RaaS requests using HTTP Basic auth (username + password).

    Used for existing connections configured before OAuth support was added.
    Implements the same interface as WorkdayOAuthClient so both can be used
    interchangeably by stream_report, download_xsd, and discover_streams.
    """

    def __init__(self, config):
        self.config = config
        self._username = config["username"]
        self._password = config["password"]

    def __enter__(self):
        return self

    def __exit__(self, exception_type, exception_value, traceback):
        pass

    def _auth_headers(self):
        credentials = base64.b64encode(
            "{}:{}".format(self._username, self._password).encode()
        ).decode()
        return {"Authorization": "Basic {}".format(credentials)}

    def _refresh_access_token(self) -> None:
        """No-op: basic auth credentials are static and do not require refresh."""
        pass

    def get(self, url, **kwargs):
        """Make an authenticated GET request."""
        return requests.get(url, headers=self._auth_headers(), **kwargs)


_OAUTH_REQUIRED_KEYS = ("hostname", "tenant", "client_id", "client_secret", "refresh_token")
_BASIC_REQUIRED_KEYS = ("username", "password")
_JWT_BEARER_REQUIRED_KEYS = ("jwt_hostname", "jwt_tenant", "jwt_client_id", "private_key", "isu")


def create_auth_client(config, config_path=None):
    """Return the appropriate auth client for the config's auth_method.

    Supported auth modes:
    - auth_method == "authorization_code": OAuth2 using
      hostname/tenant/client_id/client_secret/refresh_token.
    - auth_method == "basic_auth": Basic Auth for backward
      compatibility, requires username/password.
    - auth_method == "jwt_bearer": OAuth2 JWT Bearer Token grant using
      jwt_hostname/jwt_tenant/jwt_client_id/private_key/isu.

    For legacy configs with no auth_method, choose based on complete key set:
    OAuth2 (full OAuth keys) or Basic Auth (username/password). jwt_bearer
    must be selected explicitly via auth_method, since it has no distinct
    legacy key set to infer from.
    """
    auth_method = config.get("auth_method")

    if auth_method == "basic_auth":
        missing = [k for k in _BASIC_REQUIRED_KEYS if not config.get(k)]
        if missing:
            raise WorkdayRaasAuthenticationError(
                "auth_method is 'basic_auth' but config is missing "
                "required basic auth keys: {}.".format(missing)
            )
        return WorkdayBasicAuthClient(config)

    if auth_method == "authorization_code":
        missing = [k for k in _OAUTH_REQUIRED_KEYS if not config.get(k)]
        if missing:
            raise WorkdayRaasAuthenticationError(
                "auth_method is 'authorization_code' but config is missing "
                "required OAuth keys: {}.".format(missing)
            )
        return WorkdayOAuthClient(config, config_path)

    if auth_method == "jwt_bearer":
        missing = [k for k in _JWT_BEARER_REQUIRED_KEYS if not config.get(k)]
        if missing:
            raise WorkdayRaasAuthenticationError(
                "auth_method is 'jwt_bearer' but config is missing "
                "required JWT Bearer keys: {}.".format(missing)
            )
        return WorkdayJWTBearerClient(config, config_path)

    has_oauth = all(config.get(k) for k in _OAUTH_REQUIRED_KEYS)
    has_basic = all(config.get(k) for k in _BASIC_REQUIRED_KEYS)

    if has_oauth:
        return WorkdayOAuthClient(config, config_path)
    if has_basic:
        return WorkdayBasicAuthClient(config)

    missing_oauth = [k for k in _OAUTH_REQUIRED_KEYS if not config.get(k)]
    missing_basic = [k for k in _BASIC_REQUIRED_KEYS if not config.get(k)]
    raise WorkdayRaasAuthenticationError(
        "Config must provide a supported auth mode: OAuth2 "
        "(auth_method='authorization_code' + OAuth keys), JWT Bearer "
        "(auth_method='jwt_bearer' + jwt_hostname/jwt_tenant/jwt_client_id/private_key/isu), "
        "or Basic Auth (auth_method='basic_auth' + username/password). "
        "Missing OAuth keys: {}. Missing basic auth keys: {}.".format(
            missing_oauth, missing_basic
        )
    )


def _keepalive_socket_options():
    # TCP_KEEPIDLE is named TCP_KEEPALIVE on macOS
    idle_option = getattr(socket, "TCP_KEEPIDLE", None) or socket.TCP_KEEPALIVE
    return [
        # socket_options replaces urllib3's default TCP_NODELAY, so it is kept here
        (socket.IPPROTO_TCP, socket.TCP_NODELAY, 1),
        (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),
        (socket.IPPROTO_TCP, idle_option, _KEEPALIVE_IDLE_SECS),
        (socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, _KEEPALIVE_INTERVAL_SECS),
        (socket.IPPROTO_TCP, socket.TCP_KEEPCNT, _KEEPALIVE_PROBES),
    ]


class _KeepAliveAdapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        kwargs["socket_options"] = _keepalive_socket_options()
        super().init_poolmanager(*args, **kwargs)


def _keepalive_session():
    session = requests.Session()
    for prefix in ("https://", "http://"):
        session.mount(prefix, _KeepAliveAdapter())
    return session


def stream_report(report_url, auth_client):
    # Force the format query param to be set to format=json

    # Split query params off
    url_breakdown = report_url.split("?")

    # Gather all params that are not format
    if len(url_breakdown) == 1:
        params = []
    else:
        params = [x for x in url_breakdown[1].split("&") if not x.startswith("format=")]

    # Add the format param
    params.append("format=json")
    param_string = "&".join(params)

    # Put the url back together
    corrected_url = url_breakdown[0] + "?" + param_string

    # Open authenticated streaming request.  Authentication is checked before
    # any response body is consumed so that we can safely retry with a
    # refreshed token without risking a partially-consumed stream.
    def _open_stream():
        # As in requests.get, closing the session leaves the streamed response open.
        with _keepalive_session() as session:
            return session.get(
                corrected_url,
                headers=auth_client._auth_headers(),
                stream=True,
                timeout=_REPORT_TIMEOUT_SECS,
            )

    resp = _open_stream()
    if resp.status_code in _AUTH_FAILURE_CODES:
        resp.close()
        LOGGER.info(
            "Access token rejected during report request (HTTP %s). "
            "Attempting token refresh.",
            resp.status_code,
        )
        auth_client._refresh_access_token()
        resp = _open_stream()

    with resp:
        if not resp.ok:
            # Force-read the error response body before raise_for_status() closes
            # the connection, so e.response.text is accessible to callers.
            _ = resp.content
        resp.raise_for_status()

        # Set up our search key
        report_entry_key = b"Report_Entry"
        search_prefix = report_entry_key.decode("utf-8") + ".item"

        # NB This creates a "push" style interface with the ijson iterable
        # parser This sendable_list will be populated with intermediate
        # values by the items_coro() when send() is called. The
        # sendable_list must then be purged of values before it can be
        # used again. We have an explicit check for whether we find the
        # 'Report_Entry' key because if we do not find it the parser
        # yields 0 records instead of failing and this allows us to know
        # if the schema is changed
        records = ijson_core.sendable_list()
        coro = ijson.items_coro(records, search_prefix)

        # Track key presence using an ijson event parser so we are not
        # vulnerable to the key name being split across chunk boundaries
        # (raw byte scanning of small chunks could miss it).
        key_events = ijson_core.sendable_list()
        key_coro = ijson.parse_coro(key_events)
        found_report_entry = False
        response_is_json_object = False

        for chunk in resp.iter_content(chunk_size=512):
            coro.send(chunk)
            key_coro.send(chunk)

            # Scan parser events returned so far for the keys we care about
            for prefix, event, _value in key_events:
                if prefix == "" and event == "start_map":
                    response_is_json_object = True
                elif prefix == "" and event == "map_key" and _value == report_entry_key.decode("utf-8"):
                    found_report_entry = True
            del key_events[:]

            for rec in records:
                yield rec
            del records[:]

        if not found_report_entry:
            if response_is_json_object:
                # The response is valid JSON but does not contain the
                # Report_Entry key.  This is the standard Workday zero-row
                # response – log a warning and continue.
                LOGGER.warning(
                    "Did not see '%s' key in response. "
                    "Report returned 0 rows (empty result set).",
                    report_entry_key.decode("utf-8"),
                )
            else:
                # Unexpected payload – the response is not even a JSON
                # object.  This likely indicates an API error.
                raise Exception(
                    "Did not see '{}' key in response. "
                    "Report does not conform to expected schema, failing."
                    .format(report_entry_key.decode("utf-8"))
                )

        coro.close()
        key_coro.close()


def download_xsd(report_url, auth_client):
    if "?" in report_url:
        xsds_url = report_url.split("?")[0] + "?xsds"
    else:
        xsds_url = report_url + "?xsds"
    response = auth_client.get(xsds_url)
    response.raise_for_status()

    return response.text
