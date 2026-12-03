"""Client library for accessing the PGDP REST API.

Provides a cached HTTP client for querying projects, queues, site stats,
documents, and related PGDP resources. Responses are fetched via the API,
rate-limited according to server headers, optionally cached in an on-disk
SQLite database, and returned as decoded Python objects.

The module is intended for command-line reporting tools and small WSGI apps
that operate on PGDP project and queue data.
"""

__all__ = ["PGDP"]

import fcntl
import gzip
import json
import logging
import os
import re
import sqlite3
import sys
import time
import zlib
from collections.abc import Iterable, Iterator, Mapping
from datetime import datetime
from io import BytesIO
from pathlib import Path
from typing import ClassVar, Literal, TypeVar
from urllib.error import URLError
from urllib.parse import quote_plus
from urllib.request import HTTPError, Request, urlopen
from zoneinfo import ZoneInfo

from .exceptions import PGDPCacheError, PGDPRemoteError

T = TypeVar("T")
WithTimestamp = tuple[T, int]

QueryTerms = Mapping[str, str | list[str]]
ReturnFields = Iterable[str]


class PGDP:
    """A PGDP client session.

    This holds all the configuration parameters for accessing the PGDP
    server and opens a connection to a local SQLite cache DB.

    These can be configured per-client using constructor args, or
    by process-wide environment variables, and some parameters (db_dir and
    log_file) have reasonable defaults.
    """

    def __init__(
        self,
        client_name: str,
        enable_cache: bool = True,
        enable_log: bool = True,
        db_dir: str | None = None,
        log_file: str | None = None,
        user_agent: str | None = None,
        api_base: str | None = None,
        api_key: str | None = None,
        request_timeout: float | None = None,
        server_tz: str | None = None,
    ) -> None:
        """Initialize a Client session to communicate with the PGDP server.

        Configures caching, logging, and API connection parameters.
        Configuration is searched for in order in 3 places: constructor
        argument, then environment variable, then default value.

        Args:
            client_name: Name for the logger (e.g., 'pgdp_api.search').
            enable_cache: Use SQLite cache for API responses. Defaults to True.
            enable_log: Enable logging to file or stdout. Defaults to True.
            db_dir: Directory to store cache.sqlite and lockfile. Resolves ~.
                    Defaults to $PGDP_API_DIR or $XDG_DATA_HOME/pgdp_api.
            log_file: File to write logs to. If None, logs to stdout.
                    Defaults to $PGDP_API_LOG.
            user_agent: User-Agent header for HTTP requests.
                        Required for API courtesy.
                    Defaults to $PGDP_API_USER_AGENT.
            api_base: Base URL for PGDP API (e.g., https://www.pgdp.net).
                    Defaults to $PGDP_API_API_BASE.
            api_key: API key for PGDP auth. Defaults to $PGDP_API_API_KEY.
            request_timeout: Timeout for HTTP requests in seconds.
                    Defaults to $PGDP_API_REQUEST_TIMEOUT or 30 seconds.
            server_tz: Timezone for the PGDP server (e.g., 'America/New_York').
                    Used for decoding timestamps in API responses.
                    Defaults to $PGDP_API_SERVER_TZ.

        Raises:
            ValueError: If a required config is not provided as argument,
                    environment variable, or default.

        """
        # Dir used to store the shared sqlite3 cache & lockfile
        # Default to an XDG standard dir
        db_dir = self._choose_config(
            db_dir,
            "PGDP_API_DIR",
            os.environ.get("XDG_DATA_HOME", "~/.local/share/pgdp_api"),
        )
        self.db_dir = Path(db_dir).expanduser()
        self.db_dir.mkdir(parents=True, exist_ok=True)

        if not enable_cache:
            self.db = None
        else:
            self.db = sqlite3.connect(self.db_dir / "cache.sqlite", timeout=60.0)
            self.db.execute("""
                CREATE TABLE IF NOT EXISTS `pagecache` (
                    url TEXT NOT NULL PRIMARY KEY,
                    data BLOB,
                    headers BLOB,
                    timestamp INTEGER NOT NULL,
                    expireafter INTEGER NOT NULL
                )""")
            self.db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS url_i ON pagecache(url);"
            )
            self.db.commit()

        handler: logging.Handler
        if not enable_log:
            handler = logging.NullHandler()
        else:
            # File used for logging. Default to stdout
            if log_file is None:
                log_file = os.environ.get("PGDP_API_LOG")
            if log_file is not None:
                handler = logging.FileHandler(Path(log_file).expanduser())
            else:
                handler = logging.StreamHandler(sys.stdout)

            formatter = logging.Formatter(
                "%(process)d %(asctime)s %(name)s %(levelname)s %(message)s"
            )
            handler.setFormatter(formatter)

        self.logger = logging.getLogger(client_name)
        self.logger.addHandler(handler)
        self.logger.propagate = False
        self.logger.setLevel(level=logging.INFO)

        self.user_agent = self._choose_config(user_agent, "PGDP_API_USER_AGENT")
        self.api_base = self._choose_config(api_base, "PGDP_API_API_BASE")
        self.api_key = self._choose_config(api_key, "PGDP_API_API_KEY")
        rt_str = str(request_timeout) if request_timeout is not None else None
        self.request_timeout = float(
            self._choose_config(rt_str, "PGDP_API_REQUEST_TIMEOUT", "30")
        )
        self.server_tz = ZoneInfo(self._choose_config(server_tz, "PGDP_API_SERVER_TZ"))

    @staticmethod
    def _choose_config(
        arg: str | None, var_name: str, default: str | None = None
    ) -> str:
        """Find a configuration by name.

        A configuration is searched for as follows:
        1. A constructor arg, if it is set, OR
        2. an environment variable if it is set, OR
        3. a default value, OR
        4. raise a ValueError exception and refuse to continue.
        NB this function helps typecheckers see that the
        config is always a str
        """
        if arg is not None:
            return arg
        if (val := os.environ.get(var_name, default)) is not None:
            return val
        raise ValueError(f"{var_name} not set!")

    def _server_now(self) -> datetime:
        """Return the current time in the PGDP server's timezone."""
        return datetime.now(tz=self.server_tz)

    def _synthesize_proj_fields(self, proj: dict) -> None:
        """Add computed fields to a project dictionary for convenience.

        Currently synthesizes:
        - 'days': Fractional days since the last state change (computed from
                last_state_change_time).

        Args:
            proj: Project dict from the API. Modified in-place.

        """
        if (t := proj.get("last_state_change_time")) is not None:
            t = self._parse_atom_date(t)
            proj["last_state_change_time"] = t
            delta = self._server_now() - t
            proj["days"] = delta.days + delta.seconds / 86400

    @staticmethod
    def _parse_atom_date(t: str) -> datetime:
        """Return a parsed RFC 3339 atom date string (ISO 8601 with timezone)."""
        return datetime.strptime(t, "%Y-%m-%dT%H:%M:%S%z")

    pid_re = re.compile("^projectID[0-9a-f]{13}$", re.UNICODE)

    validrounds: ClassVar[list[str]] = ["P1", "P2", "P3", "F1", "F2"]

    def _degzip(self, data: bytes, headers) -> bytes:  # noqa: ANN001
        """Return decompressed gzip data if the response has Content-Encoding: gzip."""
        if headers.get("content-encoding") == "gzip":
            data = gzip.GzipFile(fileobj=BytesIO(data)).read()
        return data

    LOGGED_HEADERS = (
        "x-rate-limit-limit",
        "x-rate-limit-remaining",
        "x-rate-limit-reset",
        "x-results-total",
        "cache-control",
    )
    KEPT_HEADERS = (
        "x-results-total",
        "link",
        "cache-control",
    )

    def _fetch_gzipped_from_url(self, url: str) -> tuple[bytes, dict[str, str]]:
        """Fetch the specified URL, requesting gzip-encoding.

        Transparently decompress the response data if appropriate.

        Returns the data and the response headers.

        Raises:
            PGDPRemoteError on HTTP failure.

        """
        try:
            self.logger.info(f"Getting data from {url}")
            req_headers = {
                "Accept-encoding": "gzip",
                "User-Agent": self.user_agent,
                "X-API-KEY": self.api_key,
                "accept": "application/json",
            }

            req = Request(url, headers=req_headers)
            with urlopen(req, timeout=self.request_timeout) as response:
                data = response.read()
                headers = {
                    k.lower(): v
                    for (k, v) in response.headers.items()
                    if k.lower() in self.KEPT_HEADERS
                }
                self._rate_limit(response.headers)
                logged_headers = ", ".join(
                    f"{k}: {v}"
                    for k, v in response.headers.items()
                    if k.lower() in self.LOGGED_HEADERS
                )

                self.logger.info(f"Response headers {logged_headers}")
                data = self._degzip(data, response.headers)
                return data, headers
        except HTTPError as e:
            # PGDP's API returns a JSON error message. Try to decode it.
            try:
                err_body = self._degzip(e.read(), e.headers)
                e.msg = f"{e.reason} {json.loads(err_body)}"
            except json.JSONDecodeError:
                pass
            self.logger.error(f"Failed to get data from {url} ({e})")
            raise PGDPRemoteError(f"{e.code} {e.msg}") from e
        except URLError as e:
            raise PGDPRemoteError(e.reason) from e

    def _rate_limit(self, headers) -> None:  # noqa: ANN001
        """Sleep if necessary to stay within the PGDP API rate limit.

        Reads X-Rate-Limit-Remaining and X-Rate-Limit-Reset response headers.

        Args:
            headers: HTTP response headers.

        """
        # Make these counts at least 1 to avoid divide-by-zero
        remaining_reqs = max(1, int(headers.get("X-Rate-Limit-Remaining")))
        secs_to_reset = max(1, int(headers.get("X-Rate-Limit-Reset")))

        # The simplest way to 'spend' our quota is just to sleep for
        # secs_to_reset/remaining_reqs after every request. This is
        # the most uniform if we assume a steady rate of requests, but
        # introduces annoying and arguably unnecessary delays for bursty
        # workloads, especially towards the end of a reset window.
        # That said, we do want to put an upper bound on the delay, and
        # somewhat arbitrarily, I'd like this to be ~1 sec.
        # To do this, If we have >= 1.0 req/sec of quota left, don't sleep,
        # else, sleep for secs/remaining. This should average ~1 sec
        # delay towards the end of the window.
        # So, for example, if we have a quota of 2500 requests
        # left, and 900 seconds to use it, allow us to make 1600 back-to-back
        # requests, followed by 900 requests with a ~1 sec delay.

        if remaining_reqs / secs_to_reset < 1.0:
            s = secs_to_reset / remaining_reqs
            self.logger.info(
                f"Sleeping for {s:.2f}s to avoid exceeding rate limit ({remaining_reqs} reqs remaining, {secs_to_reset}s to reset)"
            )
            time.sleep(s)

    def _fetch_cached_url(self, url: str, max_age: int = -1) -> tuple[bytes, dict, int]:
        """Get a resource from the sqlite pagecache if available and fresh.

        Otherwise retrieve it from the specified URL, write it to the
        cache, and wait so we don't hammer the web server.
        `max_age` == 0 causes a refetch to always occur.
        `max_age` == -1 always uses the cache if available.
        Return (payload, headers, timestamp) tuple.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        now = int(time.time())
        if self.db is None:
            # Caching is disabled. Just fetch directly
            data, headers = self._fetch_gzipped_from_url(url)
            return data, headers, now

        params: tuple
        if max_age == -1:
            # Don't care how old it is
            timeclause = ""
            expireafter = "-1"
            params = (url,)
        else:
            # max_age seconds ago
            timeclause = " AND timestamp >= ?"
            expireafter = f"{now + max_age}"
            params = (url, now - max_age)

        try:
            c = self.db.cursor()
            c.execute(
                f"SELECT data, headers, timestamp FROM pagecache WHERE url=? {timeclause}",
                params,
            )
            row = c.fetchone()

            if row is not None:
                # The URL was cached and it's not stale. Return it!
                data, headers, timestamp = row
                data = zlib.decompress(data)
                headers = json.loads(zlib.decompress(headers))
                return data, headers, timestamp

            # If the URL isn't cached or the data is stale, try to get it via
            # HTTP. However it's possible one process already holding the lock
            # might try to get the same URL we are, so once we acquired the
            # lock, check if again if the data has been inserted into the
            # cache while we were waiting for the lock.

            # Lock
            lock = os.open(self.db_dir / "lockfile", os.O_CREAT)
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                # Check again, and fetch & insert if still stale/not present.
                c.execute(
                    f"SELECT data, headers, timestamp FROM pagecache WHERE url=? {timeclause}",
                    params,
                )
                row = c.fetchone()

                if row is not None:
                    # Found in cache the second time we checked
                    data, headers, timestamp = row
                    data = zlib.decompress(data)
                    headers = json.loads(zlib.decompress(headers))
                    return data, headers, timestamp

                # Not in cache => fetch & insert
                data, headers = self._fetch_gzipped_from_url(url)
                timestamp = now

                # If we have a Cache-Control header, see if it recommends
                # a long max-age, and if so override the caller's max_age
                # (Do this instead of blindly using the CC max-age, because
                # for most endpoints, PGDP returns max-age=10)
                cc_header = headers.get("cache-control", "")
                no_cache, cc_max_age = self._find_cache_max_age(cc_header)
                if cc_max_age is not None and max_age > -1 and cc_max_age > max_age:
                    expireafter = f"{now + cc_max_age}"

                if not no_cache:
                    data_blob = sqlite3.Binary(zlib.compress(data, level=3))
                    headers_json = json.dumps(headers).encode("utf8")
                    headers_blob = sqlite3.Binary(zlib.compress(headers_json, level=3))
                    c.execute(
                        "INSERT OR REPLACE INTO pagecache VALUES (?,?,?,?,?)",
                        (url, data_blob, headers_blob, timestamp, expireafter),
                    )
                    self.db.commit()
            finally:
                # Unlock -- use finally to release the lock if there's an
                # exception eg due to a HTTP error, or a sqlite issue
                fcntl.flock(lock, fcntl.LOCK_UN)
                os.close(lock)

            # Return the data we got via HTTP
            return data, headers, timestamp
        except sqlite3.OperationalError as e:
            raise PGDPCacheError(e.args) from e

    def clean_expired_cache(self) -> None:
        """Delete all expired cache entries.

        An entry is expired when `expireafer` (from the max_age arg in
        _fetch_cached_url) is older than now.
        """
        if not self.db:
            return
        now = int(time.time())
        c = self.db.cursor()
        c.execute(
            """DELETE FROM pagecache WHERE expireafter>-1 AND expireafter < ?""", (now,)
        )
        self.db.commit()
        c.execute("""VACUUM""")
        self.db.commit()

    def trim_cache(self, max_age: int = -1) -> None:
        """Delete all cache entries older than max_age seconds.

        Args:
            max_age: Age in seconds. Entries with timestamp older than
                 now - max_age are deleted.

        """
        if not self.db:
            return
        now = int(time.time())
        c = self.db.cursor()
        c.execute("""DELETE FROM pagecache WHERE timestamp < ?""", (now - max_age,))
        self.db.commit()
        c.execute("""VACUUM""")
        self.db.commit()

    def purge_project_from_cache(self, pid: str) -> None:
        """Delete all cached URLs for a given project ID."""
        if not self.pid_re.match(pid):
            raise ValueError(f"Invalid project ID '{pid}'")
        if not self.db:
            return
        c = self.db.cursor()
        c.execute("""DELETE FROM pagecache WHERE url LIKE ?""", (f"%{pid}%",))

    @staticmethod
    def _php_encode_query_fields(query: QueryTerms, fields: ReturnFields) -> str:
        """Encode query terms and field list as PHP-style URL query parameters.

        List values are formatted as repeated key[] params (e.g. state[]=P1&state[]=P2).

        Args:
            query: Mapping of field names to string or list-of-string values.
            fields: Return field names to request via field[]= params.

        Returns:
            URL query string (without leading '?').

        Raises:
            ValueError: If a query value is neither str nor list.

        """
        params: list[str] = [f"field[]={f}" for f in fields]
        for k, v in query.items():
            if type(v) is list:
                params.extend(f"{quote_plus(f'{k}[]')}={quote_plus(w)}" for w in v)
            elif type(v) is str:
                params.append(f"{quote_plus(k)}={quote_plus(v)}")
            else:
                raise ValueError(f"Invalid term {v!r}")
        return "&".join(params)

    @staticmethod
    def _find_link_url(link_header: str, param: str) -> str | None:
        """Minimally parse a HTTP response Link header.

        As defined by https://httpwg.org/specs/rfc8288.html#header
        Return the first URL with the specified param.
        If no matching param is found, return None.
        """
        for part in link_header.split(","):
            part = part.strip()
            if not part.startswith("<"):
                continue
            url_end = part.find(">")
            url = part[1:url_end]
            for p in part[url_end + 1 :].split(";"):
                if param == p.strip():
                    return url
        return None

    @staticmethod
    def _find_cache_max_age(cc_header: str) -> tuple[bool, int | None]:
        """Do a minimal parse of a HTTP response Cache-Control header.

        As defined in https://httpwg.org/specs/rfc9111.html
        Return an integer max-age only if max-age is defined and there
        are no directives saying not to cache.
        """
        parts = [p.strip() for p in cc_header.split(",") if p.strip()]
        no_cache, max_age = False, None
        for p in parts:
            if "=" in p:
                k, v = p.split("=", 1)
                k = k.strip().lower()
                v = v.strip().strip('"')
                if k == "max-age":
                    max_age = int(v)
            else:
                k = p.lower()
                if k in ["no-cache", "no-store", "must-revalidate"]:
                    no_cache = True
        return no_cache, max_age

    # Convenience wrappers for project search endpoint
    # ================================================

    def search(
        self, query: QueryTerms, fields: ReturnFields | None = None, max_age: int = 0
    ) -> Iterator[dict]:
        """Search for projects matching query, yielding one project dict at a time.

        Fetches results on demand in paginated batches of 100.

        Args:
            query: Search terms as field→value or field→[values] mapping.
            fields: API fields to include in each result. Defaults to a standard set.
            max_age: Cache max age in seconds. 0 forces a fresh fetch.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if fields is None:
            fields = (
                "projectid",
                "title",
                "author",
                "languages",
                "genre",
                "project_manager",
                "pages_available",
                "pages_total",
                "last_state_change_time",
                "state",
            )
        params = self._php_encode_query_fields(query, fields)
        page, per_page = 1, 100
        while True:
            query_url = f"{self.api_base}/api/v1/projects?per_page={per_page}&page={page}&{params}"
            data, _headers, _ = self._fetch_cached_url(query_url, max_age)
            info = json.loads(data)
            for proj in info:
                self._synthesize_proj_fields(proj)
                yield proj
            if len(info) < per_page:
                break
            page += 1
            # query_url = self._find_link_url(headers['link'], 'rel="next"'

    def count(self, query: QueryTerms, max_age: int = 0) -> int:
        """Efficiently count the number of projects that match a search query.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        # Make the repsonse as small as possible by only returning one field,
        # setting pagination to 1 project, and reading the X-Results-Total
        # header from the response.
        fields = ("pages_total",)
        params = self._php_encode_query_fields(query, fields)
        query_url = f"{self.api_base}/api/v1/projects?per_page=1&page=1&{params}"
        headers = self._fetch_cached_url(query_url, max_age)[1]
        return int(headers["x-results-total"])

    def project_info(
        self, pids: list[str], fields: ReturnFields, max_age: int = 0
    ) -> Iterator[dict]:
        """Fetch project info for a list of project IDs.

        Returns a list of dictionaries, one per project.

        The pids list may be large, so the query in performed in batches to
        avoid pagination and the client repeatedly passing partly consumed
        lists of pids in the query for each page.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        per_page = 100
        batches = [pids[i : i + per_page] for i in range(0, len(pids), per_page)]
        for batch in batches:
            yield from self.search({"projectid": batch}, fields, max_age)

    # Direct callers to API endpoints
    # ===============================

    def round_queues(
        self,
        round_id: str | None,
        show: Literal["enabled", "populated", "all"] = "all",
        query: QueryTerms | None = None,
        fields: ReturnFields | None = None,
        max_age: int = -1,
    ) -> WithTimestamp[list[dict]]:
        """Fetch all the queues in a  given round.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if round_id not in self.validrounds and round_id is not None:
            raise ValueError(f"Invalid round ID '{round_id}'")
        if query is None:
            query: dict[str, str] = {}
        if fields is None:
            fields: list[str] = []
        query_params = self._php_encode_query_fields(query, fields)
        params = []
        if round_id:
            params.append(f"roundid={round_id}")
        params.append(f"show={show}")
        if query_params:
            params.append(query_params)
        query_url = f"{self.api_base}/api/v1/queues?" + "&".join(params)
        data, _, ts = self._fetch_cached_url(query_url, max_age)
        queues = json.loads(data)
        return queues, ts

    def queue(self, id: int, max_age: int = -1) -> WithTimestamp[list[dict]]:
        """Fetch all the projects in a given queue.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        query_url = f"{self.api_base}/api/v1/queues/{id}"
        data, _, ts = self._fetch_cached_url(query_url, max_age)
        projs = json.loads(data)
        return projs, ts

    def queue_projects(self, id: int, max_age: int = -1) -> WithTimestamp[list[dict]]:
        """Fetch all the projects in a given queue.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        query_url = f"{self.api_base}/api/v1/queues/{id}/projects"
        data, _, ts = self._fetch_cached_url(query_url, max_age)
        projs = json.loads(data)
        for proj in projs:
            self._synthesize_proj_fields(proj)
        return projs, ts

    def queue_stats(self, id: int, max_age: int = -1) -> WithTimestamp[list[dict]]:
        """Fetch the queue release stats for a given queue.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        query_url = f"{self.api_base}/api/v1/queues/{id}/stats"
        data, _, ts = self._fetch_cached_url(query_url, max_age)
        stats = json.loads(data)
        return stats, ts

    # Projects on PGDP have have a named representation of each of the states
    # a project can be in, which is stored in the DB and used in the API.
    # To this we add an 'order', assuming that P2 comes before F1, F2 before
    # PPV etc. Note that technically a project can be moved back into an
    # earlier round by site admins, so it could go from, eg F1 to P2. This
    # will show up in the projec transition table, see `project_transitions`.
    proj_states: ClassVar[dict[str, int]] = {
        state: order
        for order, state in enumerate(
            ["project_new"]
            + [
                f"{round}.proj_{phase}"
                for round in ["P1", "P2", "P3", "F1", "F2"]
                for phase in ["bad", "unavail", "waiting", "avail", "done"]
            ]
            + [
                "proj_post_first_unavailable",
                "proj_post_first_available",
                "proj_post_first_checked_out",
                "proj_post_second_available",
                "proj_post_second_checked_out",
                "proj_post_complete",
                "proj_submit_pgposted",
                "project_delete",
            ]
        )
    }

    def project(
        self,
        pid: str,
        max_age: int = -1,
        fields: list[str] | None = None,
        expected_state: str | None = None,
    ) -> WithTimestamp[dict]:
        """Get project info from the API and return the information as a dict.

        Since project info can sometimes change dramatically between rounds (eg
        between creation & P1, the page count can change), if expected_state is
        set then compare that with the cached info we get. If the cached info
        is out of date, fetch the info from scratch.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if expected_state and expected_state not in self.proj_states:
            raise ValueError(f"Invalid state '{expected_state}'")

        # Return cached pre-parsed info if it's available and up to date
        if fields:
            query = "?" + "&".join(f"field[]={f}" for f in fields)
        else:
            query = ""

        if not self.pid_re.match(pid):
            raise ValueError(f"Invalid project ID '{pid}'")

        url = f"{self.api_base}/api/v1/projects/{pid}{query}"
        data, _, ts = self._fetch_cached_url(url, max_age)
        proj = json.loads(data)
        self._synthesize_proj_fields(proj)
        if expected_state and expected_state != proj.get("state", None):
            # Force refetch
            return self.project(pid, max_age=0, expected_state=None)
        return proj, ts

    def project_transitions(
        self, pid: str, max_age: int = -1
    ) -> WithTimestamp[list[dict]]:
        """Get a list of transition events for a project.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if not self.pid_re.match(pid):
            raise ValueError(f"Invalid project ID '{pid}'")
        url = f"{self.api_base}/api/v1/projects/{pid}/transitions"
        data, _, ts = self._fetch_cached_url(url, max_age)
        transitions = json.loads(data)
        for t in transitions:
            if (ts := t.get("timestamp")) is not None:
                t["timestamp"] = self._parse_atom_date(ts)
        return transitions, ts

    def project_pages(self, pid: str, max_age: int = -1) -> WithTimestamp[list[dict]]:
        """Get a list of pages, image names, URLs, and sizes.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if not self.pid_re.match(pid):
            raise ValueError(f"Invalid project ID '{pid}'")
        url = f"{self.api_base}/api/v1/projects/{pid}/pages"
        data, _, ts = self._fetch_cached_url(url, max_age)
        pages = json.loads(data)
        return pages, ts

    def project_pagedetails(
        self, pid: str, page_round_ids: list[str] | None = None, max_age: int = -1
    ) -> WithTimestamp[list[dict]]:
        """Get a list of per-round editing details for each project page.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if not self.pid_re.match(pid):
            raise ValueError(f"Invalid project ID '{pid}'")
        params = self._php_encode_query_fields(
            {"pageroundid": page_round_ids or []}, []
        )
        if params:
            params = f"&{params}"
        url = f"{self.api_base}/api/v1/projects/{pid}/pagedetails{params}"
        data, _, ts = self._fetch_cached_url(url, max_age)
        details = json.loads(data)
        for p in details:
            for pr in p["pagerounds"]:
                if (lm := pr.get("last_modified")) is not None:
                    pr["last_modified"] = self._parse_atom_date(lm)
        return details, ts

    def project_charsuites(self, max_age: int = -1) -> WithTimestamp[list[dict]]:
        """List the avaliable charsuites for project editing.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/projects/charsuites"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def project_imagesources(self, max_age: int = -1) -> WithTimestamp[list[dict]]:
        """List the avaliable image sources for the project info.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/projects/imagesources"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def project_specialdays(self, max_age: int = -1) -> WithTimestamp[list[dict]]:
        """List the special days for the project info.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/projects/specialdays"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def project_difficulties(self, max_age: int = -1) -> WithTimestamp[list[str]]:
        """List valid project difficulty levels.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/projects/difficulties"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def project_genres(self, max_age: int = -1) -> WithTimestamp[list[str]]:
        """List valid project genres.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/projects/genres"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def project_languages(self, max_age: int = -1) -> WithTimestamp[list[str]]:
        """List valid project languages.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/projects/languages"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def project_pagerounds(self, max_age: int = -1) -> WithTimestamp[list[str]]:
        """List valid project rounds.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/projects/pagerounds"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def project_states(self, max_age: int = -1) -> WithTimestamp[list[str]]:
        """List valid project states.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/projects/states"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def project_holdstates(self, max_age: int = -1) -> WithTimestamp[list[str]]:
        """List valid project holdstates.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/projects/holdstates"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def stats_site(self, max_age: int = -1) -> WithTimestamp[dict]:
        """Get the user count statistics for the site.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/stats/site"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def stats_site_rounds(self, max_age: int = -1) -> WithTimestamp[dict]:
        """Get the round statistics for the site.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/stats/site/rounds"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def stats_site_round(self, round_id: str, max_age: int = -1) -> WithTimestamp[dict]:
        """Get the statistics for one round on the site.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if round_id not in self.validrounds:
            raise ValueError(f"Invalid round ID '{round_id}'")
        url = f"{self.api_base}/api/v1/stats/site/rounds/{round_id}"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def stats_user_rounds(
        self, username: str, max_age: int = -1
    ) -> WithTimestamp[dict]:
        """Get all round statistics for the specified user.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/stats/user/{username}/rounds"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def stats_user_round(
        self, username: str, round_id: str, max_age: int = -1
    ) -> WithTimestamp[dict]:
        """Get round statistics for the specified round and user.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if round_id not in self.validrounds:
            raise ValueError(f"Invalid round ID '{round_id}'")
        url = f"{self.api_base}/api/v1/stats/user/{username}/rounds/{round_id}"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def stats_site_project_stages(self, max_age: int = -1) -> WithTimestamp[dict]:
        """Get the project state statistics for the site.

        (This overlaps with stats_site_rounds.)

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/stats/site/projects/stages"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def stats_site_project_states(self, max_age: int = -1) -> WithTimestamp[dict]:
        """Count the projects in each state on the site.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/stats/site/projects/states"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def documents(self, max_age: int = -1) -> WithTimestamp[dict]:
        """List the documents on the website.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/documents"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def document(
        self, document: str, lang_code: str | None = None, max_age: int = -1
    ) -> WithTimestamp[dict]:
        """Return a link to the specified document on the website.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        params = ""
        if lang_code is not None:
            params = self._php_encode_query_fields({"language_code": lang_code}, [])
        if params:
            params = f"&{params}"
        url = f"{self.api_base}/api/v1/documents/{document}{params}"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    def dictionaries(self, max_age: int = -1) -> WithTimestamp[dict]:
        """List the installed dictionaries on the website.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        url = f"{self.api_base}/api/v1/dictionaries"
        data, _, ts = self._fetch_cached_url(url, max_age)
        return json.loads(data), ts

    # Convenience wrappers for API endpoints
    # ======================================

    def get_projects_in_round(
        self, round_id: str, fields: ReturnFields | None = None, max_age: int = -1
    ) -> Iterator[dict]:
        """Yield all projects currently available in the given round.

        Convenience wrapper around search() filtering by round_id.proj_avail state.

        Args:
            round_id: Round identifier (e.g., 'P1', 'F2').
            fields: API fields to include in results. Defaults to search() defaults.
            max_age: Cache max age in seconds.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if round_id not in self.validrounds:
            raise ValueError(f"Invalid round ID '{round_id}'")
        query = {"state": f"{round_id}.proj_avail"}
        return self.search(query, fields, max_age)

    def get_queue_id(
        self, round_id: str | None, name: str, max_age: int = -1
    ) -> int | None:
        """Find a queue's ID by (optional) round_id and exact name.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if round_id not in self.validrounds and round_id is not None:
            raise ValueError(f"Invalid round ID '{round_id}'")
        qs = self.round_queues(
            round_id, query={"name": name}, fields=["id", "name"], max_age=max_age
        )[0]
        # The server does partial searches, eg a search for the name "English"
        # matches both "EASY English" and "English". Find the exact match
        qs = [q for q in qs if q["name"] == name]
        return qs[0]["id"] if len(qs) == 1 else None

    def get_project_creation(self, pid: str, max_age: int = -1) -> datetime | None:
        """Find a project's (first) creation time in the transition table.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if not self.pid_re.match(pid):
            raise ValueError(f"Invalid project ID '{pid}'")
        for t in self.project_transitions(pid, max_age)[0]:
            if t["event_type"] == "creation":
                return t["timestamp"]
        return None

    def get_project_transition_to(
        self,
        pid: str,
        to_state: str,
        which: Literal["first", "last"] = "first",
        max_age: int = -1,
    ) -> datetime | None:
        """Find a project transition to/from a state in the transition table.

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if not self.pid_re.match(pid):
            raise ValueError(f"Invalid project ID '{pid}'")
        ts = None
        for t in self.project_transitions(pid, max_age)[0]:
            if t["event_type"] == "transition" and t["details"][1] == to_state:
                ts = t["timestamp"]
                if which == "first":
                    return ts
        # If not looking for first occurrence of the transtion,
        # return the last one if there was a match (or None if there wasn't)
        return ts

    def get_project_page_stats(
        self, pid: str, max_age: int = -1, expected_round: str | None = None
    ) -> tuple[int, int]:
        """Get the total byte count and number of pages for a project.

        Uses info from the page details API.

        Since page details is a large json object, we want to cache it
        aggressively and get as little data as possible.
        expected_round lets us fetch only the pagerounds info for the
        current round (for 'ROUND.page_saved' pages) and the previous round
        (for 'ROUND.page_avail' pages).

        Raises:
            PGDPCacheError on cache access failure.
            PGDPRemoteError on HTTP failure.

        """
        if not self.pid_re.match(pid):
            raise ValueError(f"Invalid project ID '{pid}'")

        if expected_round:
            idx = self.validrounds.index(expected_round)
            prev_round = ["OCR", *self.validrounds][idx]
            page_round_ids = [prev_round, expected_round]
        else:
            page_round_ids = None

        pds, _ts = self.project_pagedetails(pid, page_round_ids, max_age)
        page_count = len(pds)
        total_size = 0
        for page in pds:
            # Get the page size for the last completed round for this page.
            # If the page's state is page_saved, it's the last item in pagerounds,
            # else it's the penultimate item (page saved in the previous round)
            idx = -1 if page["state"].endswith("._page_saved") else -2
            total_size += page["pagerounds"][idx]["page_size"]

        return total_size, page_count
