"""PGDP API exceptions."""


class PGDPError(Exception):
    """Base exception."""


class PGDPCacheError(PGDPError):
    """An exception when accessing the cache."""


class PGDPRemoteError(PGDPError):
    """An exception when accessing the PGDP server."""
