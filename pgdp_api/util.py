"""PGDP API convenience functions."""

from .client import PGDP


def clean_expired_cache() -> None:
    """Delete all cache entries where the 'expiry date' is older than now.

    A convenience function to run from the command line with
    `python3 -c 'import pgdp_api; pgdp_api.clean_expired_cache()'`.
    """
    PGDP("clean_expired_cache").clean_expired_cache()


def trim_cache(max_age: int) -> None:
    """Delete all cache entries older than max_age seconds.

    A convenience function to run from the command line with
    `python3 -c 'import pgdp_api; pgdp_api.trim_cache(max_age=60)'`.
    """
    PGDP("trim_cache").trim_cache(max_age)


def purge_project_from_cache(pid: str) -> None:
    """Delete all cached URLs for a given project ID.

    A convenience function to run from the command line with
    `python3 -c 'import pgdp_api; pgdp_api.purge_project_from_cache("projectID3141592653589")'`.
    """
    PGDP("purge_project_from_cache").purge_project_from_cache(pid)
