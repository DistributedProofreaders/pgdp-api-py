# pgdp-api

##### `pgdp-api` is a lightweight Python library wrapping the Distributed Proofreaders [REST-based web API](https://github.com/DistributedProofreaders/dproofreaders/blob/master/api/USERS_GUIDE.md).

The API allows access to most of the PGDP functionality, including querying project metadata and proofing data, round queues, site statistics, and more.

PGDP has a [user guide](https://github.com/DistributedProofreaders/dproofreaders/blob/master/api/USERS_GUIDE.md) for the API, as well as an [OpenAPI specification](https://github.com/DistributedProofreaders/dproofreaders/blob/master/api/dp-openapi.yaml) which can be viewed with tools such as [OpenAPI Viewer](https://www.openapiviewer.com/) or [Swagger](https://editor.swagger.io/).

API access is controlled by an API key associated with a PGDP user account. As described [on the PGDP wiki](https://www.pgdp.net/wiki/DP_API), to get a API, contact the [general manager](https://www.pgdp.net/wiki/DP_Official_Documentation:General/Administrative_Roles_at_DP#General_Manager).

## Tabel of Contents

- [Installation](#installation)
- [Getting started](#getting-started)

## Installation

`pgdp_api` requires an install of Python 3.11 or greater.

The easiest way to install `pgdp-api` is with `pip`

To install the latest development version, you can clone the repository from GitHub using Git:
```bash
git clone https://github.com/DistributedProofreaders/pgdp-api-py.git
cd pgdp-api-py
pip install .
```

You can also install it directly from GitHub with:
```bash
pip install git+https://github.com/DistributedProofreaders/pgdp-api-py.git
```

It can also be specified as a script dependency using `uv`, eg
```bash
uv run --with pgdp_api@https://github.com/DistributedProofreaders/pgdp-api-py.git python3
```

## Getting started

The PGDP API is accessed through an instance of the class `pgdp_api.client.PGDP`. This can be configured through constructor arguments or environment variables.
The environment variables are
- `PGDP_API_DIR`: this is the directory where the SQLite cache and lock file are stored
- `PGDP_API_LOG`: the log file for PGDP HTTP accesses
- `PGDP_API_USER_AGENT`: the user agent string used for PGDP HTTP accesses
- `PGDP_API_API_BASE`: the base URL for PGDP accesses, for the main PGDP site, this is `https://www.pgdp.net`
- `PGDP_API_API_KEY`: the alphanumeric API key to authenticate API access
- `PGDP_API_REQUEST_TIMEOUT`: request timeout in seconds
- `PGDP_API_SERVER_TZ`: Use `America/New_York` for the production PGDP server. This is used to convert timestamps in the JSON responses into datetime objects.

To verify all the necessary configuration is present, instantiate a session object. This will fail if anything is missing.
```python
import pgdp_api

pgdp = pgdp_api.client.PGDP()
```

If this succeeds, make a simple API request to verify you have the correct URL and API keys:
```python
pprint(pgdp.stats_site()[0])

{
    "active_users_1_day": 360,
    "active_users_30_day": 1228,
    "active_users_7_day": 674,
    "registered_users": 191101,
    "server_time": "2026-12-03T17:46:34-05:00",
}
```

## Examples

#### Get counts from a project state query:
```python
pgdp.count({"in_smoothreading": "true"}, max_age=300)
62
```

#### Show how many pages have been proofed today in each round:
```python
round_stats = pgdp.stats_site_rounds(max_age=300)[0]
pprint({k: v["today_actual"] for k, v in round_stats.items()})
{"P1": 799, "P2": 661, "P3": 983, "F1": 1014, "F2": 1068}
```

#### Find the most common language by project waiting for release in the F1 English queue:
```python
from collections import Counter

pprint(qid := pgdp.get_queue_id(None, "F1 Non-English"))
1

queue_projs = pgdp.queue_projects(qid)[0]
pprint(Counter(" & ".join(p["languages"]) for p in queue_projs).most_common(5))
[
    ("Esperanto", 6),
    ("Scots & English", 2),
    ("German", 2),
    ("Latin", 1),
    ("Latin & English", 1),
]
```

