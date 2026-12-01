<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query US Congress Members, Roll-Call Votes, Bills and Laws in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-us-congress/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-us-congress/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-us-congress/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-us-congress?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/us-congress/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-us-congress</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Every member of Congress since 1789, every House and Senate roll call, each member's vote,
DW-NOMINATE ideology scores, and the bills, laws, amendments, committees, nominations and
treaties on Congress.gov, all as SQL and all joined on **`bioguide_id`**.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/us-congress/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'us_congress' AS us_congress (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-us-congress@v0.2.0 vgi-us-congress-worker'
);

-- The most common outcomes of Senate roll calls in the 118th Congress
SELECT vote_result, count(*) AS votes
FROM us_congress.main.rollcalls(118, chamber := 'senate')
GROUP BY vote_result
ORDER BY votes DESC
LIMIT 5;

-- Senators who missed the most roll calls in the 118th Congress
SELECT bioguide_id, count(*) FILTER (WHERE vote = 'Not Voting') AS missed,
  count(*) AS votes
FROM us_congress.main.member_votes(118, chamber := 'senate')
GROUP BY bioguide_id
ORDER BY missed DESC
LIMIT 5;

-- Party medians on the first DW-NOMINATE dimension in the 118th House
SELECT party_name, round(median(nominate_dim1), 3) AS median_dim1
FROM us_congress.main.member_ideology(118, chamber := 'house')
GROUP BY party_name
ORDER BY median_dim1;
```

## API key

The member, Voteview and Senate relations need no key. The Congress.gov relations need a free
[api.data.gov key](https://api.congress.gov/sign-up/) in a DuckDB secret:

```sql
CREATE SECRET (TYPE us_congress, API_KEY 'your-api.data.gov-key');
SELECT bill_id, title, latest_action_text FROM us_congress.main.bills(congress := 119, bill_type := 'hr') LIMIT 10;
```

Without the secret those scans fail with a message naming `TYPE us_congress`; `DESCRIBE` and
`EXPLAIN` still work. The key is sent in the `X-Api-Key` header, never in a URL, a log line or a
scan cursor. api.data.gov allows 5,000 requests per hour per key; a list function makes one
request per 250 rows.

## Documentation

- **[Orchard: Query US Congress Members, Roll-Call Votes, Bills and Laws](https://query.farm/products/orchard/connectors/us-congress/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/us-congress/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make check        # ruff, mypy, pydoclint, pytest, SQL tests over stdio/launch/http, vgi-lint
make test-unit    # pytest only
make test-sql     # SQL tests through Haybarn (TRANSPORT=stdio|launch|http)
make lint-explain # metadata quality report
make live-check   # opt-in: a few keyless queries against the real upstreams
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
