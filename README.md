# Shine Jobs Scraper A2A Agent

A self-hostable [Agent-to-Agent (A2A) protocol v1.0](https://a2a-protocol.org/latest/) Agent Card and JSON-RPC 2.0 server for the public [Shine Jobs Scraper Apify Actor](https://apify.com/benthepythondev/shine-jobs-scraper). AI agents discover the card at `/.well-known/agent-card.json`, read its two skills, and send tasks to `POST /a2a`. The server runs the Apify Actor, maps the response to A2A task artifacts, and returns normalized Shine.com job rows or a deterministic search summary.

The Actor reads public Shine.com search-result pages and returns one structured row per job listing with the numeric job id, title, company, location, direct listing URL, posted age, experience range, salary text, skill tags and the search URL that produced the row. Shine renders job cards in server HTML, so no browser, Shine account or Shine API key is required. An optional Apify Residential IN proxy is available from the first request, and the Actor also falls back to it when a direct fetch returns no usable HTML. A search with no matching cards ends the Actor run SUCCEEDED with an empty dataset, which the server returns as a completed task with `count: 0` and `items: []`.

Everything uses the Python standard library (Python 3.9 or newer). There are no third-party dependencies.

## What is in this repository?

| File | Purpose |
| --- | --- |
| `server.py` | A2A v1.0 HTTP server: `GET /.well-known/agent-card.json`, `GET /.well-known/agents.json`, `POST /a2a` (JSON-RPC 2.0), `GET /health`. |
| `agent-card.json` | Committed A2A v1.0 Agent Card for the Shine Jobs Scraper agent. |
| `agents.json` | `agents.json` catalog entry (array format) with the agent's two capabilities and JSON Schemas. |
| `data/shine-jobs-scraper-actor.json` | Snapshot of the live Apify Store metadata used to build the card. |
| `scripts/generate_card.py` | Regenerates the card, catalog and snapshot from the public Apify Store API (`--write`, `--check`). |
| `tests/test_server.py` | Offline test suite: card schema, JSON-RPC methods, task lifecycle, cancellation, auth, text intent parsing, input validation, summary math and a local mock of the Apify API. |
| `Dockerfile` | Container entry point for the server. |

## How do I run the server locally?

```bash
git clone https://github.com/benthepythondev00/apify-shine-jobs-scraper-a2a.git
cd apify-shine-jobs-scraper-a2a
python3 -m unittest discover -s tests -v

export APIFY_TOKEN=<your Apify API token>
export A2A_PUBLIC_URL=https://your-agent-host.example
python3 server.py --host 127.0.0.1 --port 8787
```

`GET /health` returns `{"status": "healthy"}`. The Agent Card is served at
`http://127.0.0.1:8787/.well-known/agent-card.json`.

## Which environment variables are required?

| Variable | Required | Purpose |
| --- | --- | --- |
| `APIFY_TOKEN` | yes for searches | Apify API token used to run `benthepythondev/shine-jobs-scraper`. |
| `A2A_PUBLIC_URL` | recommended | Public HTTPS origin baked into the served card and catalog URLs. |
| `A2A_BEARER_TOKEN` | when exposed publicly | When set, `POST /a2a` requires `Authorization: Bearer <token>` and the served card declares the bearer scheme. |
| `APIFY_BASE_URL` | no | Override the Apify API base (default `https://api.apify.com`). |
| `A2A_ACTOR_ID` | no | Override the Actor id (default `benthepythondev~shine-jobs-scraper`). |
| `A2A_RUN_TIMEOUT` | no | Seconds to wait for one Actor run (default `240`). |

The committed `agent-card.json` and `agents.json` use the RFC 2606 reserved host `https://apify-shine-jobs-scraper-a2a.example.com` as the deployment placeholder. The server replaces that origin at request time with `A2A_PUBLIC_URL` (or the request `Host` header), so the card served at `/.well-known/agent-card.json` always advertises the real endpoint. If you deploy at `https://agent.example.org`, set `A2A_PUBLIC_URL=https://agent.example.org` and the served interface URL becomes `https://agent.example.org/a2a`.

## What is in the Agent Card?

The card at `GET /.well-known/agent-card.json` follows the A2A v1.0 AgentCard shape:

- `supportedInterfaces`: one JSON-RPC interface (`protocolBinding: "JSONRPC"`, `protocolVersion: "1.0"`) at `/a2a`.
- `provider`: `benthepythondev`, `https://apify.com/benthepythondev`.
- `documentationUrl` and skill links: the live product page on apify.com.
- `capabilities`: `streaming`, `pushNotifications` and `extendedAgentCard` are `false`.
- `skills`: `shine.search_jobs` and `shine.job_summary`.
- Caching headers: `Cache-Control: public, max-age=3600` and an `ETag` (conditional `If-None-Match` returns 304).
- `iconUrl`: the live Actor icon from the Store snapshot.

The same server serves `GET /.well-known/agents.json`, an array-based multi-agent catalog entry with each capability's `input_schema` and `output_schema` (see [agents.json spec](https://www.a2a-registry.org/resources/agents-json-spec)).

## Which skills does the agent expose?

### `shine.search_jobs`

Queries Shine.com through the Apify Actor and returns one structured row per job listing. The input maps to the Apify Actor input schema:

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `searchUrls` | array of strings | none | Up to 20 `https://` Shine search-result URLs on `shine.com` or `www.shine.com`, such as `https://www.shine.com/job-search/python-jobs`. Blank entries are ignored and duplicates are removed. |
| `keyword` | string | none | Job title or keyword, such as `python developer`, `data analyst` or `sales manager`. Up to 200 characters. Omitted with no `searchUrls` and no `location` uses the Actor default Shine search URL for python jobs. |
| `location` | string | none | Optional city or region combined with `keyword`, such as `Pune`, `Bengaluru`, `Mumbai` or `Delhi NCR`. Up to 120 characters. When supplied without `keyword` or `searchUrls`, `keyword` defaults to `python` so the location filter applies. |
| `useResidentialProxy` | boolean | `false` | Enable the Apify Residential proxy from the first request instead of trying the direct path first. The Actor also falls back to Apify Residential proxy when a direct page fetch returns no usable HTML. |
| `proxyCountry` | string | `IN` | Two-letter residential proxy country code used when the Actor calls Apify Residential proxy (startup flag or automatic fallback). |
| `maxResults` | integer | `50` | 1 to 2000 jobs returned per search URL or keyword search. The Actor caps pagination at 20 pages per search and stops at `maxResults`. |

Output artifact: JSON with `skill`, `input`, `count`, `items`, `runId`, `datasetId` and `source` (the apify.com product URL), plus a plain-text summary part. Row fields:

| Field | Type | Description |
| --- | --- | --- |
| `job_id` | string or null | Numeric Shine job id extracted from the listing URL, or null when the URL does not contain a 6 or more digit id. |
| `title` | string or null | Job title shown on the Shine search card. |
| `company` | string or null | Hiring company or recruitment agency shown on the card. |
| `location` | string or null | City or region shown on the card. |
| `url` | string or null | Direct Shine listing URL. |
| `posted` | string or null | Relative posting age shown on Shine, such as `2 months ago` or `3 weeks ago`. |
| `experience` | string or null | Experience range shown on the card, such as `2 to 7 Yrs`. |
| `salary` | string or null | Salary text when Shine shows it on the card, such as `4.5 - 8 LPA`. |
| `skills` | array of strings | Skill tags extracted from the card. The value is an array and may be empty. |
| `search` | string | Shine search URL that produced the row. |

Notes from the Actor's documented behavior:

- Shine search URLs are built from `keyword` as `https://www.shine.com/job-search/<slug>-jobs`, with `-in-<location>` appended when `location` is supplied. Any `searchUrls` entries are scraped in addition to a `keyword` search in the same run. Filter on Shine first and paste the resulting URL when you need Shine filters.
- Rows are deduplicated across all searches in one run on `job_id`, falling back to `url`. Each new row is pushed to the default dataset and counts as one dataset item.
- The Actor tries the direct HTTP request first unless `useResidentialProxy` is true. When a request yields no usable HTML and no proxy is active, the Actor creates an Apify Residential proxy configuration with `proxyCountry` (default `IN`) and retries that page through it.
- When a search finds no job cards, the Actor ends SUCCEEDED with an empty dataset and logs `Done. Pushed 0 job(s).` The A2A task completes with `count: 0`, `items: []` and the run status message in `note`. No rows are invented. A run that ends FAILED, ABORTED or TIMED-OUT produces a failed task carrying the Apify run message; a defensive `status: no_results` marker row, if a future build emits one, is dropped and treated the same way.
- The server collects at most 10,000 rows from the run dataset. Rows reflect public Shine.com search pages at run time. Verify consequential hiring, salary or company decisions against the linked Shine listing.

### `shine.job_summary`

Runs the same Shine.com search and computes aggregates from the returned rows only:

- `job_count`, `unique_job_count`
- `company_count` and `by_company` (top 15, sorted by count then name)
- `location_count` and `by_location` (top 15)
- `experience_count` and `by_experience` (top 15)
- `posted_count` and `by_posted` (top 15)
- `skill_count`, `top_skills` (top 15 lower-case skill counts), `total_skill_mentions`, `average_skills_per_job`
- `with_company_count`, `with_location_count`, `with_experience_count`, `with_salary_count`, `with_posted_count`, `with_skills_count`, `with_url_count`
- `note` reminding that counts are returned rows at run time, that missing values stay null and are excluded from counts, and that `unique_job_count` deduplicates on `job_id` with `url` as fallback

No trend, salary estimate or hiring conclusion is estimated or invented. Rows without a value for a field are left out of that field's count.

## How do I call the JSON-RPC endpoint?

Send JSON-RPC 2.0 requests to `POST /a2a` with the A2A `A2A-Version: 1.0` header. Methods implemented:
`SendMessage`, `GetTask`, `ListTasks`, `CancelTask`. Unsupported capabilities return the A2A error codes:
`-32004` for streaming and extended card requests, `-32003` for push notification configuration, `-32001` for unknown tasks, `-32002` for canceling a finished task, `-32009` for an unsupported `A2A-Version`.

Search example:

```bash
curl -s -X POST http://127.0.0.1:8787/a2a \
  -H 'Content-Type: application/json' \
  -H 'A2A-Version: 1.0' \
  -d '{
    "jsonrpc": "2.0",
    "id": 1,
    "method": "SendMessage",
    "params": {
      "message": {
        "messageId": "msg-1",
        "role": "ROLE_USER",
        "parts": [
          {"data": {"keyword": "data analyst", "location": "Pune", "maxResults": 25}}
        ]
      }
    }
  }'
```

The response is `{"result": {"task": {...}}}` with `status.state` set to `TASK_STATE_COMPLETED` and the rows in `artifacts[0].parts[0].data`. A plain-text part also works: `Search Shine for data analyst jobs in Pune, maxResults 25` maps to `keyword="data analyst"`, `location="Pune"` and `maxResults=25`. Add `configuration.returnImmediately: true` to return the task before the Actor finishes, then poll `GetTask` or call `CancelTask`.

Summary example: include `"skill": "shine.job_summary"` in the data part, or write a request such as `Summarize Shine jobs for data analyst in Pune` or `Job stats for python developer in Bengaluru, maxResults 50`.

A task is kept in process memory (last 500 tasks) and is not persisted across restarts. Use `historyLength` and `includeArtifacts` on `GetTask` and `ListTasks` to control response size.

## How do I deploy the server?

Run behind an HTTPS reverse proxy and set `A2A_PUBLIC_URL` to the public origin. Set `A2A_BEARER_TOKEN` whenever the endpoint is reachable from the public internet, because every request runs the paid Apify Actor on the server's Apify account.

```bash
docker build -t shine-jobs-a2a .
docker run --rm -p 8787:8787 \
  -e APIFY_TOKEN=<your Apify token> \
  -e A2A_PUBLIC_URL=https://your-agent-host.example \
  -e A2A_BEARER_TOKEN=<random token> \
  shine-jobs-a2a
```

## How do agents discover the card?

- Agent Card: `https://<your-host>/.well-known/agent-card.json`
- Multi-agent catalog: `https://<your-host>/.well-known/agents.json`
- Public A2A registries can index the card URL once the server is reachable; the A2A protocol discovery guide lists well-known URI and registry mechanisms: https://a2a-protocol.org/latest/topics/agent-discovery/

## How do I keep the card current?

```bash
python3 scripts/generate_card.py --check   # compares live Apify Store metadata with the committed files
python3 scripts/generate_card.py --write   # refreshes data/shine-jobs-scraper-actor.json, agent-card.json and agents.json
```

The generator reads the public Apify Store API and needs no key. `--check` exits non-zero if the Actor title, description, version, icon, categories, pricing model or example input drifts from the committed snapshot.

## What does the Actor cost?

The Shine Jobs Scraper Actor is pay-per-event on Apify. In the committed snapshot of the live Store metadata (Actor version 1.0.2, 169 total runs, 11 users all time, 0 users in the last 30 days, 29 succeeded runs and 0 failed runs in the last 30 days), the Actor Start event is $0.00005 per event on the Free plan (one event per GB of memory, minimum one), and each dataset item is $0.003 on the Free plan; paid Apify plans receive tiered discounts ($0.000045 and $0.0027 on Bronze, $0.0000425 and $0.00255 on Silver, $0.00004 and $0.0024 on Gold). Each returned job row is pushed as one dataset item, so a run start plus one event per job is the usual charge. Live prices, plan discounts, limits and terms are on the product page:
https://apify.com/benthepythondev/shine-jobs-scraper

## Who maintains this project?

This project is an independent A2A wrapper around the public Apify Actor. It is not endorsed by Apify or by Shine.com. The Actor page on apify.com is the authoritative source for pricing and terms. Job listings come from public Shine.com search pages; verify hiring, salary and company details against the linked Shine listing.

## License

MIT. See `LICENSE`.
