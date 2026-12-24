#!/usr/bin/env python3
"""Generate the A2A v1.0 Agent Card, agents.json catalog and Actor snapshot for the Shine Jobs Scraper.

Reads the public Apify Store API (no key required):
    GET https://api.apify.com/v2/acts/benthepythondev~shine-jobs-scraper

Usage:
    python3 scripts/generate_card.py --write
    python3 scripts/generate_card.py --check

--write regenerates data/shine-jobs-scraper-actor.json, agent-card.json and agents.json.
--check compares live Store metadata with the committed files and exits non-zero on drift.
Use --base-url (or A2A_PUBLIC_URL) to change the deployment origin baked into the files.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import pathlib
import urllib.error
import urllib.request
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
SNAPSHOT_PATH = ROOT / "data" / "shine-jobs-scraper-actor.json"
CARD_PATH = ROOT / "agent-card.json"
AGENTS_PATH = ROOT / "agents.json"

ACTOR_OWNER = "benthepythondev"
ACTOR_NAME = "shine-jobs-scraper"
ACTOR_API_URL = f"https://api.apify.com/v2/acts/{ACTOR_OWNER}~{ACTOR_NAME}"
ACTOR_PRODUCT_URL = f"https://apify.com/{ACTOR_OWNER}/{ACTOR_NAME}"
PROVIDER_ORG = "benthepythondev"
PROVIDER_URL = f"https://apify.com/{ACTOR_OWNER}"
REPO_URL = "https://github.com/benthepythondev00/apify-shine-jobs-scraper-a2a"
DEFAULT_BASE_URL = "https://apify-shine-jobs-scraper-a2a.example.com"
A2A_PATH = "/a2a"
CARD_VERSION = "1.0.0"

SKILL_SEARCH_ID = "shine.search_jobs"
SKILL_SUMMARY_ID = "shine.job_summary"

MAX_KEYWORD_LENGTH = 200
MAX_LOCATION_LENGTH = 120
MAX_SEARCH_URLS = 20
MAX_SEARCH_URL_LENGTH = 500
MAX_RESULTS = 2000
DEFAULT_MAX_RESULTS = 50
DEFAULT_PROXY_COUNTRY = "IN"


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _fetch_json(url: str) -> dict:
    request = urllib.request.Request(
        url,
        method="GET",
        headers={"Accept": "application/json", "User-Agent": "shine-a2a-generator/1.0", "X-IE-Probe": "1"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_actor() -> dict:
    payload = _fetch_json(ACTOR_API_URL)
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict) or data.get("name") != ACTOR_NAME:
        raise RuntimeError(f"unexpected Apify Store response for {ACTOR_API_URL}")
    return data


def _current_pricing(actor: dict) -> dict:
    infos = actor.get("pricingInfos") or []
    if not infos:
        return {"model": "UNKNOWN", "events": []}
    current = infos[-1]
    events = []
    for key, event in (current.get("pricingPerEvent") or {}).get("actorChargeEvents", {}).items():
        tiered = event.get("eventTieredPricingUsd") or {}
        free_tier = tiered.get("FREE") or {}
        price = free_tier.get("tieredEventPriceUsd")
        if price is None:
            price = event.get("eventPriceUsd")
        events.append(
            {
                "key": key,
                "title": event.get("eventTitle") or key,
                "description": event.get("eventDescription") or "",
                "price_usd_free": price,
                "primary": bool(event.get("isPrimaryEvent")),
                "one_time": bool(event.get("isOneTimeEvent")),
            }
        )
    events.sort(key=lambda e: (not e["one_time"], e["key"]))
    return {"model": current.get("pricingModel") or "UNKNOWN", "events": events}


def _latest_version(actor: dict) -> str:
    latest = (actor.get("taggedBuilds") or {}).get("latest") or {}
    build = str(latest.get("buildNumber") or "").strip()
    if build and build.count(".") == 2:
        return build
    return CARD_VERSION


def _example_input(actor: dict) -> dict:
    raw = (actor.get("exampleRunInput") or {}).get("body") or "{}"
    try:
        parsed = json.loads(raw)
    except ValueError:
        parsed = {}
    return parsed if isinstance(parsed, dict) else {}


def snapshot_from_actor(actor: dict) -> dict:
    stats = actor.get("stats") or {}
    return {
        "actor": f"{ACTOR_OWNER}/{ACTOR_NAME}",
        "actor_id": actor.get("id"),
        "name": actor.get("name"),
        "title": actor.get("title"),
        "username": actor.get("username"),
        "description": actor.get("description"),
        "categories": actor.get("categories") or [],
        "picture_url": actor.get("pictureUrl") or "",
        "store_url": ACTOR_PRODUCT_URL,
        "version": _latest_version(actor),
        "pricing": _current_pricing(actor),
        "example_input": _example_input(actor),
        "stats": {
            "total_runs": stats.get("totalRuns"),
            "total_users": stats.get("totalUsers"),
            "users_30d": stats.get("totalUsers30Days"),
        },
        "generated_at": _now(),
    }


def _input_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "searchUrls": {
                "type": "array",
                "items": {"type": "string", "maxLength": MAX_SEARCH_URL_LENGTH},
                "maxItems": MAX_SEARCH_URLS,
                "description": (
                    "Shine.com search-result URLs to scrape, for example "
                    "https://www.shine.com/job-search/python-jobs. Filter on Shine first, then copy the URL. "
                    "Only https URLs on shine.com or www.shine.com are accepted."
                ),
            },
            "keyword": {
                "type": "string",
                "maxLength": MAX_KEYWORD_LENGTH,
                "description": (
                    "Job title or keyword to search, for example python developer, data analyst or sales manager. "
                    "1 to 200 characters. Omitted with no searchUrls and no location uses the Actor default Shine "
                    "search URL for python jobs."
                ),
            },
            "location": {
                "type": "string",
                "maxLength": MAX_LOCATION_LENGTH,
                "description": (
                    "Optional city or region combined with keyword, for example Pune, Bengaluru, Mumbai or Delhi NCR. "
                    "When supplied without keyword or searchUrls, keyword defaults to python so the location filter "
                    "applies."
                ),
            },
            "useResidentialProxy": {
                "type": "boolean",
                "default": False,
                "description": (
                    "Enable the Apify Residential proxy from the first request instead of trying the direct path "
                    "first. The Actor also falls back to Apify Residential proxy (country proxyCountry, default IN) "
                    "when a direct page fetch returns no usable HTML."
                ),
            },
            "proxyCountry": {
                "type": "string",
                "pattern": "^[A-Za-z]{2}$",
                "default": DEFAULT_PROXY_COUNTRY,
                "description": (
                    "Two-letter residential proxy country code used when the Actor calls Apify Residential proxy "
                    "(startup flag or automatic fallback). Default IN for Shine.com."
                ),
            },
            "maxResults": {
                "type": "integer",
                "minimum": 1,
                "maximum": MAX_RESULTS,
                "default": DEFAULT_MAX_RESULTS,
                "description": (
                    "Maximum jobs returned per search URL or keyword search, 1 to 2000. The Actor caps pagination "
                    "at 20 pages per search and stops at maxResults."
                ),
            },
        },
        "additionalProperties": False,
        "required": [],
    }


def _search_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {
                "type": "array",
                "items": {
                    "type": "object",
                    "description": (
                        "One Shine.com job row with fields job_id, title, company, location, url, posted, "
                        "experience, salary, skills and search. job_id is the numeric Shine job id extracted from "
                        "the listing URL or null; skills is an array of lower-case skill tag strings (possibly "
                        "empty); search is the Shine search URL that produced the row."
                    ),
                },
            },
            "runId": {"type": "string"},
            "datasetId": {"type": "string"},
            "source": {"type": "string"},
            "note": {"type": "string"},
        },
    }


def _summary_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {"type": "array", "items": {"type": "object"}},
            "summary": {
                "type": "object",
                "properties": {
                    "job_count": {"type": "integer"},
                    "unique_job_count": {"type": "integer"},
                    "company_count": {"type": "integer"},
                    "by_company": {"type": "object"},
                    "location_count": {"type": "integer"},
                    "by_location": {"type": "object"},
                    "experience_count": {"type": "integer"},
                    "by_experience": {"type": "object"},
                    "posted_count": {"type": "integer"},
                    "by_posted": {"type": "object"},
                    "skill_count": {"type": "integer"},
                    "top_skills": {"type": "object"},
                    "total_skill_mentions": {"type": "integer"},
                    "average_skills_per_job": {"type": ["number", "null"]},
                    "with_company_count": {"type": "integer"},
                    "with_location_count": {"type": "integer"},
                    "with_experience_count": {"type": "integer"},
                    "with_salary_count": {"type": "integer"},
                    "with_posted_count": {"type": "integer"},
                    "with_skills_count": {"type": "integer"},
                    "with_url_count": {"type": "integer"},
                    "note": {"type": "string"},
                },
            },
            "runId": {"type": "string"},
            "datasetId": {"type": "string"},
            "source": {"type": "string"},
            "note": {"type": "string"},
        },
    }


def _skills() -> list[dict]:
    return [
        {
            "id": SKILL_SEARCH_ID,
            "name": "Search Shine.com job listings for Indian hiring data with company, location, salary and skills",
            "description": (
                "Scrape public Shine.com search pages through the Apify Actor and return one structured row per "
                "job listing. Maps directly to the Apify Actor input schema: searchUrls (https Shine.com "
                "search-result URLs), keyword (job title or keyword, up to 200 characters, default python when "
                "location is set alone), location (optional city or region), useResidentialProxy (boolean, "
                "default false; the Actor also falls back to Apify Residential proxy on a blocked direct fetch), "
                "proxyCountry (two-letter code, default IN) and maxResults (1 to 2000, default 50). Rows carry "
                "job_id, title, company, location, url, posted, experience, salary, skills and search. An empty "
                "dataset completes with count 0; a failed run returns a failed task with the run message."
            ),
            "tags": [
                "shine",
                "shine-com",
                "jobs",
                "india-jobs",
                "hiring-data",
                "job-board",
                "recruiting",
                "lead-generation",
                "job-search",
                "india",
                "apify",
                "web-scraping",
            ],
            "examples": [
                "Search Shine for data analyst jobs in Pune, maxResults 25",
                "Find 10 python developer jobs in Bangalore",
                "{\"keyword\": \"python developer\", \"location\": \"Pune\", \"maxResults\": 25}",
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
        {
            "id": SKILL_SUMMARY_ID,
            "name": "Summarize Shine.com job search results by company, location, experience, skills and salary coverage",
            "description": (
                "Run the same Shine.com job search and return deterministic aggregates computed only from the "
                "returned rows: job_count, unique_job_count, company/location/experience/posted counts (top 15 "
                "each), skill_count, top_skills (top 15), total_skill_mentions, average_skills_per_job, coverage "
                "counts for company, location, experience, salary text, posted date, skills and url, plus a note. "
                "No figure is estimated or invented; counts are posts returned at run time, not total Shine.com "
                "openings."
            ),
            "tags": [
                "shine",
                "shine-com",
                "jobs",
                "india-jobs",
                "job-statistics",
                "hiring-data",
                "company-analysis",
                "skill-demand",
                "location-analysis",
                "salary-data",
                "apify",
            ],
            "examples": [
                "Summarize Shine jobs for data analyst in Pune",
                "Job stats for python developer in Bengaluru, maxResults 50",
                "{\"skill\": \"shine.job_summary\", \"keyword\": \"python developer\", \"location\": \"Pune\", \"maxResults\": 25}",
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
    ]


def build_card(snapshot: dict, base_url: str) -> dict:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    card = {
        "name": snapshot["title"],
        "description": snapshot["description"],
        "supportedInterfaces": [
            {"url": clean + A2A_PATH, "protocolBinding": "JSONRPC", "protocolVersion": "1.0"}
        ],
        "provider": {"organization": PROVIDER_ORG, "url": PROVIDER_URL},
        "version": snapshot["version"],
        "documentationUrl": snapshot["store_url"],
        "capabilities": {"streaming": False, "pushNotifications": False, "extendedAgentCard": False},
        "defaultInputModes": ["application/json", "text/plain"],
        "defaultOutputModes": ["application/json", "text/plain"],
        "skills": _skills(),
    }
    if snapshot.get("picture_url"):
        card["iconUrl"] = snapshot["picture_url"]
    return card


def build_agents(snapshot: dict, base_url: str) -> list[dict]:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    input_schema = _input_schema()
    return [
        {
            "name": snapshot["title"],
            "description": snapshot["description"],
            "url": clean + A2A_PATH,
            "version": snapshot["version"],
            "capabilities": [
                {
                    "name": "search_jobs",
                    "description": (
                        "Query Shine.com job listings and return job rows with job_id, title, company, location, "
                        "url, posted date, experience, salary text, skills and the search URL."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _search_output_schema(),
                },
                {
                    "name": "job_summary",
                    "description": (
                        "Aggregate returned Shine.com job rows into company, location, experience and posted-age "
                        "counts, skill frequencies, salary coverage and average skills per job."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _summary_output_schema(),
                },
            ],
            "authentication": {"type": "none"},
            "logo_url": snapshot.get("picture_url", ""),
            "agent_card_url": clean + "/.well-known/agent-card.json",
            "documentation_url": snapshot["store_url"],
        }
    ]


def _dump(path: pathlib.Path, payload) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _stable_snapshot(snapshot: dict) -> dict:
    data = copy.deepcopy(snapshot)
    data.pop("generated_at", None)
    data.pop("stats", None)
    return data


def _committed_base_url() -> str:
    if CARD_PATH.is_file():
        try:
            card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
            url = (card.get("supportedInterfaces") or [{}])[0].get("url") or ""
            if url.endswith(A2A_PATH):
                return url[: -len(A2A_PATH)]
        except ValueError:
            pass
    return os.environ.get("A2A_PUBLIC_URL") or DEFAULT_BASE_URL


def write_all(base_url: str | None = None) -> dict:
    base = (base_url or os.environ.get("A2A_PUBLIC_URL") or _committed_base_url()).rstrip("/")
    snapshot = snapshot_from_actor(fetch_actor())
    _dump(SNAPSHOT_PATH, snapshot)
    _dump(CARD_PATH, build_card(snapshot, base))
    _dump(AGENTS_PATH, build_agents(snapshot, base))
    return snapshot


def check(base_url: str | None = None) -> tuple[bool, str]:
    base = (base_url or _committed_base_url()).rstrip("/")
    live = snapshot_from_actor(fetch_actor())
    committed = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    agents = json.loads(AGENTS_PATH.read_text(encoding="utf-8"))

    problems = []
    if _stable_snapshot(live) != _stable_snapshot(committed):
        for key in sorted(set(_stable_snapshot(live)) | set(_stable_snapshot(committed))):
            if _stable_snapshot(live).get(key) != _stable_snapshot(committed).get(key):
                problems.append(f"snapshot field drift: {key}")
    if card != build_card(live, base):
        problems.append("agent-card.json does not match live Store metadata")
    if agents != build_agents(live, base):
        problems.append("agents.json does not match live Store metadata")
    if problems:
        return False, "FAILED: " + "; ".join(problems)
    return True, (
        f"ok: {live['title']} v{live['version']} matches the committed snapshot, "
        f"agent-card.json and agents.json (base {base})"
    )


def validate_card(card: dict) -> list[str]:
    errors = []
    for field in ("name", "description", "version"):
        if not isinstance(card.get(field), str) or not card[field].strip():
            errors.append(f"missing required field: {field}")
    interfaces = card.get("supportedInterfaces")
    if not isinstance(interfaces, list) or not interfaces:
        errors.append("supportedInterfaces must be a non-empty array")
    else:
        first = interfaces[0]
        if not isinstance(first, dict):
            errors.append("supportedInterfaces[0] must be an object")
        else:
            if not str(first.get("url", "")).startswith("https://"):
                errors.append("supportedInterfaces[0].url must be an https URL")
            if first.get("protocolBinding") != "JSONRPC":
                errors.append("supportedInterfaces[0].protocolBinding must be JSONRPC")
            if first.get("protocolVersion") != "1.0":
                errors.append("supportedInterfaces[0].protocolVersion must be 1.0")
    provider = card.get("provider")
    if not isinstance(provider, dict) or not provider.get("organization") or not provider.get("url"):
        errors.append("provider.organization and provider.url are required")
    caps = card.get("capabilities")
    if not isinstance(caps, dict) or not all(
        isinstance(caps.get(k), bool) for k in ("streaming", "pushNotifications", "extendedAgentCard")
    ):
        errors.append("capabilities must declare streaming, pushNotifications and extendedAgentCard booleans")
    for mode_field in ("defaultInputModes", "defaultOutputModes"):
        modes = card.get(mode_field)
        if not isinstance(modes, list) or not modes:
            errors.append(f"{mode_field} must be a non-empty array")
    skills = card.get("skills")
    if not isinstance(skills, list) or not skills:
        errors.append("skills must be a non-empty array")
    else:
        for idx, skill in enumerate(skills):
            if not isinstance(skill, dict):
                errors.append(f"skills[{idx}] must be an object")
                continue
            for key in ("id", "name", "description", "tags"):
                if not skill.get(key):
                    errors.append(f"skills[{idx}].{key} is required")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate A2A discovery files for the Shine Jobs Scraper")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="regenerate the committed files from the live Store API")
    mode.add_argument("--check", action="store_true", help="verify the committed files match the live Store API")
    parser.add_argument(
        "--base-url", default=None, help="public deployment origin (default from agent-card.json or A2A_PUBLIC_URL)"
    )
    args = parser.parse_args(argv)

    if args.check:
        ok, message = check(args.base_url)
        print(message)
        return 0 if ok else 1

    snapshot = write_all(args.base_url)
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    errors = validate_card(card)
    if errors:
        print("generated card failed validation: " + "; ".join(errors))
        return 1
    print(
        f"wrote agent-card.json, agents.json and data/shine-jobs-scraper-actor.json for "
        f"{snapshot['title']} (v{snapshot['version']}, {len(card['skills'])} skills)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
