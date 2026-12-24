import http.server
import json
import pathlib
import sys
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import generate_card  # noqa: E402
import server  # noqa: E402

PRODUCT_URL = "https://apify.com/benthepythondev/shine-jobs-scraper"
FAILURE_KEYWORD = "force-failure"
EMPTY_KEYWORD = "no-such-jobs-xyz"
MARKER_KEYWORD = "marker-no-jobs"
SLOW_KEYWORD = "slow-jobs"

FIXTURE_ROWS = [
    {
        "job_id": "19075393",
        "title": "AI Engineer | Python | Agentic Frameworks | REST APIs | 2+ Years | 8 LPA | Pune",
        "company": "WHITE HORSE MANPOWER CONSULTANCY (P) LTD",
        "location": "Pune",
        "url": "https://www.shine.com/jobs/ai-engineer-python-agentic-frameworks-rest-apis-2-years-8-lpa-pune/white-horse-manpower-consultancy-p-ltd/19075393",
        "posted": "2 months ago",
        "experience": "2 to 7 Yrs",
        "salary": "4.5 - 8 LPA",
        "skills": ["artificial intelligence", "machine learning", "llm", "langchain"],
        "search": "https://www.shine.com/job-search/python-jobs",
    },
    {
        "job_id": "19080001",
        "title": "Data Analyst",
        "company": "Acme Analytics",
        "location": "Bengaluru",
        "url": "https://www.shine.com/jobs/data-analyst/acme-analytics/19080001",
        "posted": "1 month ago",
        "experience": "1 to 3 Yrs",
        "salary": None,
        "skills": ["sql", "python", "power bi"],
        "search": "https://www.shine.com/job-search/data-analyst-jobs-in-bengaluru",
    },
    {
        "job_id": None,
        "title": "Backend Developer",
        "company": None,
        "location": "Pune",
        "url": "https://www.shine.com/jobs/backend-developer/example/19090002",
        "posted": "3 weeks ago",
        "experience": None,
        "salary": "8 - 12 LPA",
        "skills": [],
        "search": "https://www.shine.com/job-search/python-jobs",
    },
    {
        "job_id": "19100003",
        "title": "Sales Manager",
        "company": "Acme Analytics",
        "location": None,
        "url": "https://www.shine.com/jobs/sales-manager/acme-analytics/19100003",
        "posted": None,
        "experience": "5 to 10 Yrs",
        "salary": None,
        "skills": ["sales", "python"],
        "search": "https://www.shine.com/job-search/sales-jobs",
    },
]

NO_RESULTS_FIXTURE = [{"status": "no_results", "message": "The run finished and found no results for this input."}]

DEFAULT_INPUT = {
    "useResidentialProxy": False,
    "proxyCountry": "IN",
    "maxResults": 50,
}


def expected_input(**fields):
    data = dict(DEFAULT_INPUT)
    data.update(fields)
    return data


class MockApify(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address):
        super().__init__(address, MockApifyHandler)
        self.lock = threading.Lock()
        self.actor_inputs = []
        self.runs = {}
        self.aborts = []
        self.counter = 0
        self.token = "test-token"


class MockApifyHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        return

    def _send(self, status, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self):
        query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        return query.get("token", [""])[0] == self.server.token

    def do_POST(self):
        if not self._authorized():
            return self._send(401, {"error": {"type": "unauthorized"}})
        path = urllib.parse.urlparse(self.path).path
        length = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
        keyword = str(body.get("keyword") or "")
        if path == "/v2/acts/benthepythondev~shine-jobs-scraper/runs":
            with self.server.lock:
                self.server.counter += 1
                run_id = f"run-{self.server.counter}"
                dataset_id = f"ds-{self.server.counter}"
                status = "RUNNING"
                message = "Done. Pushed 4 job(s)."
                marker = False
                empty = False
                if keyword == FAILURE_KEYWORD:
                    status = "FAILED"
                    message = "Simulated actor failure"
                elif keyword == EMPTY_KEYWORD:
                    status = "SUCCEEDED"
                    message = "Done. Pushed 0 job(s)."
                    empty = True
                elif keyword == MARKER_KEYWORD:
                    status = "SUCCEEDED"
                    message = "Done. Pushed 0 job(s)."
                    marker = True
                run = {
                    "id": run_id,
                    "status": status,
                    "defaultDatasetId": dataset_id,
                    "statusMessage": message,
                    "slow": keyword == SLOW_KEYWORD,
                    "marker": marker,
                    "empty": empty,
                }
                self.server.runs[run_id] = run
                self.server.actor_inputs.append(body)
            return self._send(200, {"data": run})
        if path.startswith("/v2/actor-runs/") and path.endswith("/abort"):
            run_id = path.split("/")[3]
            with self.server.lock:
                run = self.server.runs.get(run_id)
                if run:
                    run["status"] = "ABORTED"
                self.server.aborts.append(run_id)
            return self._send(200, {"data": run or {}})
        return self._send(404, {"error": {"type": "record-not-found"}})

    def do_GET(self):
        if not self._authorized():
            return self._send(401, {"error": {"type": "unauthorized"}})
        path = urllib.parse.urlparse(self.path).path
        if path.startswith("/v2/actor-runs/"):
            run_id = path.split("/")[3]
            with self.server.lock:
                run = self.server.runs.get(run_id)
                if not run:
                    return self._send(404, {"error": {"type": "record-not-found"}})
                if run["status"] == "RUNNING" and not run.get("slow"):
                    run["status"] = "SUCCEEDED"
                payload = {
                    "id": run["id"],
                    "status": run["status"],
                    "defaultDatasetId": run["defaultDatasetId"],
                    "statusMessage": run["statusMessage"],
                }
            return self._send(200, {"data": payload})
        if path.startswith("/v2/datasets/") and path.endswith("/items"):
            dataset_id = path.split("/")[3]
            with self.server.lock:
                run = next(
                    (r for r in self.server.runs.values() if r.get("defaultDatasetId") == dataset_id),
                    None,
                )
            if run and run.get("marker"):
                return self._send(200, NO_RESULTS_FIXTURE)
            if run and run.get("empty"):
                return self._send(200, [])
            return self._send(200, FIXTURE_ROWS)
        return self._send(404, {"error": {"type": "record-not-found"}})


def request(url, method="GET", payload=None, headers=None, raw=None):
    data = None
    request_headers = {"X-IE-Probe": "1"}
    if raw is not None:
        data = raw.encode("utf-8") if isinstance(raw, str) else raw
        request_headers["Content-Type"] = "application/json"
    elif payload is not None:
        data = json.dumps(payload).encode("utf-8")
        request_headers["Content-Type"] = "application/json"
    if headers:
        request_headers.update(headers)
    req = urllib.request.Request(url, data=data, method=method, headers=request_headers)
    try:
        with urllib.request.urlopen(req, timeout=20) as response:
            return response.status, response.headers, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers, exc.read()


class A2AServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mock = MockApify(("127.0.0.1", 0))
        cls.mock_url = f"http://127.0.0.1:{cls.mock.server_address[1]}"
        cls.mock_thread = threading.Thread(target=cls.mock.serve_forever, daemon=True)
        cls.mock_thread.start()
        client = server.ApifyClient(
            token="test-token",
            base_url=cls.mock_url,
            actor="benthepythondev~shine-jobs-scraper",
            timeout=5,
            poll_interval=0.01,
        )
        cls.httpd = server.create_server("127.0.0.1", 0, client=client, public_url="", bearer_token="")
        cls.base = f"http://127.0.0.1:{cls.httpd.server_address[1]}"
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.mock.shutdown()
        cls.mock.server_close()

    def rpc(self, method, params=None, headers=None, request_id=1):
        payload = {"jsonrpc": "2.0", "id": request_id, "method": method}
        if params is not None:
            payload["params"] = params
        status, resp_headers, body = request(self.base + "/a2a", "POST", payload, headers)
        self.assertEqual(status, 200)
        return json.loads(body.decode("utf-8"))

    def message(self, data=None, text=None, context_id=None, task_id=None):
        parts = []
        if data is not None:
            parts.append({"data": data, "mediaType": "application/json"})
        if text is not None:
            parts.append({"text": text, "mediaType": "text/plain"})
        message = {"messageId": "msg-" + str(time.time_ns()), "role": "ROLE_USER", "parts": parts}
        if context_id:
            message["contextId"] = context_id
        if task_id:
            message["taskId"] = task_id
        return message

    def last_actor_input(self):
        with self.mock.lock:
            return self.mock.actor_inputs[-1]

    # ---- discovery files -------------------------------------------------------------------------------------------

    def test_card_is_valid_a2a_v1(self):
        status, headers, body = request(self.base + "/.well-known/agent-card.json")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("Access-Control-Allow-Origin"), "*")
        self.assertIn("max-age=3600", headers.get("Cache-Control", ""))
        self.assertTrue(headers.get("ETag"))
        card = json.loads(body)
        committed = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        self.assertEqual(generate_card.validate_card(committed), [])
        self.assertEqual(card["supportedInterfaces"][0]["url"], self.base + "/a2a")
        self.assertEqual(card["skills"], committed["skills"])
        self.assertEqual(card["provider"], committed["provider"])
        self.assertEqual(card["capabilities"], committed["capabilities"])
        self.assertEqual(card["documentationUrl"], PRODUCT_URL)
        self.assertEqual(
            card["provider"], {"organization": "benthepythondev", "url": "https://apify.com/benthepythondev"}
        )
        self.assertEqual(len(card["skills"]), 2)
        self.assertEqual(
            {s["id"] for s in card["skills"]},
            {"shine.search_jobs", "shine.job_summary"},
        )
        etag = headers["ETag"]
        status2, headers2, body2 = request(
            self.base + "/.well-known/agent-card.json", headers={"If-None-Match": etag}
        )
        self.assertEqual(status2, 304)
        self.assertEqual(body2, b"")

    def test_card_uses_configured_public_url(self):
        card = self.httpd.a2a.card_for("https://agent.example.org")
        self.assertEqual(card["supportedInterfaces"][0]["url"], "https://agent.example.org/a2a")
        catalog = self.httpd.a2a.agents_for("https://agent.example.org")
        self.assertEqual(catalog[0]["url"], "https://agent.example.org/a2a")
        self.assertEqual(catalog[0]["agent_card_url"], "https://agent.example.org/.well-known/agent-card.json")

    def test_agents_catalog_is_valid_array(self):
        status, _, body = request(self.base + "/.well-known/agents.json")
        self.assertEqual(status, 200)
        catalog = json.loads(body)
        self.assertIsInstance(catalog, list)
        self.assertEqual(len(catalog), 1)
        agent = catalog[0]
        for key in ("name", "description", "url", "version", "capabilities", "authentication"):
            self.assertIn(key, agent)
        self.assertEqual(agent["url"], self.base + "/a2a")
        self.assertEqual([c["name"] for c in agent["capabilities"]], ["search_jobs", "job_summary"])
        for cap in agent["capabilities"]:
            self.assertEqual(cap["input_schema"]["type"], "object")
            props = cap["input_schema"]["properties"]
            self.assertEqual(props["keyword"]["type"], "string")
            self.assertEqual(props["keyword"]["maxLength"], generate_card.MAX_KEYWORD_LENGTH)
            self.assertEqual(props["location"]["type"], "string")
            self.assertEqual(props["location"]["maxLength"], generate_card.MAX_LOCATION_LENGTH)
            self.assertEqual(props["searchUrls"]["type"], "array")
            self.assertEqual(props["searchUrls"]["maxItems"], generate_card.MAX_SEARCH_URLS)
            self.assertEqual(
                props["searchUrls"]["items"]["maxLength"], generate_card.MAX_SEARCH_URL_LENGTH
            )
            self.assertEqual(props["maxResults"]["type"], "integer")
            self.assertEqual(props["maxResults"]["minimum"], 1)
            self.assertEqual(props["maxResults"]["maximum"], generate_card.MAX_RESULTS)
            self.assertEqual(props["maxResults"]["default"], generate_card.DEFAULT_MAX_RESULTS)
            self.assertEqual(props["useResidentialProxy"]["type"], "boolean")
            self.assertFalse(props["useResidentialProxy"]["default"])
            self.assertEqual(props["proxyCountry"]["default"], generate_card.DEFAULT_PROXY_COUNTRY)
            self.assertEqual(cap["input_schema"]["required"], [])
            self.assertFalse(cap["input_schema"]["additionalProperties"])

    def test_health_index_aliases_and_404(self):
        status, _, body = request(self.base + "/health")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["status"], "healthy")
        status, _, body = request(self.base + "/")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["product_url"], PRODUCT_URL)
        status, _, _ = request(self.base + "/agent-card.json")
        self.assertEqual(status, 200)
        status, _, _ = request(self.base + "/agents.json")
        self.assertEqual(status, 200)
        status, _, _ = request(self.base + "/does-not-exist")
        self.assertEqual(status, 404)
        status, _, _ = request(self.base + "/a2a")
        self.assertEqual(status, 405)
        status, _, _ = request(self.base + "/", "OPTIONS")
        self.assertEqual(status, 204)

    def test_committed_files_match_snapshot(self):
        snapshot = json.loads(
            (ROOT / "data" / "shine-jobs-scraper-actor.json").read_text(encoding="utf-8")
        )
        card = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        agents = json.loads((ROOT / "agents.json").read_text(encoding="utf-8"))
        base = card["supportedInterfaces"][0]["url"][: -len("/a2a")]
        self.assertEqual(card, generate_card.build_card(snapshot, base))
        self.assertEqual(agents, generate_card.build_agents(snapshot, base))
        self.assertEqual(card["name"], snapshot["title"])
        self.assertEqual(card["description"], snapshot["description"])
        self.assertEqual(card["version"], snapshot["version"])
        self.assertEqual(card["iconUrl"], snapshot["picture_url"])
        self.assertEqual(snapshot["actor"], "benthepythondev/shine-jobs-scraper")
        self.assertEqual(snapshot["store_url"], PRODUCT_URL)
        self.assertEqual(snapshot["actor_id"], "9aJQtAvpa2ZNojcVX")
        self.assertEqual(
            snapshot["example_input"],
            {
                "searchUrls": ["https://www.shine.com/job-search/python-jobs"],
                "useResidentialProxy": False,
                "proxyCountry": "IN",
                "maxResults": 5,
            },
        )
        self.assertEqual(snapshot["pricing"]["model"], "PAY_PER_EVENT")
        self.assertEqual(
            [e["key"] for e in snapshot["pricing"]["events"]],
            ["apify-actor-start", "apify-default-dataset-item"],
        )
        self.assertEqual(snapshot["pricing"]["events"][1]["price_usd_free"], 0.003)
        self.assertEqual(snapshot["pricing"]["events"][0]["price_usd_free"], 0.00005)

    def test_prose_and_catalog_policy(self):
        snapshot = json.loads(
            (ROOT / "data" / "shine-jobs-scraper-actor.json").read_text(encoding="utf-8")
        )
        for name in ("README.md", "llms.txt"):
            text = (ROOT / name).read_text(encoding="utf-8")
            self.assertNotIn("\u2014", text, name)
            self.assertNotIn("\u2013", text, name)
            self.assertNotIn("github.io", text, name)
        for name in ("agent-card.json", "agents.json"):
            text = (ROOT / name).read_text(encoding="utf-8")
            self.assertNotIn("github.io", text, name)
            self.assertNotIn("\u2013", text, name)
            self.assertNotIn("\u2014", text.replace(snapshot["title"], ""), name)
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        self.assertIn(PRODUCT_URL, readme)
        policy_files = ("README.md", "llms.txt", "agent-card.json", "agents.json")
        for name in policy_files:
            lowered = (ROOT / name).read_text(encoding="utf-8").lower()
            for forbidden in (
                "gumroad.com",
                "rapidapi.com",
                "api.market",
                "mcpize",
                "zyla",
                "apilayer",
                "apihub",
                "listingrail",
                "whop.com",
                "stripe.com",
                "paddle.com",
                "lemonsqueezy",
                "paypal",
            ):
                self.assertNotIn(forbidden, lowered, f"{forbidden} in {name}")

    # ---- JSON-RPC core ---------------------------------------------------------------------------------------------

    def test_send_message_search_completed(self):
        data = {"keyword": "  Data   Analyst ", "location": " Pune ", "maxResults": "10"}
        response = self.rpc("SendMessage", {"message": self.message(data=data)})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        self.assertEqual(len(task["artifacts"]), 1)
        artifact = task["artifacts"][0]
        payload = artifact["parts"][0]["data"]
        self.assertEqual(payload["skill"], "shine.search_jobs")
        self.assertEqual(payload["count"], len(FIXTURE_ROWS))
        self.assertEqual(payload["items"], FIXTURE_ROWS)
        self.assertEqual(payload["source"], PRODUCT_URL)
        expected = expected_input(keyword="Data Analyst", location="Pune", maxResults=10)
        self.assertEqual(payload["input"], expected)
        self.assertIn(PRODUCT_URL, artifact["parts"][1]["text"])
        self.assertEqual([m["role"] for m in task["history"]], ["ROLE_USER", "ROLE_AGENT"])
        self.assertEqual(task["status"]["message"]["role"], "ROLE_AGENT")
        self.assertEqual(self.last_actor_input(), expected)

    def test_send_message_text_intent(self):
        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Search Shine for data analyst jobs in Pune, maxResults 5")},
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "shine.search_jobs")
        self.assertEqual(
            self.last_actor_input(),
            expected_input(keyword="data analyst", location="Pune", maxResults=5),
        )

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Find 25 python developer jobs")},
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            expected_input(keyword="python developer", maxResults=25),
        )

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="List python jobs")},
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            expected_input(keyword="python"),
        )

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="keyword: java, location: Mumbai, maxResults 15")},
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            expected_input(keyword="java", location="Mumbai", maxResults=15),
        )

    def test_send_message_default_input(self):
        response = self.rpc("SendMessage", {"message": self.message(data={})})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "shine.search_jobs")
        self.assertEqual(self.last_actor_input(), DEFAULT_INPUT)

        response = self.rpc("SendMessage", {"message": self.message(text="List jobs")})
        self.assertNotIn("error", response)
        self.assertEqual(self.last_actor_input(), DEFAULT_INPUT)

    def test_location_only_defaults_keyword_and_proxy_input(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"location": "Pune"})})
        self.assertNotIn("error", response)
        self.assertEqual(self.last_actor_input(), expected_input(keyword="python", location="Pune"))

        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={
                        "searchUrls": ["https://www.shine.com/job-search/python-jobs"],
                        "maxResults": 5,
                    }
                )
            },
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            expected_input(searchUrls=["https://www.shine.com/job-search/python-jobs"], maxResults=5),
        )

        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={"keyword": "sales", "useResidentialProxy": True, "proxyCountry": "us"}
                )
            },
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            expected_input(keyword="sales", useResidentialProxy=True, proxyCountry="US"),
        )

    def test_send_message_summary_skill(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={
                        "skill": "shine.job_summary",
                        "keyword": "python",
                        "location": "Pune",
                        "maxResults": 25,
                    }
                )
            },
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        summary = payload["summary"]
        self.assertEqual(summary["job_count"], 4)
        self.assertEqual(summary["unique_job_count"], 4)
        self.assertEqual(summary["company_count"], 2)
        self.assertEqual(
            summary["by_company"],
            {"Acme Analytics": 2, "WHITE HORSE MANPOWER CONSULTANCY (P) LTD": 1},
        )
        self.assertEqual(summary["location_count"], 2)
        self.assertEqual(summary["by_location"], {"Pune": 2, "Bengaluru": 1})
        self.assertEqual(summary["experience_count"], 3)
        self.assertEqual(
            summary["by_experience"],
            {"1 to 3 Yrs": 1, "2 to 7 Yrs": 1, "5 to 10 Yrs": 1},
        )
        self.assertEqual(summary["posted_count"], 3)
        self.assertEqual(
            summary["by_posted"],
            {"1 month ago": 1, "2 months ago": 1, "3 weeks ago": 1},
        )
        self.assertEqual(summary["with_company_count"], 3)
        self.assertEqual(summary["with_location_count"], 3)
        self.assertEqual(summary["with_experience_count"], 3)
        self.assertEqual(summary["with_salary_count"], 2)
        self.assertEqual(summary["with_posted_count"], 3)
        self.assertEqual(summary["with_skills_count"], 3)
        self.assertEqual(summary["with_url_count"], 4)
        self.assertEqual(summary["skill_count"], 8)
        self.assertEqual(summary["total_skill_mentions"], 9)
        self.assertEqual(summary["average_skills_per_job"], 2.2)
        self.assertEqual(
            summary["top_skills"],
            {
                "python": 2,
                "artificial intelligence": 1,
                "langchain": 1,
                "llm": 1,
                "machine learning": 1,
                "power bi": 1,
                "sales": 1,
                "sql": 1,
            },
        )
        self.assertIn("returned rows", summary["note"])
        self.assertIn("no figure is estimated", summary["note"])
        text = task["artifacts"][0]["parts"][1]["text"]
        self.assertIn(
            "Summary of 4 job row(s) (4 unique job(s), 2 company(ies), 2 location(s), 8 distinct skill(s))",
            text,
        )
        self.assertIn("Top companies: Acme Analytics (2)", text)
        self.assertIn("Top locations: Pune (2)", text)
        self.assertIn("Top skills: python (2)", text)
        self.assertIn("Top experience: 1 to 3 Yrs (1)", text)
        self.assertIn("Salary text is present on 2 of 4 returned row(s).", text)
        self.assertIn(PRODUCT_URL, text)

    def test_send_message_summary_from_text(self):
        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Summarize Shine jobs for data analyst in Pune")},
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "shine.job_summary")
        self.assertEqual(
            self.last_actor_input(),
            expected_input(keyword="data analyst", location="Pune"),
        )

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Job stats for python developer in Bengaluru, maxResults 15")},
        )
        self.assertNotIn("error", response)
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "shine.job_summary")
        self.assertEqual(
            self.last_actor_input(),
            expected_input(keyword="python developer", location="Bengaluru", maxResults=15),
        )

    def test_accepts_wrapped_input_and_arguments(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={
                        "skill": "shine.search_jobs",
                        "input": {"keyword": "data analyst", "maxResults": 7},
                    }
                )
            },
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            expected_input(keyword="data analyst", maxResults=7),
        )

        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={"arguments": {"keyword": "python", "maxResults": "10"}}
                )
            },
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            expected_input(keyword="python", maxResults=10),
        )

    def test_invalid_params_errors(self):
        cases = [
            {"maxResults": -1},
            {"maxResults": 2001},
            {"maxResults": True},
            {"maxResults": 3.5},
            {"maxResults": "abc"},
            {"keyword": 123},
            {"keyword": "x" * 201},
            {"keyword": "bad\x00keyword"},
            {"location": 123},
            {"location": "x" * 121},
            {"searchUrls": 123},
            {"searchUrls": [123]},
            {"searchUrls": ["http://www.shine.com/job-search/python-jobs"]},
            {"searchUrls": ["https://example.com/job-search/python-jobs"]},
            {"searchUrls": ["x" * 501]},
            {"searchUrls": ["https://www.shine.com/job-search/python-jobs"] * 21},
            {"useResidentialProxy": "maybe"},
            {"proxyCountry": "IND"},
            {"proxyCountry": "1A"},
            {"proxyCountry": 12},
            {"unknown": 1},
            {"skill": "shine.nope"},
        ]
        for data in cases:
            response = self.rpc("SendMessage", {"message": self.message(data=data)})
            self.assertEqual(response["error"]["code"], -32602, data)
            self.assertEqual(response["error"]["data"][0]["reason"], "INVALID_PARAMS")

    def test_invalid_message_shapes(self):
        response = self.rpc("SendMessage", {})
        self.assertEqual(response["error"]["code"], -32602)
        response = self.rpc(
            "SendMessage", {"message": {"messageId": "m1", "role": "ROLE_AGENT", "parts": [{"text": "hi"}]}}
        )
        self.assertEqual(response["error"]["code"], -32602)
        response = self.rpc("SendMessage", {"message": {"messageId": "m2", "role": "ROLE_USER", "parts": []}})
        self.assertEqual(response["error"]["code"], -32602)

    def test_task_lifecycle_and_listing(self):
        context_id = "ctx-lifecycle-1"
        sent = self.rpc(
            "SendMessage",
            {"message": self.message(data={"maxResults": 3}, context_id=context_id)},
        )
        task = sent["result"]["task"]
        task_id = task["id"]
        got = self.rpc("GetTask", {"id": task_id})
        self.assertEqual(got["result"]["id"], task_id)
        self.assertEqual(got["result"]["contextId"], context_id)
        self.assertEqual(got["result"]["status"]["state"], "TASK_STATE_COMPLETED")
        listed = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 10, "includeArtifacts": False})
        result = listed["result"]
        self.assertEqual(result["totalSize"], 1)
        self.assertEqual(result["tasks"][0]["id"], task_id)
        self.assertNotIn("artifacts", result["tasks"][0])
        filtered = self.rpc("ListTasks", {"contextId": context_id, "status": "TASK_STATE_COMPLETED"})
        self.assertEqual(filtered["result"]["totalSize"], 1)
        filtered = self.rpc("ListTasks", {"contextId": context_id, "status": "TASK_STATE_FAILED"})
        self.assertEqual(filtered["result"]["totalSize"], 0)

    def test_get_and_cancel_unknown_and_terminal(self):
        missing = self.rpc("GetTask", {"id": "nope"})
        self.assertEqual(missing["error"]["code"], -32001)
        self.assertEqual(missing["error"]["data"][0]["reason"], "TASK_NOT_FOUND")
        cancel_missing = self.rpc("CancelTask", {"id": "nope"})
        self.assertEqual(cancel_missing["error"]["code"], -32001)
        sent = self.rpc("SendMessage", {"message": self.message(data={"maxResults": 3})})
        task_id = sent["result"]["task"]["id"]
        cancel_done = self.rpc("CancelTask", {"id": task_id})
        self.assertEqual(cancel_done["error"]["code"], -32002)
        self.assertEqual(cancel_done["error"]["data"][0]["reason"], "TASK_NOT_CANCELABLE")

    def test_unknown_method_and_unsupported_capabilities(self):
        response = self.rpc("NopeMethod", {})
        self.assertEqual(response["error"]["code"], -32601)
        for method in ("SendStreamingMessage", "SubscribeToTask", "GetExtendedAgentCard"):
            response = self.rpc(method, {})
            self.assertEqual(response["error"]["code"], -32004, method)
            self.assertEqual(response["error"]["data"][0]["reason"], "UNSUPPORTED_OPERATION")
        response = self.rpc("CreateTaskPushNotificationConfig", {})
        self.assertEqual(response["error"]["code"], -32003)

    def test_version_header(self):
        response = self.rpc("ListTasks", {}, headers={"A2A-Version": "0.3"})
        self.assertEqual(response["error"]["code"], -32009)
        response = self.rpc("ListTasks", {}, headers={"A2A-Version": "1.0"})
        self.assertNotIn("error", response)

    def test_return_immediately_and_cancel(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(data={"keyword": SLOW_KEYWORD, "maxResults": 3}),
                "configuration": {"returnImmediately": True},
            },
        )
        task = response["result"]["task"]
        task_id = task["id"]
        self.assertIn(task["status"]["state"], ("TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"))
        deadline = time.time() + 3
        while time.time() < deadline:
            with self.mock.lock:
                if self.mock.actor_inputs and self.mock.actor_inputs[-1].get("keyword") == SLOW_KEYWORD:
                    break
            time.sleep(0.01)
        canceled = self.rpc("CancelTask", {"id": task_id})
        self.assertEqual(canceled["result"]["status"]["state"], "TASK_STATE_CANCELED")
        deadline = time.time() + 3
        while time.time() < deadline and not self.mock.aborts:
            time.sleep(0.01)
        self.assertTrue(self.mock.aborts)
        got = self.rpc("GetTask", {"id": task_id})
        self.assertEqual(got["result"]["status"]["state"], "TASK_STATE_CANCELED")

    def test_return_immediately_completes(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(data={"maxResults": 4}),
                "configuration": {"returnImmediately": True},
            },
        )
        task_id = response["result"]["task"]["id"]
        deadline = time.time() + 3
        state = None
        got = None
        while time.time() < deadline:
            got = self.rpc("GetTask", {"id": task_id})
            state = got["result"]["status"]["state"]
            if state in ("TASK_STATE_COMPLETED", "TASK_STATE_FAILED"):
                break
            time.sleep(0.02)
        self.assertEqual(state, "TASK_STATE_COMPLETED")
        self.assertEqual(got["result"]["artifacts"][0]["parts"][0]["data"]["count"], len(FIXTURE_ROWS))

    def test_actor_failure_becomes_failed_task(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"keyword": FAILURE_KEYWORD})})
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("FAILED", task["status"]["message"]["parts"][0]["text"])
        self.assertEqual(task["artifacts"], [])

    def test_empty_actor_run_completes_with_zero_rows(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"keyword": EMPTY_KEYWORD})})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["count"], 0)
        self.assertEqual(payload["items"], [])
        self.assertTrue(payload["runId"])
        self.assertIn("Pushed 0", payload["note"])
        text = task["artifacts"][0]["parts"][1]["text"]
        self.assertIn("no job rows", text)
        self.assertIn(PRODUCT_URL, text)

        response = self.rpc(
            "SendMessage",
            {"message": self.message(data={"skill": "shine.job_summary", "keyword": EMPTY_KEYWORD})},
        )
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["summary"]["job_count"], 0)
        self.assertEqual(payload["items"], [])

    def test_marker_row_run_completes_with_zero_rows(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"keyword": MARKER_KEYWORD})})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["count"], 0)
        self.assertEqual(payload["items"], [])
        self.assertIn("found no results", payload["note"])

    def test_json_rpc_protocol_errors(self):
        status, _, body = request(self.base + "/a2a", "POST", raw="{not json")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["error"]["code"], -32700)
        status, _, body = request(self.base + "/a2a", "POST", {"jsonrpc": "1.0", "id": 1, "method": "ListTasks"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["error"]["code"], -32600)
        status, _, body = request(self.base + "/a2a", "POST", [])
        self.assertEqual(json.loads(body)["error"]["code"], -32600)

    def test_batch_requests(self):
        batch = [
            {"jsonrpc": "2.0", "id": 1, "method": "ListTasks", "params": {"pageSize": 5}},
            {"jsonrpc": "2.0", "id": 2, "method": "GetTask", "params": {"id": "missing"}},
        ]
        status, _, body = request(self.base + "/a2a", "POST", batch)
        self.assertEqual(status, 200)
        results = json.loads(body)
        self.assertEqual(len(results), 2)
        self.assertIn("result", results[0])
        self.assertEqual(results[1]["error"]["code"], -32001)

    def test_notification_returns_no_content(self):
        status, _, body = request(
            self.base + "/a2a",
            "POST",
            {"jsonrpc": "2.0", "method": "ListTasks", "params": {}},
        )
        self.assertEqual(status, 204)
        self.assertEqual(body, b"")

    def test_task_history_length_and_pagination(self):
        context_id = "ctx-page-1"
        ids = []
        for idx in range(3):
            sent = self.rpc(
                "SendMessage",
                {
                    "message": self.message(
                        data={"maxResults": idx + 1}, context_id=context_id
                    )
                },
            )
            ids.append(sent["result"]["task"]["id"])
        page1 = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 2})
        self.assertEqual(len(page1["result"]["tasks"]), 2)
        self.assertEqual(page1["result"]["totalSize"], 3)
        self.assertTrue(page1["result"]["nextPageToken"])
        page2 = self.rpc(
            "ListTasks", {"contextId": context_id, "pageSize": 2, "pageToken": page1["result"]["nextPageToken"]}
        )
        self.assertEqual(len(page2["result"]["tasks"]), 1)
        self.assertEqual(page2["result"]["nextPageToken"], "")
        got = self.rpc("GetTask", {"id": ids[0], "historyLength": 1})
        self.assertEqual(len(got["result"]["history"]), 1)
        got = self.rpc("GetTask", {"id": ids[0], "historyLength": 0})
        self.assertNotIn("history", got["result"])


class AuthAndConfigTests(unittest.TestCase):
    def setUp(self):
        self.mock = MockApify(("127.0.0.1", 0))
        self.mock_thread = threading.Thread(target=self.mock.serve_forever, daemon=True)
        self.mock_thread.start()
        self.mock_url = f"http://127.0.0.1:{self.mock.server_address[1]}"
        self.httpds = []

    def tearDown(self):
        for httpd in self.httpds:
            httpd.shutdown()
            httpd.server_close()
        self.mock.shutdown()
        self.mock.server_close()

    def make_server(self, token="test-token", bearer_token=""):
        client = server.ApifyClient(
            token=token,
            base_url=self.mock_url,
            actor="benthepythondev~shine-jobs-scraper",
            timeout=5,
            poll_interval=0.01,
        )
        httpd = server.create_server("127.0.0.1", 0, client=client, public_url="", bearer_token=bearer_token)
        self.httpds.append(httpd)
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        return httpd, f"http://127.0.0.1:{httpd.server_address[1]}"

    def test_bearer_token_protects_rpc_and_card_declares_scheme(self):
        httpd, base = self.make_server(bearer_token="s3cret")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"maxResults": 3}}]}
        payload = {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        status, _, _ = request(base + "/a2a", "POST", payload)
        self.assertEqual(status, 401)
        status, _, _ = request(base + "/a2a", "POST", payload, {"Authorization": "Bearer wrong"})
        self.assertEqual(status, 401)
        status, _, body = request(base + "/a2a", "POST", payload, {"Authorization": "Bearer s3cret"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["result"]["task"]["status"]["state"], "TASK_STATE_COMPLETED")
        status, _, card_body = request(base + "/.well-known/agent-card.json")
        self.assertEqual(status, 200)
        card = json.loads(card_body)
        self.assertIn("bearerAuth", card["securitySchemes"])
        self.assertEqual(card["securitySchemes"]["bearerAuth"]["httpAuthSecurityScheme"]["scheme"], "Bearer")
        self.assertEqual(card["securityRequirements"], [{"schemes": {"bearerAuth": {"list": []}}}])

    def test_missing_apify_token_fails_task_with_actionable_message(self):
        _, base = self.make_server(token="")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"maxResults": 3}}]}
        status, _, body = request(
            base + "/a2a", "POST", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        )
        self.assertEqual(status, 200)
        task = json.loads(body)["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("APIFY_TOKEN", task["status"]["message"]["parts"][0]["text"])

    def test_bad_apify_token_is_failed_not_crash(self):
        _, base = self.make_server(token="wrong-token")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"maxResults": 3}}]}
        status, _, body = request(
            base + "/a2a", "POST", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        )
        self.assertEqual(status, 200)
        task = json.loads(body)["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("401", task["status"]["message"]["parts"][0]["text"])


class HelperTests(unittest.TestCase):
    def test_build_actor_input_defaults_and_validation(self):
        self.assertEqual(server.build_actor_input({}), DEFAULT_INPUT)
        self.assertEqual(
            server.build_actor_input({"keyword": "  Data   Analyst ", "location": "  Pune  ", "maxResults": "10"}),
            expected_input(keyword="Data Analyst", location="Pune", maxResults=10),
        )
        self.assertEqual(
            server.build_actor_input({"keyword": None, "location": None, "maxResults": None}),
            DEFAULT_INPUT,
        )
        self.assertEqual(server.build_actor_input({"keyword": ""}), DEFAULT_INPUT)
        self.assertEqual(server.build_actor_input({"keyword": "   "}), DEFAULT_INPUT)
        self.assertEqual(
            server.build_actor_input({"location": "Pune"}),
            expected_input(keyword="python", location="Pune"),
        )
        self.assertEqual(
            server.build_actor_input({"searchUrls": ["https://www.shine.com/job-search/python-jobs"], "maxResults": 5}),
            expected_input(searchUrls=["https://www.shine.com/job-search/python-jobs"], maxResults=5),
        )
        self.assertEqual(
            server.build_actor_input({"searchUrls": "https://www.shine.com/job-search/python-jobs"}),
            expected_input(searchUrls=["https://www.shine.com/job-search/python-jobs"]),
        )
        self.assertEqual(server.build_actor_input({"searchUrls": []}), DEFAULT_INPUT)
        self.assertEqual(
            server.build_actor_input({"keyword": "sales", "useResidentialProxy": "true", "proxyCountry": "us"}),
            expected_input(keyword="sales", useResidentialProxy=True, proxyCountry="US"),
        )
        self.assertEqual(server.build_actor_input({"keyword": "x" * 200})["keyword"], "x" * 200)
        for bad in (
            {"maxResults": -1},
            {"maxResults": 2001},
            {"maxResults": True},
            {"maxResults": 3.5},
            {"maxResults": "abc"},
            {"keyword": 123},
            {"keyword": ["python"]},
            {"keyword": "x" * 201},
            {"keyword": "bad\x00keyword"},
            {"location": 123},
            {"location": "x" * 121},
            {"location": "bad\x00place"},
            {"searchUrls": 123},
            {"searchUrls": [123]},
            {"searchUrls": ["http://www.shine.com/job-search/python-jobs"]},
            {"searchUrls": ["https://example.com/job-search/python-jobs"]},
            {"searchUrls": ["x" * 501]},
            {"searchUrls": ["https://www.shine.com/job-search/python-jobs"] * 21},
            {"useResidentialProxy": "maybe"},
            {"proxyCountry": "IND"},
            {"proxyCountry": "1A"},
            {"proxyCountry": 12},
            {"unknown": 1},
        ):
            with self.assertRaises(server.InvalidParams):
                server.build_actor_input(bad)

    def test_parse_text_extracts_terms_and_limits(self):
        self.assertEqual(
            server._parse_text("Search Shine for data analyst jobs in Pune, maxResults 5"),
            {"keyword": "data analyst", "location": "Pune", "maxResults": 5},
        )
        self.assertEqual(
            server._parse_text("Find 25 python developer jobs"),
            {"keyword": "python developer", "maxResults": 25},
        )
        self.assertEqual(
            server._parse_text("Find 10 python developer jobs in Bangalore"),
            {"keyword": "python developer", "location": "Bangalore", "maxResults": 10},
        )
        self.assertEqual(
            server._parse_text("Top 5 devops jobs"),
            {"keyword": "devops", "maxResults": 5},
        )
        self.assertEqual(
            server._parse_text("keyword: java, location: Mumbai, maxResults 15"),
            {"keyword": "java", "location": "Mumbai", "maxResults": 15},
        )
        self.assertEqual(server._parse_text("List python jobs"), {"keyword": "python"})
        self.assertEqual(
            server._parse_text("Use residential proxy for sales jobs in Delhi"),
            {"keyword": "sales", "location": "Delhi", "useResidentialProxy": True},
        )
        self.assertEqual(server._parse_text("List jobs"), {})
        self.assertEqual(server._parse_text("Search Shine"), {})
        self.assertEqual(server._parse_text("Summarize Shine jobs for data analyst in Pune"), {
            "keyword": "data analyst",
            "location": "Pune",
        })

    def test_wants_summary(self):
        self.assertTrue(server._wants_summary("Summarize Shine jobs for data analyst in Pune"))
        self.assertTrue(server._wants_summary("Job stats for python developer"))
        self.assertTrue(server._wants_summary("What is the company breakdown?"))
        self.assertTrue(server._wants_summary("How many jobs came back?"))
        self.assertTrue(server._wants_summary("Show skill demand"))
        self.assertFalse(server._wants_summary("Find python jobs in Pune"))
        self.assertFalse(server._wants_summary("Search Shine for data analyst jobs"))

    def test_summarize_jobs_handles_empty_and_malformed_rows(self):
        summary = server.summarize_jobs([{"status": "no_results", "message": "no rows"}])
        self.assertEqual(summary["job_count"], 0)
        self.assertEqual(summary["unique_job_count"], 0)
        self.assertEqual(summary["company_count"], 0)
        self.assertEqual(summary["by_company"], {})
        self.assertEqual(summary["location_count"], 0)
        self.assertEqual(summary["by_location"], {})
        self.assertEqual(summary["experience_count"], 0)
        self.assertEqual(summary["by_experience"], {})
        self.assertEqual(summary["posted_count"], 0)
        self.assertEqual(summary["by_posted"], {})
        self.assertEqual(summary["skill_count"], 0)
        self.assertEqual(summary["top_skills"], {})
        self.assertEqual(summary["total_skill_mentions"], 0)
        self.assertIsNone(summary["average_skills_per_job"])
        self.assertEqual(summary["with_company_count"], 0)
        self.assertEqual(summary["with_location_count"], 0)
        self.assertEqual(summary["with_experience_count"], 0)
        self.assertEqual(summary["with_salary_count"], 0)
        self.assertEqual(summary["with_posted_count"], 0)
        self.assertEqual(summary["with_skills_count"], 0)
        self.assertEqual(summary["with_url_count"], 0)

        summary = server.summarize_jobs(
            [
                "not a row",
                {"status": "no_results", "message": "x"},
                {
                    "job_id": "A1",
                    "title": "Alpha",
                    "company": "Acme",
                    "location": "Pune",
                    "experience": "1 to 3 Yrs",
                    "posted": "1 day ago",
                    "salary": "5 LPA",
                    "skills": ["Python", "SQL"],
                    "url": "https://www.shine.com/jobs/a/1/A1",
                },
                {
                    "job_id": "B2",
                    "company": "",
                    "location": None,
                    "skills": "not-a-list",
                    "url": "https://www.shine.com/jobs/b/2/B2",
                },
                {
                    "job_id": "a1",
                    "company": "Acme",
                    "location": "Pune",
                    "skills": ["python", "python", "Excel"],
                },
                {"title": "No id or url"},
            ]
        )
        self.assertEqual(summary["job_count"], 3)
        self.assertEqual(summary["unique_job_count"], 2)
        self.assertEqual(summary["company_count"], 1)
        self.assertEqual(summary["by_company"], {"Acme": 2})
        self.assertEqual(summary["location_count"], 1)
        self.assertEqual(summary["by_location"], {"Pune": 2})
        self.assertEqual(summary["by_experience"], {"1 to 3 Yrs": 1})
        self.assertEqual(summary["by_posted"], {"1 day ago": 1})
        self.assertEqual(summary["skill_count"], 3)
        self.assertEqual(summary["top_skills"], {"python": 2, "excel": 1, "sql": 1})
        self.assertEqual(summary["total_skill_mentions"], 4)
        self.assertEqual(summary["average_skills_per_job"], 1.3)
        self.assertEqual(summary["with_company_count"], 2)
        self.assertEqual(summary["with_location_count"], 2)
        self.assertEqual(summary["with_experience_count"], 1)
        self.assertEqual(summary["with_salary_count"], 1)
        self.assertEqual(summary["with_posted_count"], 1)
        self.assertEqual(summary["with_skills_count"], 2)
        self.assertEqual(summary["with_url_count"], 2)

    def test_job_rows_drops_markers_and_empty_rows(self):
        rows = server._job_rows(
            [
                {"status": "no_results", "message": "x"},
                "bad",
                {"job_id": "a1"},
                {"job_id": "  ", "url": "  "},
                {"title": "no id"},
                {"url": " https://www.shine.com/jobs/x/1/123456 "},
            ]
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["job_id"], "a1")
        self.assertEqual(rows[1]["url"], " https://www.shine.com/jobs/x/1/123456 ")

    def test_validate_card(self):
        card = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        self.assertEqual(generate_card.validate_card(card), [])
        broken = json.loads(json.dumps(card))
        broken["supportedInterfaces"][0]["protocolBinding"] = "REST"
        broken["skills"] = []
        errors = generate_card.validate_card(broken)
        self.assertTrue(any("protocolBinding" in e for e in errors))
        self.assertTrue(any("skills" in e for e in errors))


if __name__ == "__main__":
    unittest.main()
