import os
import asyncio
from collections import deque
from dataclasses import dataclass
from time import monotonic
from typing import Final, Any

from aiohttp import ClientSession, ClientTimeout
from aiochclient import ChClient

GITHUB_API_BASE_URL: Final[str] = "https://api.github.com"


@dataclass
class RepositoryAuthorCommitsNum:
    author: str
    commits_num: int


@dataclass
class Repository:
    name: str
    owner: str
    position: int
    stars: int
    watchers: int
    forks: int
    language: str
    authors_commits_num_today: list[RepositoryAuthorCommitsNum]


class _RateLimiter:
    """Простой лимитер запросов в секунду (RPS) на основе скользящего окна в 1 секунду.
    Потокобезопасность обеспечивается asyncio.Lock; события хранятся в deque.
    """

    def __init__(self, rps: int):
        self._rps = max(1, int(rps))
        self._lock = asyncio.Lock()
        self._events: deque[float] = deque()

    async def acquire(self):
        while True:
            async with self._lock:
                now = monotonic()
                while self._events and now - self._events[0] >= 1.0:
                    self._events.popleft()
                if len(self._events) < self._rps:
                    self._events.append(now)
                    return
                sleep_for = max(0.0, 1.0 - (now - self._events[0]))
            await asyncio.sleep(sleep_for)


class GithubReposScrapper:
    """Асинхронный сборщик GitHub-репозиториев.

    Возможности:
    - Получает топовые репозитории по звёздам;
    - Для каждого репозитория асинхронно получает коммиты за последние 24 часа;
    - Ограничивает MCR и RPS;
    - Сохраняет результаты в ClickHouse батчами через aiochclient.
    """
    def __init__(self, access_token: str):
        timeout = ClientTimeout(total=30)
        self._session = ClientSession(
            headers={
                "Accept": "application/vnd.github.v3+json",
                "Authorization": f"Bearer {access_token}",
            },
            timeout=timeout,
        )
        max_concurrent = int(os.getenv("GITHUB_MCR", "10"))
        rps = int(os.getenv("GITHUB_RPS", "5"))
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._rate_limiter = _RateLimiter(rps)

    async def _make_request(self, endpoint: str, method: str = "GET", params: dict[str, Any] | None = None) -> Any:
        await self._rate_limiter.acquire()
        async with self._semaphore:
            async with self._session.request(method, f"{GITHUB_API_BASE_URL}/{endpoint}", params=params) as response:
                if response.status >= 400:
                    text = await response.text()
                    raise RuntimeError(f"GitHub API error {response.status} for {endpoint}: {text}")
                return await response.json()

    async def _get_top_repositories(self, limit: int = 100) -> list[dict[str, Any]]:
        """https://docs.github.com/en/rest/search/search?apiVersion=2022-11-28#search-repositories"""
        data = await self._make_request(
            endpoint="search/repositories",
            params={"q": "stars:>1", "sort": "stars", "order": "desc", "per_page": limit},
        )
        return data["items"]

    async def _get_repository_commits(self, owner: str, repo: str) -> list[dict[str, Any]]:
        """https://docs.github.com/en/rest/commits/commits?apiVersion=2022-11-28#list-commits"""
        from datetime import datetime, timedelta, timezone

        since = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
        page = 1
        per_page = 100
        commits: list[dict[str, Any]] = []
        while True:
            data = await self._make_request(
                endpoint=f"repos/{owner}/{repo}/commits",
                params={"since": since, "per_page": per_page, "page": page},
            )
            if not isinstance(data, list):
                break
            commits.extend(data)
            if len(data) < per_page:
                break
            page += 1
        return commits

    async def get_repositories(self) -> list[Repository]:
        repos_json = await self._get_top_repositories(limit=int(os.getenv("TOP_REPOS_LIMIT", "100")))

        ch_host = os.getenv("CH_HOST", "localhost")
        ch_port = int(os.getenv("CH_PORT", "8123"))
        ch_user = os.getenv("CH_USER", "default")
        ch_password = os.getenv("CH_PASSWORD", "")
        ch_db = os.getenv("CH_DB", "test")
        ch_url = f"http://{ch_host}:{ch_port}"
        ch = ChClient(self._session, url=ch_url, database=ch_db, user=ch_user, password=ch_password)

        batch_size = int(os.getenv("CH_BATCH_SIZE", "100"))

        async def process_repo(idx_repo_pair: tuple[int, dict[str, Any]]):
            idx, r = idx_repo_pair
            owner = r["owner"]["login"]
            name = r["name"]
            commits = await self._get_repository_commits(owner, name)
            counts: dict[str, int] = {}
            for c in commits:
                author = c.get("author", {}) or {}
                login = author.get("login")
                if not login:
                    login = ((c.get("commit") or {}).get("author") or {}).get("name") or "unknown"
                counts[login] = counts.get(login, 0) + 1
            authors = [RepositoryAuthorCommitsNum(author=k, commits_num=v) for k, v in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))]
            repo_obj = Repository(
                name=name,
                owner=owner,
                position=idx + 1,
                stars=int(r.get("stargazers_count", 0)),
                watchers=int(r.get("watchers_count", 0)),
                forks=int(r.get("forks_count", 0)),
                language=r.get("language") or "",
                authors_commits_num_today=authors,
            )
            return repo_obj

        repos = await asyncio.gather(*[process_repo((i, r)) for i, r in enumerate(repos_json)])

        from datetime import datetime, date, timezone
        now_dt = datetime.now(timezone.utc)
        today = date.today()

        # repositories
        repo_rows = [(r.name, r.owner, r.stars, r.watchers, r.forks, r.language, now_dt) for r in repos]
        # positions
        pos_rows = [(today, f"{r.owner}/{r.name}", r.position) for r in repos]
        # authors commits
        ac_rows = []
        for r in repos:
            repo_name = f"{r.owner}/{r.name}"
            for ac in r.authors_commits_num_today:
                ac_rows.append((today, repo_name, ac.author, ac.commits_num))

        async def _batched_insert(query: str, rows: list[tuple]):
            for i in range(0, len(rows), batch_size):
                chunk = rows[i : i + batch_size]
                if not chunk:
                    continue
                await ch.execute(query, chunk)

        try:
            if repo_rows:
                await _batched_insert(f"INSERT INTO {ch_db}.repositories VALUES", repo_rows)
            if pos_rows:
                await _batched_insert(f"INSERT INTO {ch_db}.repositories_positions VALUES", pos_rows)
            if ac_rows:
                await _batched_insert(f"INSERT INTO {ch_db}.repositories_authors_commits VALUES", ac_rows)
        except Exception as e:
            raise e

        return repos

    async def close(self):
        await self._session.close()
