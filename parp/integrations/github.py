"""PyGithub wrapper — async-compatible via asyncio.to_thread."""
from __future__ import annotations

import asyncio
import logging
from typing import Any

from parp.config import get_settings

logger = logging.getLogger(__name__)


class GitHubClient:
    """
    Async-compatible wrapper around PyGithub (a synchronous SDK).

    PyGithub has no native async support. Every method that calls the GitHub API
    is wrapped in asyncio.to_thread() so the event loop stays free — uvicorn can
    handle Slack webhooks and the SQS consumer can poll while GitHub API calls run
    in the thread pool.

    Used for:
      - create_pull_request: Stage 5 opens the PR, assigns reviewer, adds labels
      - get_pr_changed_files: GitHub webhook handler uses this to identify what to re-index
      - get_commit_changed_files: nightly REINDEX_DELTA uses this for direct push detection

    Callers use await directly — the to_thread() wrapping happens inside each method.
    Do NOT wrap calls to this class in another asyncio.to_thread() at the call site.

    Java equivalent: a @Repository that wraps a synchronous GitHub REST client,
    each method submitted via CompletableFuture.supplyAsync() to keep the caller async.
    """

    def __init__(self) -> None:
        self._cfg = get_settings()
        from github import Github
        self._gh = Github(self._cfg.github_token)

    def _get_repo(self, repo_name: str):
        return self._gh.get_repo(f"{self._cfg.github_org}/{repo_name}")

    async def create_pull_request(
        self,
        repo_name: str,
        title: str,
        body: str,
        head_branch: str,
        base_branch: str = "main",
        assignee_login: str | None = None,
        labels: list[str] | None = None,
    ) -> str:
        def _create():
            repo = self._get_repo(repo_name)
            try:
                pr = repo.create_pull(
                    title=title,
                    body=body,
                    head=head_branch,
                    base=base_branch,
                )
                if assignee_login:
                    try:
                        user = self._gh.get_user(assignee_login)
                        pr.add_to_assignees(user)
                    except Exception:
                        logger.warning("github.assignee_not_found login=%s", assignee_login)
                if labels:
                    pr.add_to_labels(*labels)
                logger.info("github.pr_created url=%s", pr.html_url)
                return pr.html_url

            except Exception as create_error:
                # GitHub returns 422 when a PR for this branch already exists.
                # That means a previous run already opened it — find and return it
                # rather than failing the whole pipeline.
                # Java equivalent: catching a DataIntegrityViolationException and
                # querying for the existing record instead of re-inserting.
                error_message = str(create_error).lower()
                if "already exists" in error_message or "422" in error_message:
                    open_prs = repo.get_pulls(state="open", head=f"{self._cfg.github_org}:{head_branch}")
                    for existing_pr in open_prs:
                        logger.info("github.pr_already_exists url=%s", existing_pr.html_url)
                        return existing_pr.html_url
                raise

        pr_url = await asyncio.to_thread(_create)
        return pr_url

    async def get_pr_changed_files(self, repo_name: str, pr_number: int) -> list[str]:
        def _get():
            repo = self._get_repo(repo_name)
            pr = repo.get_pull(pr_number)
            return [f.filename for f in pr.get_files()]

        return await asyncio.to_thread(_get)

    async def get_commit_changed_files(self, repo_name: str, commit_sha: str) -> list[str]:
        def _get():
            repo = self._get_repo(repo_name)
            commit = repo.get_commit(commit_sha)
            return [f.filename for f in commit.files]

        return await asyncio.to_thread(_get)


_github_client: GitHubClient | None = None


def get_github_client() -> GitHubClient:
    global _github_client
    if _github_client is None:
        _github_client = GitHubClient()
    return _github_client
