"""
DiffBuilder — programmatic unified diff construction from replacement blocks.

The core problem with asking Claude to output a unified diff:
  Claude counts context lines by eye.
  Off-by-one errors are the most common failure mode (wrong hunk header).
  Context-line mismatches happen when Claude's remembered file differs from
  the actual checked-out version (different whitespace, different base).
  Git rejects any patch where the counts or context are wrong.

The fix:
  Ask Claude for replacement blocks (old_content → new_content) instead.
  DiffBuilder reads the real file from disk, locates old_content, applies
  the replacement in memory, then calls difflib.unified_diff() to compute
  the patch. difflib counts every line correctly — it generates the unified
  diff format directly from the string comparison result.

  Claude's only job: produce exact text to find and exact text to replace.
  No line counting. No context arithmetic. No patch formatting.

Usage:
  blocks = [
      ReplacementBlock(
          file_path="src/main/java/com/checkout/order/service/OrderService.java",
          old_content="    private void validateInventory(UUID productId, int quantity) {\\n"
                      "        // old implementation\\n"
                      "    }",
          new_content="    private void validateInventoryBatch(List<UUID> productIds) {\\n"
                      "        // new batch implementation\\n"
                      "    }",
      )
  ]
  builder = DiffBuilder(repo_path="/tmp/parp-repos/order-service")
  patch = builder.build(blocks)
  # patch.unified_diff_text is a valid unified diff, ready for git apply
"""
from __future__ import annotations

import difflib
import logging
import re
from dataclasses import dataclass, field
from pathlib import Path

logger = logging.getLogger(__name__)


class DiffBuildError(Exception):
    """
    Raised when DiffBuilder cannot locate old_content in the target file.

    The error message includes the first 300 characters of old_content to
    make it easy to feed back to Claude as a self-correction prompt.
    """


@dataclass
class ReplacementBlock:
    """
    One logical change: replace old_content with new_content in file_path.

    file_path is relative to the repo root.
    old_content must be present verbatim (or near-verbatim) in the file.
    new_content is what replaces it.
    """
    file_path: str    # relative to repo root
    old_content: str  # exact text to find (anchor)
    new_content: str  # text that replaces it


@dataclass
class BuiltPatch:
    """
    Result of DiffBuilder.build().

    unified_diff_text is a complete, multi-file unified diff string.
    Write it to a .patch file and pass directly to `git apply`.
    """
    unified_diff_text: str
    files_changed: list[str] = field(default_factory=list)


class DiffBuilder:
    """
    Converts replacement blocks into a valid unified diff using difflib.

    difflib.unified_diff() generates the @@ hunk headers by computing the
    actual line differences — it never miscounts because it derives counts
    from the comparison result itself, not from a human (or LLM) estimating them.

    DiffBuilder has zero dependencies on LLM clients, AWS, Slack, or Jira.
    It is a pure file-manipulation utility.
    """

    def __init__(self, repo_path: str) -> None:
        self._repo_path = Path(repo_path)

    def build(self, blocks: list[ReplacementBlock]) -> BuiltPatch:
        """
        Convert a list of replacement blocks into a single unified diff.

        Phase 1 — apply all blocks to compute each file's final state.
          Blocks are applied in order. Each block sees the file after all
          previous blocks for that file were applied.

        Phase 2 — emit ONE unified diff per file (original → final).
          difflib compares the on-disk original against the fully-modified
          final state and produces one ---/+++ header with all hunks merged.

        Raises:
            DiffBuildError: if old_content cannot be found in the target file.
        """
        original_file_state: dict[str, str] = {}
        current_file_state: dict[str, str] = {}

        for block in blocks:
            logger.info(
                "diff_builder.processing_block file=%s old_chars=%d new_chars=%d",
                block.file_path, len(block.old_content), len(block.new_content),
            )

            if block.file_path not in current_file_state:
                file_path = self._repo_path / block.file_path
                if not file_path.exists():
                    raise DiffBuildError(
                        f"File not found: {file_path}\n"
                        f"Verify that file_path is relative to the repo root "
                        f"({self._repo_path}) and the file exists on disk."
                    )
                disk_content = file_path.read_text(encoding="utf-8", errors="ignore")
                original_file_state[block.file_path] = disk_content
                current_file_state[block.file_path] = disk_content

            current_file_state[block.file_path] = self._apply_replacement(
                current_file_state[block.file_path], block
            )

        all_diff_lines: list[str] = []
        files_changed: list[str] = []

        for file_path, final_text in current_file_state.items():
            original_text = original_file_state[file_path]

            if original_text == final_text:
                logger.info("diff_builder.no_change file=%s", file_path)
                continue

            original_lines = original_text.splitlines(keepends=True)
            final_lines = final_text.splitlines(keepends=True)

            diff_generator = difflib.unified_diff(
                original_lines, final_lines,
                fromfile=f"a/{file_path}", tofile=f"b/{file_path}",
                lineterm="\n", n=3,
            )

            diff_lines = list(diff_generator)
            if diff_lines and not diff_lines[-1].endswith("\n"):
                diff_lines[-1] = diff_lines[-1] + "\n"

            all_diff_lines.extend(diff_lines)
            files_changed.append(file_path)

        unified_diff_text = "".join(all_diff_lines)
        logger.info(
            "diff_builder.complete files=%d patch_lines=%d",
            len(files_changed), len(unified_diff_text.splitlines()),
        )
        return BuiltPatch(unified_diff_text=unified_diff_text, files_changed=files_changed)

    def _apply_replacement(self, original_text: str, block: ReplacementBlock) -> str:
        """
        Locate old_content in original_text and replace with new_content.

        Strategy 1: exact verbatim match.
        Strategy 2: whitespace-normalized line-by-line match.
        Raises DiffBuildError if neither strategy succeeds.
        """
        if not block.old_content.strip():
            raise DiffBuildError(
                f"old_content for {block.file_path} is empty or whitespace-only."
            )

        if block.old_content in original_text:
            logger.info("diff_builder.match=exact file=%s", block.file_path)
            count = original_text.count(block.old_content)
            if count > 1:
                logger.warning(
                    "diff_builder.duplicate_old_content file=%s count=%d — replacing first only",
                    block.file_path, count,
                )
            return original_text.replace(block.old_content, block.new_content, 1)

        logger.warning("diff_builder.exact_match_failed file=%s — trying normalized match", block.file_path)
        original_span = self._find_span_by_normalized_lines(original_text, block.old_content)
        if original_span is not None:
            logger.warning("diff_builder.match=normalized file=%s", block.file_path)
            return original_text.replace(original_span, block.new_content, 1)

        raise DiffBuildError(
            f"Could not locate old_content in {block.file_path}.\n\n"
            f"old_content preview (first 300 chars):\n{block.old_content[:300]}\n\n"
            f"Likely causes:\n"
            f"  1. The context Claude used is from a different version of the file.\n"
            f"  2. old_content has different whitespace than the actual file.\n"
            f"  3. The file was already modified by a previous block in this run.\n\n"
            f"Fix: provide old_content that matches the current file exactly."
        )

    def _find_span_by_normalized_lines(self, original_text: str, old_content: str) -> str | None:
        """
        Find the substring in original_text that matches old_content when both
        are compared line-by-line with leading/trailing whitespace stripped.
        Returns the original substring (preserving original whitespace) or None.
        """
        pattern_lines = [line.strip() for line in old_content.splitlines() if line.strip()]
        if not pattern_lines:
            return None

        original_lines = original_text.splitlines()
        first_pattern_line = pattern_lines[0]

        for start_index, original_line in enumerate(original_lines):
            if original_line.strip() != first_pattern_line:
                continue

            end_index = start_index
            pattern_index = 1

            for lookahead_index in range(start_index + 1, len(original_lines)):
                if pattern_index >= len(pattern_lines):
                    break
                lookahead_stripped = original_lines[lookahead_index].strip()
                if not lookahead_stripped:
                    continue
                if lookahead_stripped == pattern_lines[pattern_index]:
                    end_index = lookahead_index
                    pattern_index += 1
                else:
                    break

            if pattern_index == len(pattern_lines):
                return "\n".join(original_lines[start_index: end_index + 1])

        return None


def _normalize_whitespace(text: str) -> str:
    """Collapse runs of whitespace — used for diagnostic logging only."""
    return re.sub(r"\s+", " ", text).strip()
