"""
Tree-sitter Java AST parser.

tree-sitter converts raw Java source text into a structured parse tree.
No compilation needed — it works on any .java file in milliseconds.

What this gives PARP over regex/grep:
  - Exact method body boundaries (brace counting is ambiguous with strings/comments)
  - Precise line numbers for every node
  - Call graph extraction: what does generateOrder() call?
  - N+1 detection: is a repository method called inside a for/while loop?
  - Caller graph: what controllers call this service method?

All parsing is CPU work — no I/O, no await. Wrap in asyncio.to_thread() if
called from an async context to avoid blocking the event loop.

Install:
  pip install tree-sitter tree-sitter-java

Falls back to regex extraction if tree-sitter is not installed.

TODO: Make this parser language-agnostic so PARP can fix bugs in any service,
not just Java ones (e.g. Ruby on Rails, Python, Go microservices).

What needs to change:
  1. Replace JavaASTParser with one parser class per language:
       JavaASTParser, PythonASTParser, RubyASTParser, GoASTParser
     Each class installs its own tree-sitter package:
       tree-sitter-java, tree-sitter-python, tree-sitter-ruby, tree-sitter-go

  2. Tree-sitter queries are language-specific — every language has different
     grammar node names. Examples:
       Java:   (method_declaration ...) (for_statement ...)
       Python: (function_definition ...) (for_statement ...)
       Ruby:   (method ...) (for ...)
       Go:     (function_declaration ...) (for_statement ...)
     Each parser class owns its own queries.

  3. Replace _find_class_file() with a language-aware file finder:
       Java   → rglob("ClassName.java")
       Python → rglob("module_name.py")
       Ruby   → rglob("class_name.rb")
       Go     → rglob("*.go") + filter by func name

  4. Add a factory function that reads the "language" field already stored in
     SSM /parp/config/services and returns the right parser:
       def get_parser_for_language(language: str) -> ASTParser:
           if language == "java":   return JavaASTParser()
           if language == "python": return PythonASTParser()
           if language == "ruby":   return RubyASTParser()
           raise UnsupportedLanguageError(language)

  5. All callers (ast_retriever.py) call get_parser_for_language(service_config.language)
     instead of get_java_parser() — no other file needs to change.

The SSM "language" field is already in place and already being loaded.
The extension point is ready — just needs the parser classes to back it.
"""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from pathlib import Path

logger = logging.getLogger(__name__)

# Lazy import — graceful degradation if tree-sitter not installed
_JAVA_LANGUAGE = None
_PARSER = None
_TREESITTER_AVAILABLE = False
_Query = None        # tree_sitter.Query class — set during init
_QueryCursor = None  # tree_sitter.QueryCursor class — set during init


def _init_parser():
    global _JAVA_LANGUAGE, _PARSER, _TREESITTER_AVAILABLE, _Query, _QueryCursor
    if _TREESITTER_AVAILABLE or _JAVA_LANGUAGE is not None:
        return

    try:
        from tree_sitter import Language, Parser, Query, QueryCursor
        import tree_sitter_java as tsjava

        _JAVA_LANGUAGE = Language(tsjava.language())
        _PARSER = Parser(_JAVA_LANGUAGE)
        _Query = Query
        _QueryCursor = QueryCursor
        _TREESITTER_AVAILABLE = True
        logger.info("treesitter.init.ok language=java")
    except ImportError:
        logger.warning(
            "treesitter.unavailable — install tree-sitter tree-sitter-java for precise AST. "
            "Falling back to regex extraction."
        )
    except Exception as e:
        logger.warning("treesitter.init.failed err=%s — falling back to regex", e)


@dataclass
class MethodNode:
    """One method extracted from a Java AST."""
    class_name: str
    method_name: str
    source_file: str
    start_line: int
    end_line: int
    return_type: str
    parameters: str
    body_text: str

    # Call graph
    calls: list[str] = field(default_factory=list)       # method names this method calls
    called_by: list[str] = field(default_factory=list)   # methods that call this one

    # N+1 detection
    loop_calls: list["LoopCall"] = field(default_factory=list)  # calls inside loops

    @property
    def line_range(self) -> str:
        return f"lines {self.start_line}–{self.end_line}"

    @property
    def has_n_plus_one(self) -> bool:
        return bool(self.loop_calls)

    def to_context_text(self) -> str:
        n1_warning = ""
        if self.loop_calls:
            call_names = ", ".join(lc.method_name for lc in self.loop_calls)
            n1_warning = f"\n⚠️  N+1 DETECTED: [{call_names}] called inside a loop at {self.line_range}"

        return (
            f"// {self.class_name}.{self.method_name}() "
            f"[{Path(self.source_file).name}:{self.line_range}]{n1_warning}\n"
            f"// Calls: {', '.join(self.calls) or 'none'}\n"
            f"{self.body_text}"
        )


@dataclass
class LoopCall:
    """A method call found inside a for/while/do loop — N+1 candidate."""
    method_name: str
    receiver: str       # e.g. "inventoryRepo"
    line: int
    loop_type: str      # "for" | "while" | "do"


class JavaASTParser:
    """
    Parses Java source files into method-level AST nodes.
    All methods are pure CPU — no I/O, no await.
    """

    def __init__(self) -> None:
        _init_parser()

    def parse_file(self, file_path: str) -> list[MethodNode]:
        """Parse all methods in a .java file into MethodNode objects."""
        source = Path(file_path).read_text(errors="ignore")
        class_name = Path(file_path).stem
        return self.parse_source(source, class_name, file_path)

    def parse_source(self, source: str, class_name: str, file_path: str = "") -> list[MethodNode]:
        if _TREESITTER_AVAILABLE:
            return self._parse_with_treesitter(source, class_name, file_path)
        return self._parse_with_regex(source, class_name, file_path)

    def find_method(self, file_path: str, method_name: str) -> MethodNode | None:
        """Find a specific method in a file. Returns None if not found."""
        methods = self.parse_file(file_path)
        return next((m for m in methods if m.method_name == method_name), None)

    def build_call_context(
        self,
        java_root: str,
        class_name: str,
        method_name: str,
        depth: int = 1,
    ) -> str:
        """
        Starting from class_name.method_name, walk the call graph `depth` hops deep.
        Returns concatenated source context — exact lines, with N+1 annotations.

        depth=1 means: method itself + everything it directly calls.
        This is the sweet spot for LLM context — 1-2 relevant classes, not the whole codebase.
        """
        visited: set[str] = set()
        parts: list[str] = []

        self._walk_callgraph(java_root, class_name, method_name, depth, visited, parts)
        return "\n\n".join(parts) if parts else ""

    def _walk_callgraph(
        self,
        java_root: str,
        class_name: str,
        method_name: str,
        depth: int,
        visited: set[str],
        parts: list[str],
    ) -> None:
        key = f"{class_name}.{method_name}"
        if key in visited or depth < 0:
            return
        visited.add(key)

        file_path = _find_class_file(java_root, class_name)
        if not file_path:
            return

        method = self.find_method(file_path, method_name)
        if not method:
            return

        parts.append(method.to_context_text())

        if depth > 0:
            for called in method.calls:
                # Heuristic: if the call is "repo.findById", callee class is "InventoryRepository"
                # We walk into it if we can find the file
                callee_file = _find_class_file(java_root, called)
                if callee_file:
                    callee_method = self.find_method(callee_file, called)
                    if callee_method:
                        self._walk_callgraph(
                            java_root, callee_method.class_name,
                            called, depth - 1, visited, parts,
                        )

    # ── tree-sitter implementation ────────────────────────────────────────────

    def _parse_with_treesitter(self, source: str, class_name: str, file_path: str) -> list[MethodNode]:
        source_bytes = source.encode("utf8")
        tree = _PARSER.parse(source_bytes)
        lines = source.splitlines()

        # Query: find all method declarations
        # tree-sitter 0.23+: use Query() constructor, not language.query()
        method_query = _Query(_JAVA_LANGUAGE, """
            (method_declaration
              (modifiers)? @modifiers
              type: (_) @return_type
              name: (identifier) @name
              parameters: (formal_parameters) @params
              body: (block) @body) @method
        """)

        # Query: find all method invocations
        call_query = _Query(_JAVA_LANGUAGE, """
            (method_invocation
              object: (_)? @receiver
              name: (identifier) @method_name) @call
        """)

        # Query: find method invocations inside for/while/do loops
        loop_call_query = _Query(_JAVA_LANGUAGE, """
            [
              (for_statement body: (_) @body)
              (enhanced_for_statement body: (_) @body)
              (while_statement body: (_) @body)
              (do_statement body: (_) @body)
            ] @loop
        """)

        methods: list[MethodNode] = []

        # Detect actual class name from source
        actual_class = _extract_class_name_ts(tree, source_bytes) or class_name

        # tree-sitter 0.23+: captures() lives on QueryCursor, not Query.
        # QueryCursor(query).captures(node) returns dict[str, list[Node]]
        # Java equivalent: a streaming result set keyed by capture name
        method_captures = _QueryCursor(method_query).captures(tree.root_node)

        # dict["method"] holds every matched method_declaration node
        method_nodes = method_captures.get("method", [])

        for method_node in method_nodes:
            # Re-run the query scoped to just this method node
            # so each capture group is relative to one method at a time
            scoped_captures = _QueryCursor(method_query).captures(method_node)
            name_nodes = scoped_captures.get("name", [])
            body_nodes = scoped_captures.get("body", [])
            ret_nodes  = scoped_captures.get("return_type", [])
            par_nodes  = scoped_captures.get("params", [])

            if not name_nodes or not body_nodes:
                continue

            name = name_nodes[0].text.decode("utf8")
            body_node = body_nodes[0]
            start_line = method_node.start_point[0] + 1
            end_line   = method_node.end_point[0] + 1
            body_text  = "\n".join(lines[start_line - 1: end_line])

            return_type = ret_nodes[0].text.decode("utf8") if ret_nodes else ""
            parameters  = par_nodes[0].text.decode("utf8") if par_nodes else "()"

            # Extract all method calls within this method body
            call_captures = _QueryCursor(call_query).captures(body_node)
            calls: list[str] = []
            seen_calls: set[str] = set()
            for call_name_node in call_captures.get("method_name", []):
                call_name = call_name_node.text.decode("utf8")
                if call_name not in seen_calls:
                    seen_calls.add(call_name)
                    calls.append(call_name)

            # Detect N+1: method calls inside loops
            loop_calls: list[LoopCall] = []
            loop_captures = _QueryCursor(loop_call_query).captures(body_node)
            loop_nodes = loop_captures.get("loop", [])

            for loop_node in loop_nodes:
                loop_type = loop_node.type.replace("_statement", "")
                inner_call_captures = _QueryCursor(call_query).captures(loop_node)
                for ic_node in inner_call_captures.get("method_name", []):
                    method_call_name = ic_node.text.decode("utf8")
                    # Flag repository-style calls inside loops
                    if _looks_like_db_call(method_call_name):
                        receiver_captures = _QueryCursor(call_query).captures(ic_node.parent)
                        receiver_nodes = receiver_captures.get("receiver", [])
                        receiver = (
                            receiver_nodes[0].text.decode("utf8")
                            if receiver_nodes else "?"
                        )
                        loop_calls.append(LoopCall(
                            method_name=method_call_name,
                            receiver=receiver,
                            line=ic_node.start_point[0] + 1,
                            loop_type=loop_type,
                        ))

            methods.append(MethodNode(
                class_name=actual_class,
                method_name=name,
                source_file=file_path,
                start_line=start_line,
                end_line=end_line,
                return_type=return_type,
                parameters=parameters,
                body_text=body_text,
                calls=calls,
                loop_calls=loop_calls,
            ))

        return methods

    # ── Regex fallback (when tree-sitter not installed) ───────────────────────

    def _parse_with_regex(self, source: str, class_name: str, file_path: str) -> list[MethodNode]:
        """
        Best-effort regex extraction. Less precise than tree-sitter but always works.
        Extracts method bodies by brace counting — handles most real-world Java.
        """
        lines = source.splitlines()
        methods: list[MethodNode] = []

        method_sig_re = re.compile(
            r'^(\s*)(?:(?:public|protected|private|static|final|synchronized|abstract)\s+)+'
            r'([\w<>\[\]?,\s]+?)\s+(\w+)\s*\(([^)]*)\)\s*(?:throws\s+[\w,\s]+)?\s*\{',
            re.MULTILINE,
        )

        for match in method_sig_re.finditer(source):
            method_name = match.group(3)
            return_type = match.group(2).strip()
            parameters  = f"({match.group(4)})"

            start_char = match.start()
            start_line = source[:start_char].count("\n") + 1

            # Brace counting from opening brace
            brace_start = source.index("{", start_char)
            depth = 0
            end_char = brace_start
            for i, ch in enumerate(source[brace_start:], start=brace_start):
                if ch == "{":
                    depth += 1
                elif ch == "}":
                    depth -= 1
                    if depth == 0:
                        end_char = i
                        break

            end_line = source[:end_char].count("\n") + 1
            body_text = "\n".join(lines[start_line - 1: end_line])

            # Extract calls (simple regex — misses some edge cases)
            calls = list(dict.fromkeys(re.findall(r'(\w+)\s*\(', body_text)))

            # Detect N+1: DB-style calls inside for/enhanced-for/while
            loop_calls: list[LoopCall] = []
            loop_re = re.compile(r'\b(for|while|do)\b.*?\{(.*?)\}', re.DOTALL)
            for loop_match in loop_re.finditer(body_text):
                loop_type = loop_match.group(1)
                loop_body = loop_match.group(2)
                for db_call in re.findall(r'(\w+)\.(findById|findAll|save|delete|get|fetch)\s*\(', loop_body):
                    loop_calls.append(LoopCall(
                        method_name=db_call[1],
                        receiver=db_call[0],
                        line=start_line,
                        loop_type=loop_type,
                    ))

            methods.append(MethodNode(
                class_name=class_name,
                method_name=method_name,
                source_file=file_path,
                start_line=start_line,
                end_line=end_line,
                return_type=return_type,
                parameters=parameters,
                body_text=body_text,
                calls=calls,
                loop_calls=loop_calls,
            ))

        return methods


# ── Module-level singleton ─────────────────────────────────────────────────────

_parser_instance: JavaASTParser | None = None


def get_java_parser() -> JavaASTParser:
    global _parser_instance
    if _parser_instance is None:
        _parser_instance = JavaASTParser()
    return _parser_instance


# ── Helpers ────────────────────────────────────────────────────────────────────

def _find_class_file(java_root: str, class_name: str) -> str:
    matches = list(Path(java_root).rglob(f"{class_name}.java"))
    return str(matches[0]) if matches else ""


def _looks_like_db_call(method_name: str) -> bool:
    db_prefixes = (
        "findById", "findAll", "findBy", "save", "saveAll",
        "delete", "deleteById", "count", "exists", "get",
        "fetch", "load", "query", "execute",
    )
    return any(method_name.startswith(prefix) or method_name == prefix for prefix in db_prefixes)


def _extract_class_name_ts(tree, source_bytes: bytes) -> str:
    """Extract the public class name from the tree root."""
    if not _TREESITTER_AVAILABLE:
        return ""
    try:
        q = _Query(_JAVA_LANGUAGE, "(class_declaration name: (identifier) @name)")
        captures = _QueryCursor(q).captures(tree.root_node)
        name_nodes = captures.get("name", [])
        if name_nodes:
            return name_nodes[0].text.decode("utf8")
    except Exception:
        pass
    return ""
