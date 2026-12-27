"""MESI-MCP Local Code Property Graph (CPG) + DSA Context Engine."""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field
from fnmatch import fnmatch
import hashlib
import os
from pathlib import Path, PurePosixPath
import posixpath
import re
import sqlite3
from typing import Any

from tree_sitter import Parser
import tree_sitter_language_pack as tslp

IGNORE_DIRS = frozenset(
    {
        ".git",
        "node_modules",
        ".venv",
        "venv",
        "__pycache__",
        ".next",
        "dist",
        "build",
        ".mesi",
        "target",
    }
)

EXTENSION_TO_LANGUAGE = {
    ".py": "python",
    ".ts": "typescript",
    ".mts": "typescript",
    ".cts": "typescript",
    ".tsx": "tsx",
    ".js": "javascript",
    ".jsx": "javascript",
    ".mjs": "javascript",
    ".cjs": "javascript",
    ".rs": "rust",
}

SUPPORTED_EXTENSIONS = frozenset(EXTENSION_TO_LANGUAGE.keys())

EDGE_WEIGHTS = {
    "DEFINES": 0.4,
    "CALLS": 1.0,
    "INHERITS": 0.9,
    "IMPORTS": 0.7,
    "TESTS": 0.6,
}

_BUILTIN_CALLEES = frozenset(
    {
        "print",
        "len",
        "str",
        "int",
        "float",
        "bool",
        "list",
        "dict",
        "set",
        "tuple",
        "range",
        "enumerate",
        "isinstance",
        "getattr",
        "hasattr",
        "super",
        "open",
        "require",
        "console",
        "log",
        "warn",
        "error",
        "push",
        "pop",
        "map",
        "filter",
        "reduce",
        "forEach",
        "join",
        "split",
        "trim",
        "slice",
        "keys",
        "values",
        "entries",
        "stringify",
        "parse",
        "resolve",
        "reject",
        "Promise",
        "Array",
        "Object",
        "String",
        "Number",
        "Boolean",
        "Math",
        "Date",
        "Error",
        "Ok",
        "Err",
        "Some",
        "None",
        "unwrap",
        "clone",
        "to_string",
    }
)

_PARSERS: dict[str, Parser] = {}


def _get_parser(language_name: str) -> Parser | None:
    parser = _PARSERS.get(language_name)
    if parser is not None:
        return parser
    try:
        lang = tslp.get_language(language_name)
        parser = Parser(lang)
        _PARSERS[language_name] = parser
        return parser
    except Exception:
        return None


def estimate_tokens(text: str) -> int:
    """Fast O(1) token estimate (~4 chars per token)."""
    if not text:
        return 0
    return max(1, (len(text) + 3) // 4)


def is_ignored_path(path: Path) -> bool:
    return any(part in IGNORE_DIRS for part in path.parts)


def is_supported_source(path: Path) -> bool:
    name = path.name.lower()
    if ".min." in name or ".bundle." in name:
        return False
    return path.suffix.lower() in SUPPORTED_EXTENSIONS


def is_test_rel_path(rel_path: str) -> bool:
    norm = rel_path.replace("\\", "/").lower()
    parts = norm.split("/")
    fname = parts[-1] if parts else ""
    if any(p in ("tests", "test", "__tests__") for p in parts[:-1]):
        return True
    if fname.startswith("test_") or "_test." in fname or ".test." in fname or ".spec." in fname:
        return True
    return False


def _normalize_sig_for_hash(sig: str) -> str:
    return re.sub(r"\s+", " ", sig).strip()


def _sig_hash(sig: str) -> str:
    norm = _normalize_sig_for_hash(sig)
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:16]


def _clean_multiline_sig(raw: str, max_lines: int = 16) -> str:
    lines = [ln.rstrip() for ln in raw.splitlines() if ln.strip()]
    if len(lines) > max_lines:
        lines = lines[:max_lines] + ["  ..."]
    return "\n".join(lines).strip()


@dataclass(slots=True)
class GraphNode:
    id: str
    kind: str
    rel_path: str
    name: str
    signature: str
    sig_hash: str
    start_line: int
    end_line: int
    token_est: int


@dataclass(slots=True)
class GraphEdge:
    src: str
    dst: str
    kind: str
    weight: float


@dataclass
class _RawSymbolExtract:
    node: GraphNode
    calls: set[str] = field(default_factory=set)
    inherits: set[str] = field(default_factory=set)


@dataclass
class _RawFileExtract:
    rel_path: str
    file_node: GraphNode
    symbols: list[_RawSymbolExtract]
    imports: list[tuple[str, list[str]]]  # (module_spec, imported_names)
    file_calls: set[str]


def _extract_python_file(rel_path: str, source: bytes, lines: list[str]) -> _RawFileExtract:
    parser = _get_parser("python")
    total_lines = max(1, len(lines))
    file_text = source.decode("utf-8", errors="replace")
    file_node = GraphNode(
        id=f"file:{rel_path}",
        kind="test" if is_test_rel_path(rel_path) else "file",
        rel_path=rel_path,
        name=PurePosixPath(rel_path).name,
        signature=rel_path,
        sig_hash=_sig_hash(rel_path),
        start_line=1,
        end_line=total_lines,
        token_est=estimate_tokens(file_text),
    )
    if parser is None:
        return _RawFileExtract(rel_path, file_node, [], [], set())

    tree = parser.parse(source)
    symbols: list[_RawSymbolExtract] = []
    imports: list[tuple[str, list[str]]] = []
    file_calls: set[str] = set()
    test_file = is_test_rel_path(rel_path)

    def _collect_calls(node: Any) -> set[str]:
        found: set[str] = set()
        stack = [node]
        while stack:
            cur = stack.pop()
            if cur.type == "call":
                fn = cur.child_by_field_name("function")
                if fn is not None:
                    if fn.type == "identifier":
                        name = source[fn.start_byte : fn.end_byte].decode("utf-8", "replace")
                        if name and name not in _BUILTIN_CALLEES:
                            found.add(name)
                    elif fn.type == "attribute":
                        attr = fn.child_by_field_name("attribute")
                        if attr is not None:
                            aname = source[attr.start_byte : attr.end_byte].decode("utf-8", "replace")
                            if aname and aname not in _BUILTIN_CALLEES:
                                found.add(aname)
            stack.extend(cur.children)
        return found

    def _extract_imports(node: Any) -> None:
        if node.type == "import_statement":
            for c in node.children:
                if c.type == "dotted_name":
                    mod = source[c.start_byte : c.end_byte].decode("utf-8", "replace").strip()
                    if mod:
                        imports.append((mod, []))
                elif c.type == "aliased_import":
                    dn = next((x for x in c.children if x.type == "dotted_name"), None)
                    if dn is not None:
                        mod = source[dn.start_byte : dn.end_byte].decode("utf-8", "replace").strip()
                        if mod:
                            imports.append((mod, []))
        elif node.type == "import_from_statement":
            mod_spec = ""
            imported: list[str] = []
            seen_first_mod = False
            for c in node.children:
                if not c.is_named:
                    continue
                if c.type == "relative_import":
                    mod_spec = source[c.start_byte : c.end_byte].decode("utf-8", "replace").strip()
                    seen_first_mod = True
                elif c.type == "dotted_name" and not seen_first_mod:
                    mod_spec = source[c.start_byte : c.end_byte].decode("utf-8", "replace").strip()
                    seen_first_mod = True
                elif c.type == "dotted_name":
                    imported.append(source[c.start_byte : c.end_byte].decode("utf-8", "replace").strip())
                elif c.type == "aliased_import":
                    dn = next((x for x in c.children if x.type == "dotted_name"), None)
                    if dn is not None:
                        imported.append(source[dn.start_byte : dn.end_byte].decode("utf-8", "replace").strip())
            if mod_spec:
                imports.append((mod_spec, imported))

    def _visit(node: Any, outer_class: str | None = None, dec_start: int | None = None) -> None:
        if node.type in ("import_statement", "import_from_statement"):
            _extract_imports(node)
            return

        if node.type == "decorated_definition":
            target = next(
                (c for c in node.children if c.type in ("function_definition", "class_definition")),
                None,
            )
            if target is not None:
                _visit(target, outer_class=outer_class, dec_start=node.start_byte)
            return

        if node.type == "function_definition":
            name_node = node.child_by_field_name("name")
            body_node = node.child_by_field_name("body")
            if name_node is None:
                return
            raw_name = source[name_node.start_byte : name_node.end_byte].decode("utf-8", "replace").strip()
            sym_name = f"{outer_class}.{raw_name}" if outer_class else raw_name
            sig_start = dec_start if dec_start is not None else node.start_byte
            sig_end = body_node.start_byte if body_node is not None else node.end_byte
            header = _clean_multiline_sig(source[sig_start:sig_end].decode("utf-8", "replace"))
            full_text = source[sig_start : node.end_byte].decode("utf-8", "replace")
            start_line = source[:sig_start].count(b"\n") + 1
            end_line = node.end_point[0] + 1
            kind = "method" if outer_class else ("test" if (test_file or raw_name.startswith("test_")) else "function")
            gnode = GraphNode(
                id=f"sym:{rel_path}:{sym_name}",
                kind=kind,
                rel_path=rel_path,
                name=sym_name,
                signature=header,
                sig_hash=_sig_hash(header),
                start_line=start_line,
                end_line=end_line,
                token_est=estimate_tokens(full_text),
            )
            calls = _collect_calls(body_node) if body_node is not None else set()
            symbols.append(_RawSymbolExtract(node=gnode, calls=calls))
            if body_node is not None:
                for c in body_node.children:
                    if c.type in ("import_statement", "import_from_statement"):
                        _extract_imports(c)
            return

        if node.type == "class_definition":
            name_node = node.child_by_field_name("name")
            body_node = node.child_by_field_name("body")
            super_node = node.child_by_field_name("superclasses")
            if name_node is None:
                return
            cls_name = source[name_node.start_byte : name_node.end_byte].decode("utf-8", "replace").strip()
            sig_start = dec_start if dec_start is not None else node.start_byte
            sig_end = body_node.start_byte if body_node is not None else node.end_byte
            header = _clean_multiline_sig(source[sig_start:sig_end].decode("utf-8", "replace"))
            full_text = source[sig_start : node.end_byte].decode("utf-8", "replace")
            inherits: set[str] = set()
            if super_node is not None:
                for c in super_node.children:
                    if c.type == "identifier":
                        inherits.add(source[c.start_byte : c.end_byte].decode("utf-8", "replace").strip())
                    elif c.type == "attribute":
                        attr = c.child_by_field_name("attribute")
                        if attr is not None:
                            inherits.add(source[attr.start_byte : attr.end_byte].decode("utf-8", "replace").strip())

            # Include annotated schema fields in signature for @dataclass / BaseModel / TypedDict
            dec_text = source[dec_start : node.start_byte].decode("utf-8", "replace") if dec_start is not None else ""
            is_schema_cls = ("dataclass" in dec_text) or any(
                b.rsplit(".", 1)[-1] in {"BaseModel", "TypedDict", "NamedTuple"}
                for b in inherits
            )
            if is_schema_cls and body_node is not None:
                schema_fields: list[str] = []
                for bc in body_node.children:
                    assign_node = None
                    if bc.type == "assignment":
                        assign_node = bc
                    elif bc.type == "expression_statement":
                        inner = next((x for x in bc.children if x.type == "assignment"), None)
                        assign_node = inner
                    if assign_node is not None and assign_node.child_by_field_name("type") is not None:
                        fld = source[assign_node.start_byte : assign_node.end_byte].decode("utf-8", "replace").strip()
                        if fld:
                            schema_fields.append(fld)
                if schema_fields:
                    header = _clean_multiline_sig(
                        header + "\n    " + "\n    ".join(schema_fields[:32]),
                        max_lines=36,
                    )

            gnode = GraphNode(
                id=f"sym:{rel_path}:{cls_name}",
                kind="class",
                rel_path=rel_path,
                name=cls_name,
                signature=header,
                sig_hash=_sig_hash(header),
                start_line=source[:sig_start].count(b"\n") + 1,
                end_line=node.end_point[0] + 1,
                token_est=estimate_tokens(full_text),
            )
            symbols.append(_RawSymbolExtract(node=gnode, inherits=inherits))
            if body_node is not None:
                for c in body_node.children:
                    _visit(c, outer_class=cls_name)
            return

        if node.type == "call":
            file_calls.update(_collect_calls(node))

        for c in node.children:
            _visit(c, outer_class=outer_class)

    _visit(tree.root_node)
    return _RawFileExtract(rel_path, file_node, symbols, imports, file_calls)


def _extract_js_ts_file(
    rel_path: str, language_name: str, source: bytes, lines: list[str]
) -> _RawFileExtract:
    parser = _get_parser(language_name)
    total_lines = max(1, len(lines))
    file_text = source.decode("utf-8", errors="replace")
    file_node = GraphNode(
        id=f"file:{rel_path}",
        kind="test" if is_test_rel_path(rel_path) else "file",
        rel_path=rel_path,
        name=PurePosixPath(rel_path).name,
        signature=rel_path,
        sig_hash=_sig_hash(rel_path),
        start_line=1,
        end_line=total_lines,
        token_est=estimate_tokens(file_text),
    )
    if parser is None:
        return _RawFileExtract(rel_path, file_node, [], [], set())

    tree = parser.parse(source)
    symbols: list[_RawSymbolExtract] = []
    imports: list[tuple[str, list[str]]] = []
    file_calls: set[str] = set()
    test_file = is_test_rel_path(rel_path)

    def _collect_calls(node: Any) -> set[str]:
        found: set[str] = set()
        stack = [node]
        while stack:
            cur = stack.pop()
            if cur.type == "call_expression":
                fn = cur.child_by_field_name("function")
                if fn is not None:
                    fn_txt = source[fn.start_byte : fn.end_byte].decode("utf-8", "replace").strip()
                    if fn.type == "identifier":
                        if fn_txt == "require":
                            args = cur.child_by_field_name("arguments")
                            if args is not None:
                                frag = _first_string_text(args)
                                if frag:
                                    imports.append((frag, []))
                        elif fn_txt and fn_txt not in _BUILTIN_CALLEES:
                            found.add(fn_txt)
                    elif fn.type == "member_expression":
                        prop = fn.child_by_field_name("property")
                        if prop is not None:
                            pname = source[prop.start_byte : prop.end_byte].decode("utf-8", "replace").strip()
                            if pname and pname not in _BUILTIN_CALLEES:
                                found.add(pname)
            stack.extend(cur.children)
        return found

    def _first_string_text(node: Any) -> str:
        stack = [node]
        while stack:
            cur = stack.pop(0)
            if cur.type == "string_fragment":
                return source[cur.start_byte : cur.end_byte].decode("utf-8", "replace").strip()
            if cur.type == "string":
                raw = source[cur.start_byte : cur.end_byte].decode("utf-8", "replace").strip()
                return raw.strip("'\"`")
            stack.extend(cur.children)
        return ""

    def _extract_import_stmt(node: Any) -> None:
        src_node = node.child_by_field_name("source")
        mod = _first_string_text(src_node) if src_node is not None else _first_string_text(node)
        names: list[str] = []
        stack = [node]
        while stack:
            cur = stack.pop()
            if cur.type == "import_specifier":
                nm = cur.child_by_field_name("name") or next(
                    (c for c in cur.children if c.type == "identifier"), None
                )
                if nm is not None:
                    names.append(source[nm.start_byte : nm.end_byte].decode("utf-8", "replace").strip())
            elif cur.type == "import_clause":
                for c in cur.children:
                    if c.type == "identifier":
                        names.append(source[c.start_byte : c.end_byte].decode("utf-8", "replace").strip())
            stack.extend(cur.children)
        if mod:
            imports.append((mod, names))

    def _arrow_header_end(fn_node: Any) -> int:
        if fn_node.type == "arrow_function":
            arrow_tok = next((c for c in fn_node.children if not c.is_named and source[c.start_byte:c.end_byte] == b"=>"), None)
            if arrow_tok is not None:
                return arrow_tok.end_byte
        body = fn_node.child_by_field_name("body")
        return body.start_byte if body is not None else fn_node.end_byte

    def _visit(node: Any, outer_class: str | None = None, export_start: int | None = None) -> None:
        if node.type == "import_statement":
            _extract_import_stmt(node)
            return

        if node.type == "export_statement":
            decl = node.child_by_field_name("declaration")
            if decl is None:
                decl = next(
                    (
                        c
                        for c in node.children
                        if c.type
                        in (
                            "function_declaration",
                            "generator_function_declaration",
                            "class_declaration",
                            "interface_declaration",
                            "type_alias_declaration",
                            "lexical_declaration",
                        )
                    ),
                    None,
                )
            if decl is not None:
                _visit(decl, outer_class=outer_class, export_start=node.start_byte)
            return

        if node.type in ("function_declaration", "generator_function_declaration"):
            name_node = node.child_by_field_name("name")
            body_node = node.child_by_field_name("body")
            if name_node is None:
                return
            fn_name = source[name_node.start_byte : name_node.end_byte].decode("utf-8", "replace").strip()
            sig_start = export_start if export_start is not None else node.start_byte
            sig_end = body_node.start_byte if body_node is not None else node.end_byte
            header = _clean_multiline_sig(source[sig_start:sig_end].decode("utf-8", "replace"))
            full_text = source[sig_start : node.end_byte].decode("utf-8", "replace")
            kind = "test" if (test_file or fn_name.startswith("test")) else "function"
            gnode = GraphNode(
                id=f"sym:{rel_path}:{fn_name}",
                kind=kind,
                rel_path=rel_path,
                name=fn_name,
                signature=header,
                sig_hash=_sig_hash(header),
                start_line=source[:sig_start].count(b"\n") + 1,
                end_line=node.end_point[0] + 1,
                token_est=estimate_tokens(full_text),
            )
            calls = _collect_calls(body_node) if body_node is not None else set()
            symbols.append(_RawSymbolExtract(node=gnode, calls=calls))
            return

        if node.type in ("interface_declaration", "type_alias_declaration"):
            name_node = node.child_by_field_name("name")
            if name_node is None:
                return
            sym_name = source[name_node.start_byte : name_node.end_byte].decode("utf-8", "replace").strip()
            sig_start = export_start if export_start is not None else node.start_byte
            full_text = source[sig_start : node.end_byte].decode("utf-8", "replace")
            header = _clean_multiline_sig(full_text, max_lines=24)
            kind = "interface" if node.type == "interface_declaration" else "type"
            gnode = GraphNode(
                id=f"sym:{rel_path}:{sym_name}",
                kind=kind,
                rel_path=rel_path,
                name=sym_name,
                signature=header,
                sig_hash=_sig_hash(header),
                start_line=source[:sig_start].count(b"\n") + 1,
                end_line=node.end_point[0] + 1,
                token_est=estimate_tokens(full_text),
            )
            symbols.append(_RawSymbolExtract(node=gnode))
            return

        if node.type == "lexical_declaration":
            sig_start = export_start if export_start is not None else node.start_byte
            for c in node.children:
                if c.type != "variable_declarator":
                    continue
                name_node = c.child_by_field_name("name")
                val_node = c.child_by_field_name("value")
                if val_node is None:
                    continue
                # Also capture `const { a } = require('./foo')`
                if val_node.type == "call_expression":
                    fn = val_node.child_by_field_name("function")
                    if fn is not None and source[fn.start_byte : fn.end_byte] == b"require":
                        args = val_node.child_by_field_name("arguments")
                        mod = _first_string_text(args) if args is not None else ""
                        req_names: list[str] = []
                        if name_node is not None and name_node.type == "object_pattern":
                            for sc in name_node.children:
                                if sc.type in ("shorthand_property_identifier_pattern", "identifier"):
                                    req_names.append(source[sc.start_byte : sc.end_byte].decode("utf-8", "replace").strip())
                        if mod:
                            imports.append((mod, req_names))
                    continue

                if name_node is not None and name_node.type == "identifier" and val_node.type in ("arrow_function", "function_expression"):
                    sym_name = source[name_node.start_byte : name_node.end_byte].decode("utf-8", "replace").strip()
                    sig_end = _arrow_header_end(val_node)
                    header = _clean_multiline_sig(source[sig_start:sig_end].decode("utf-8", "replace"))
                    full_text = source[sig_start : node.end_byte].decode("utf-8", "replace")
                    body_node = val_node.child_by_field_name("body")
                    calls = _collect_calls(body_node) if body_node is not None else set()
                    gnode = GraphNode(
                        id=f"sym:{rel_path}:{sym_name}",
                        kind="const_fn",
                        rel_path=rel_path,
                        name=sym_name,
                        signature=header,
                        sig_hash=_sig_hash(header),
                        start_line=source[:sig_start].count(b"\n") + 1,
                        end_line=node.end_point[0] + 1,
                        token_est=estimate_tokens(full_text),
                    )
                    symbols.append(_RawSymbolExtract(node=gnode, calls=calls))
            return

        if node.type == "expression_statement":
            expr = next((c for c in node.children if c.type == "assignment_expression"), None)
            if expr is not None:
                left = expr.child_by_field_name("left")
                right = expr.child_by_field_name("right")
                if left is not None and right is not None and right.type in ("arrow_function", "function_expression"):
                    left_txt = source[left.start_byte : left.end_byte].decode("utf-8", "replace").strip()
                    if left_txt.startswith("exports.") or left_txt.startswith("module.exports."):
                        sym_name = left_txt.rsplit(".", 1)[-1]
                        sig_end = _arrow_header_end(right)
                        header = _clean_multiline_sig(source[node.start_byte : sig_end].decode("utf-8", "replace"))
                        full_text = source[node.start_byte : node.end_byte].decode("utf-8", "replace")
                        body_node = right.child_by_field_name("body")
                        calls = _collect_calls(body_node) if body_node is not None else set()
                        gnode = GraphNode(
                            id=f"sym:{rel_path}:{sym_name}",
                            kind="const_fn",
                            rel_path=rel_path,
                            name=sym_name,
                            signature=header,
                            sig_hash=_sig_hash(header),
                            start_line=node.start_point[0] + 1,
                            end_line=node.end_point[0] + 1,
                            token_est=estimate_tokens(full_text),
                        )
                        symbols.append(_RawSymbolExtract(node=gnode, calls=calls))
                        return

        if node.type == "class_declaration":
            name_node = node.child_by_field_name("name")
            body_node = node.child_by_field_name("body")
            if name_node is None:
                return
            cls_name = source[name_node.start_byte : name_node.end_byte].decode("utf-8", "replace").strip()
            sig_start = export_start if export_start is not None else node.start_byte
            sig_end = body_node.start_byte if body_node is not None else node.end_byte
            header = _clean_multiline_sig(source[sig_start:sig_end].decode("utf-8", "replace"))
            full_text = source[sig_start : node.end_byte].decode("utf-8", "replace")
            inherits: set[str] = set()
            heritage = next((c for c in node.children if c.type == "class_heritage"), None)
            if heritage is not None:
                for sc in heritage.children:
                    if sc.type in ("identifier", "type_identifier"):
                        inherits.add(source[sc.start_byte : sc.end_byte].decode("utf-8", "replace").strip())
                    else:
                        for sub in sc.children:
                            if sub.type in ("identifier", "type_identifier"):
                                inherits.add(source[sub.start_byte : sub.end_byte].decode("utf-8", "replace").strip())
            gnode = GraphNode(
                id=f"sym:{rel_path}:{cls_name}",
                kind="class",
                rel_path=rel_path,
                name=cls_name,
                signature=header,
                sig_hash=_sig_hash(header),
                start_line=source[:sig_start].count(b"\n") + 1,
                end_line=node.end_point[0] + 1,
                token_est=estimate_tokens(full_text),
            )
            symbols.append(_RawSymbolExtract(node=gnode, inherits=inherits))
            if body_node is not None:
                for c in body_node.children:
                    _visit(c, outer_class=cls_name)
            return

        if node.type == "method_definition" and outer_class:
            name_node = node.child_by_field_name("name")
            body_node = node.child_by_field_name("body")
            if name_node is None:
                return
            m_name = source[name_node.start_byte : name_node.end_byte].decode("utf-8", "replace").strip()
            sym_name = f"{outer_class}.{m_name}"
            sig_end = body_node.start_byte if body_node is not None else node.end_byte
            header = _clean_multiline_sig(source[node.start_byte : sig_end].decode("utf-8", "replace"))
            full_text = source[node.start_byte : node.end_byte].decode("utf-8", "replace")
            calls = _collect_calls(body_node) if body_node is not None else set()
            gnode = GraphNode(
                id=f"sym:{rel_path}:{sym_name}",
                kind="method",
                rel_path=rel_path,
                name=sym_name,
                signature=header,
                sig_hash=_sig_hash(header),
                start_line=node.start_point[0] + 1,
                end_line=node.end_point[0] + 1,
                token_est=estimate_tokens(full_text),
            )
            symbols.append(_RawSymbolExtract(node=gnode, calls=calls))
            return

        if node.type == "call_expression":
            file_calls.update(_collect_calls(node))

        for c in node.children:
            _visit(c, outer_class=outer_class)

    _visit(tree.root_node)
    return _RawFileExtract(rel_path, file_node, symbols, imports, file_calls)


def _extract_rust_file(rel_path: str, source: bytes, lines: list[str]) -> _RawFileExtract:
    parser = _get_parser("rust")
    total_lines = max(1, len(lines))
    file_text = source.decode("utf-8", errors="replace")
    file_node = GraphNode(
        id=f"file:{rel_path}",
        kind="test" if is_test_rel_path(rel_path) else "file",
        rel_path=rel_path,
        name=PurePosixPath(rel_path).name,
        signature=rel_path,
        sig_hash=_sig_hash(rel_path),
        start_line=1,
        end_line=total_lines,
        token_est=estimate_tokens(file_text),
    )
    if parser is None:
        return _RawFileExtract(rel_path, file_node, [], [], set())

    tree = parser.parse(source)
    symbols: list[_RawSymbolExtract] = []
    imports: list[tuple[str, list[str]]] = []
    file_calls: set[str] = set()

    def _collect_calls(node: Any) -> set[str]:
        found: set[str] = set()
        stack = [node]
        while stack:
            cur = stack.pop()
            if cur.type == "call_expression":
                fn = cur.child_by_field_name("function")
                if fn is not None:
                    raw = source[fn.start_byte : fn.end_byte].decode("utf-8", "replace").strip()
                    short = raw.rsplit("::", 1)[-1].rsplit(".", 1)[-1]
                    if short and short not in _BUILTIN_CALLEES:
                        found.add(short)
            stack.extend(cur.children)
        return found

    def _visit(node: Any, impl_type: str | None = None) -> None:
        if node.type == "use_declaration":
            raw = source[node.start_byte : node.end_byte].decode("utf-8", "replace").strip()
            cleaned = raw.removeprefix("use ").rstrip(";").strip()
            if cleaned:
                imports.append((cleaned.split("{", 1)[0].strip(":"), []))
            return

        if node.type == "function_item":
            name_node = node.child_by_field_name("name")
            body_node = node.child_by_field_name("body")
            if name_node is None:
                return
            fn_name = source[name_node.start_byte : name_node.end_byte].decode("utf-8", "replace").strip()
            sym_name = f"{impl_type}.{fn_name}" if impl_type else fn_name
            sig_end = body_node.start_byte if body_node is not None else node.end_byte
            header = _clean_multiline_sig(source[node.start_byte : sig_end].decode("utf-8", "replace"))
            full_text = source[node.start_byte : node.end_byte].decode("utf-8", "replace")
            calls = _collect_calls(body_node) if body_node is not None else set()
            gnode = GraphNode(
                id=f"sym:{rel_path}:{sym_name}",
                kind="method" if impl_type else "function",
                rel_path=rel_path,
                name=sym_name,
                signature=header,
                sig_hash=_sig_hash(header),
                start_line=node.start_point[0] + 1,
                end_line=node.end_point[0] + 1,
                token_est=estimate_tokens(full_text),
            )
            symbols.append(_RawSymbolExtract(node=gnode, calls=calls))
            return

        if node.type in ("struct_item", "enum_item", "trait_item"):
            name_node = node.child_by_field_name("name")
            if name_node is None:
                return
            sym_name = source[name_node.start_byte : name_node.end_byte].decode("utf-8", "replace").strip()
            full_text = source[node.start_byte : node.end_byte].decode("utf-8", "replace")
            header = _clean_multiline_sig(full_text, max_lines=24)
            kind = "class" if node.type == "struct_item" else ("interface" if node.type == "trait_item" else "type")
            gnode = GraphNode(
                id=f"sym:{rel_path}:{sym_name}",
                kind=kind,
                rel_path=rel_path,
                name=sym_name,
                signature=header,
                sig_hash=_sig_hash(header),
                start_line=node.start_point[0] + 1,
                end_line=node.end_point[0] + 1,
                token_est=estimate_tokens(full_text),
            )
            symbols.append(_RawSymbolExtract(node=gnode))
            return

        if node.type == "impl_item":
            type_node = node.child_by_field_name("type")
            tname = (
                source[type_node.start_byte : type_node.end_byte].decode("utf-8", "replace").strip()
                if type_node is not None
                else None
            )
            body_node = node.child_by_field_name("body")
            if body_node is not None:
                for c in body_node.children:
                    _visit(c, impl_type=tname)
            return

        for c in node.children:
            _visit(c, impl_type=impl_type)

    _visit(tree.root_node)
    return _RawFileExtract(rel_path, file_node, symbols, imports, file_calls)


def extract_file_cpg(repo_root: Path, file_path: Path) -> _RawFileExtract | None:
    """Parse one source file into a file node, symbol nodes, and unresolved import/call refs."""
    if not is_supported_source(file_path):
        return None
    language_name = EXTENSION_TO_LANGUAGE.get(file_path.suffix.lower())
    if not language_name:
        return None
    try:
        resolved = file_path.resolve()
        rel_path = resolved.relative_to(repo_root.resolve()).as_posix()
        source = resolved.read_bytes()
    except (OSError, ValueError):
        return None
    lines = source.decode("utf-8", errors="replace").splitlines()
    if language_name == "python":
        return _extract_python_file(rel_path, source, lines)
    if language_name == "rust":
        return _extract_rust_file(rel_path, source, lines)
    return _extract_js_ts_file(rel_path, language_name, source, lines)


def extract_file_signatures(file_path: Path) -> dict[str, tuple[str, str]]:
    """Return `{symbol_name: (signature, sig_hash)}` for top-level/class symbols in `file_path`."""
    if not is_supported_source(file_path):
        return {}
    raw = extract_file_cpg(file_path.resolve().parent, file_path)
    if raw is None:
        return {}
    return {sym.node.name: (sym.node.signature, sym.node.sig_hash) for sym in raw.symbols}


class CodePropertyGraph:
    """Persistent + In-Memory Directed Multigraph over `.mesi/state.db`."""

    def __init__(
        self,
        repo_root: str | Path,
        conn: sqlite3.Connection | None = None,
        db_path: str | Path | None = None,
    ) -> None:
        self.repo_root = Path(repo_root).resolve()
        self._owns_conn = conn is None
        if conn is not None:
            self._conn = conn
        else:
            target_db = Path(db_path) if db_path else (self.repo_root / ".mesi" / "state.db")
            target_db.parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(str(target_db), timeout=5.0, check_same_thread=False)
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
        self._init_schema()
        self.nodes: dict[str, GraphNode] = {}
        self.nodes_by_file: dict[str, list[str]] = defaultdict(list)
        self.nodes_by_short_name: dict[str, list[str]] = defaultdict(list)
        self.out_edges: dict[str, list[GraphEdge]] = defaultdict(list)
        self.in_edges: dict[str, list[GraphEdge]] = defaultdict(list)
        self._last_data_version: int = -1
        self._raw_cache: dict[str, _RawFileExtract] = {}
        self.sync_from_db()

    def _init_schema(self) -> None:
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS graph_nodes (
                id TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                rel_path TEXT NOT NULL,
                name TEXT NOT NULL,
                signature TEXT NOT NULL,
                sig_hash TEXT NOT NULL,
                start_line INTEGER NOT NULL,
                end_line INTEGER NOT NULL,
                token_est INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_graph_nodes_path ON graph_nodes(rel_path)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_graph_nodes_name ON graph_nodes(name)"
        )
        self._conn.execute(
            """
            CREATE VIRTUAL TABLE IF NOT EXISTS graph_nodes_fts USING fts5(
                node_id UNINDEXED,
                name,
                rel_path,
                signature
            )
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS graph_edges (
                src TEXT NOT NULL,
                dst TEXT NOT NULL,
                kind TEXT NOT NULL,
                weight REAL NOT NULL,
                PRIMARY KEY (src, dst, kind)
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_graph_edges_src ON graph_edges(src)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_graph_edges_dst ON graph_edges(dst)"
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS graph_file_meta (
                rel_path TEXT PRIMARY KEY,
                mtime_ns INTEGER NOT NULL,
                size INTEGER NOT NULL
            )
            """
        )
        self._conn.commit()

    def close(self) -> None:
        if self._owns_conn and self._conn is not None:
            self._conn.close()

    def _current_data_version(self) -> int:
        row = self._conn.execute("PRAGMA data_version").fetchone()
        return int(row[0]) if row else 0

    def sync_from_db(self, force: bool = False) -> None:
        """Reload in-memory adjacency index when another process mutated SQLite."""
        ver = self._current_data_version()
        if not force and ver == self._last_data_version:
            return
        self._last_data_version = ver

        self.nodes.clear()
        self.nodes_by_file.clear()
        self.nodes_by_short_name.clear()
        self.out_edges.clear()
        self.in_edges.clear()

        for r in self._conn.execute(
            "SELECT id, kind, rel_path, name, signature, sig_hash, start_line, end_line, token_est FROM graph_nodes"
        ).fetchall():
            gn = GraphNode(
                id=r[0],
                kind=r[1],
                rel_path=r[2],
                name=r[3],
                signature=r[4],
                sig_hash=r[5],
                start_line=int(r[6]),
                end_line=int(r[7]),
                token_est=int(r[8]),
            )
            self.nodes[gn.id] = gn
            self.nodes_by_file[gn.rel_path].append(gn.id)
            if gn.kind != "file":
                short = gn.name.rsplit(".", 1)[-1]
                self.nodes_by_short_name[short].append(gn.id)

        for r in self._conn.execute(
            "SELECT src, dst, kind, weight FROM graph_edges"
        ).fetchall():
            ge = GraphEdge(src=r[0], dst=r[1], kind=r[2], weight=float(r[3]))
            self.out_edges[ge.src].append(ge)
            self.in_edges[ge.dst].append(ge)

    # ------------------------------------------------------------------
    # Indexing & Incremental $O(changed file)$ updates
    # ------------------------------------------------------------------
    def _known_files_set(self) -> set[str]:
        return {
            n.rel_path
            for n in self.nodes.values()
            if n.kind in ("file", "test") and n.id.startswith("file:")
        }

    def _resolve_import_target(
        self, from_rel_path: str, module_spec: str, known_files: set[str]
    ) -> str | None:
        spec = (module_spec or "").strip()
        if not spec:
            return None

        ext = Path(from_rel_path).suffix.lower()
        from_dir = posixpath.dirname(from_rel_path)

        # Python import resolution
        if ext == ".py":
            if spec.startswith("."):
                dots = len(spec) - len(spec.lstrip("."))
                rem = spec.lstrip(".")
                base_dir = from_dir
                for _ in range(max(0, dots - 1)):
                    base_dir = posixpath.dirname(base_dir)
                sub = rem.replace(".", "/") if rem else ""
                base_cand = posixpath.normpath(posixpath.join(base_dir, sub)) if sub else base_dir
                for cand in (f"{base_cand}.py", f"{base_cand}/__init__.py"):
                    cand_norm = cand.lstrip("./")
                    if cand_norm in known_files:
                        return cand_norm
            else:
                sub = spec.replace(".", "/")
                for cand in (f"{sub}.py", f"{sub}/__init__.py"):
                    if cand in known_files:
                        return cand
                # Partial suffix match (e.g. from pkg.sub import mod when pkg is parent)
                suffix = f"/{sub}.py"
                for kf in known_files:
                    if kf.endswith(suffix):
                        return kf
            return None

        # Rust crate/super resolution
        if ext == ".rs":
            parts = [p for p in spec.split("::") if p and p != "*"]
            if parts:
                if parts[0] == "crate":
                    parts = parts[1:]
                elif parts[0] in ("super", "self"):
                    parts = parts[1:]
                if parts:
                    cand = "/".join(parts)
                    for suffix in (f"{cand}.rs", f"{cand}/mod.rs", f"src/{cand}.rs"):
                        for kf in known_files:
                            if kf == suffix or kf.endswith(f"/{suffix}"):
                                return kf
            return None

        # JS/TS/TSX relative and alias resolution
        if spec.startswith("."):
            joined = posixpath.normpath(posixpath.join(from_dir, spec))
            candidates = [joined]
            for suf in (".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs"):
                candidates.append(f"{joined}{suf}")
            for suf in ("/index.ts", "/index.tsx", "/index.js", "/index.jsx"):
                candidates.append(f"{joined}{suf}")
            for c in candidates:
                if c in known_files:
                    return c
        elif spec.startswith("@/"):
            tail = spec[2:]
            for kf in known_files:
                for suf in ("", ".ts", ".tsx", ".js", ".jsx", "/index.ts", "/index.tsx", "/index.js"):
                    if kf.endswith(f"/src/{tail}{suf}") or kf == f"src/{tail}{suf}":
                        return kf
        return None

    def _resolve_edges_for_extract(
        self, raw: _RawFileExtract, known_files: set[str]
    ) -> list[GraphEdge]:
        edges: list[GraphEdge] = []
        file_id = raw.file_node.id
        is_test_file = raw.file_node.kind == "test"
        imported_files: list[str] = []
        imported_symbol_hints: set[str] = set()

        for mod_spec, imp_names in raw.imports:
            imported_symbol_hints.update(imp_names)
            target_rel = self._resolve_import_target(raw.rel_path, mod_spec, known_files)
            if target_rel and target_rel != raw.rel_path:
                imported_files.append(target_rel)
                target_file_id = f"file:{target_rel}"
                edges.append(GraphEdge(file_id, target_file_id, "IMPORTS", EDGE_WEIGHTS["IMPORTS"]))
                if is_test_file:
                    edges.append(GraphEdge(file_id, target_file_id, "TESTS", EDGE_WEIGHTS["TESTS"]))
                for nm in imp_names:
                    cand_sym = f"sym:{target_rel}:{nm}"
                    if cand_sym in self.nodes:
                        edges.append(GraphEdge(file_id, cand_sym, "IMPORTS", EDGE_WEIGHTS["IMPORTS"]))
                        if is_test_file:
                            edges.append(GraphEdge(file_id, cand_sym, "TESTS", EDGE_WEIGHTS["TESTS"]))

        imported_file_set = set(imported_files)

        def _pick_target(name: str) -> str | None:
            cands = self.nodes_by_short_name.get(name, [])
            if not cands:
                return None
            # Prefer symbols in explicitly imported files, then same file, then unique repo-wide match
            in_imported = [cid for cid in cands if self.nodes[cid].rel_path in imported_file_set]
            if in_imported:
                return in_imported[0]
            in_same = [cid for cid in cands if self.nodes[cid].rel_path == raw.rel_path]
            if in_same:
                return in_same[0]
            if len(cands) == 1:
                return cands[0]
            return None

        for sym in raw.symbols:
            edges.append(GraphEdge(file_id, sym.node.id, "DEFINES", EDGE_WEIGHTS["DEFINES"]))
            for callee in sym.calls:
                target_id = _pick_target(callee)
                if target_id and target_id != sym.node.id:
                    edges.append(GraphEdge(sym.node.id, target_id, "CALLS", EDGE_WEIGHTS["CALLS"]))
                    if is_test_file:
                        edges.append(GraphEdge(sym.node.id, target_id, "TESTS", EDGE_WEIGHTS["TESTS"]))
            for base_name in sym.inherits:
                target_id = _pick_target(base_name)
                if target_id and target_id != sym.node.id:
                    edges.append(GraphEdge(sym.node.id, target_id, "INHERITS", EDGE_WEIGHTS["INHERITS"]))

        for callee in raw.file_calls:
            target_id = _pick_target(callee)
            if target_id:
                edges.append(GraphEdge(file_id, target_id, "CALLS", EDGE_WEIGHTS["CALLS"]))
                if is_test_file:
                    edges.append(GraphEdge(file_id, target_id, "TESTS", EDGE_WEIGHTS["TESTS"]))

        return edges

    def _write_nodes_for_file(self, raw: _RawFileExtract) -> None:
        node_objs = [raw.file_node] + [s.node for s in raw.symbols]
        old_node_ids = [
            r[0]
            for r in self._conn.execute(
                "SELECT id FROM graph_nodes WHERE rel_path = ?", (raw.rel_path,)
            ).fetchall()
        ]
        if old_node_ids:
            placeholders = ",".join("?" for _ in old_node_ids)
            self._conn.execute(
                f"DELETE FROM graph_edges WHERE src IN ({placeholders})", old_node_ids
            )
            self._conn.execute(
                f"DELETE FROM graph_nodes_fts WHERE node_id IN ({placeholders})", old_node_ids
            )
        self._conn.execute("DELETE FROM graph_nodes WHERE rel_path = ?", (raw.rel_path,))

        for n in node_objs:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO graph_nodes
                (id, kind, rel_path, name, signature, sig_hash, start_line, end_line, token_est)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    n.id,
                    n.kind,
                    n.rel_path,
                    n.name,
                    n.signature,
                    n.sig_hash,
                    n.start_line,
                    n.end_line,
                    n.token_est,
                ),
            )
            self._conn.execute(
                "INSERT INTO graph_nodes_fts (node_id, name, rel_path, signature) VALUES (?, ?, ?, ?)",
                (n.id, n.name, n.rel_path, n.signature),
            )

        # Clean up edges targeting symbol IDs that no longer exist in this file
        surviving = {n.id for n in node_objs}
        obsolete = [oid for oid in old_node_ids if oid not in surviving]
        if obsolete:
            placeholders = ",".join("?" for _ in obsolete)
            self._conn.execute(
                f"DELETE FROM graph_edges WHERE dst IN ({placeholders})", obsolete
            )

    def build_or_refresh(self, force: bool = False) -> dict[str, int]:
        """Walk repository with pruned os.walk and index changed files in 2 passes."""
        existing_meta = {
            r[0]: (int(r[1]), int(r[2]))
            for r in self._conn.execute(
                "SELECT rel_path, mtime_ns, size FROM graph_file_meta"
            ).fetchall()
        }

        disk_files: dict[str, tuple[Path, int, int]] = {}
        for root, dirs, files in os.walk(self.repo_root):
            dirs[:] = [d for d in dirs if d not in IGNORE_DIRS]
            for fname in files:
                fp = Path(root) / fname
                if not is_supported_source(fp):
                    continue
                try:
                    resolved = fp.resolve()
                    rel = resolved.relative_to(self.repo_root).as_posix()
                    st = resolved.stat()
                    disk_files[rel] = (resolved, int(st.st_mtime_ns), int(st.st_size))
                except (OSError, ValueError):
                    continue

        # Remove deleted files
        deleted = [rel for rel in existing_meta if rel not in disk_files]
        for rel in deleted:
            self.remove_file(rel, commit=False)

        changed_extracts: list[_RawFileExtract] = []
        for rel, (fp, mtime_ns, size) in disk_files.items():
            prev = existing_meta.get(rel)
            if not force and prev == (mtime_ns, size) and rel in self.nodes_by_file:
                continue
            ext = extract_file_cpg(self.repo_root, fp)
            if ext is not None:
                self._raw_cache[rel] = ext
                self._write_nodes_for_file(ext)
                self._conn.execute(
                    "INSERT OR REPLACE INTO graph_file_meta (rel_path, mtime_ns, size) VALUES (?, ?, ?)",
                    (rel, mtime_ns, size),
                )
                changed_extracts.append(ext)

        if deleted or changed_extracts:
            self._conn.commit()
            self.sync_from_db(force=True)
            known_files = self._known_files_set()
            for ext in changed_extracts:
                for ge in self._resolve_edges_for_extract(ext, known_files):
                    self._conn.execute(
                        "INSERT OR REPLACE INTO graph_edges (src, dst, kind, weight) VALUES (?, ?, ?, ?)",
                        (ge.src, ge.dst, ge.kind, ge.weight),
                    )
            self._conn.commit()
            self.sync_from_db(force=True)

        return {
            "files_indexed": len(disk_files),
            "files_updated": len(changed_extracts),
            "nodes": len(self.nodes),
            "edges": sum(len(v) for v in self.out_edges.values()),
        }

    def update_file(self, rel_path: str) -> list[str]:
        """Incrementally re-parse one file (O(changed file)) and update outgoing + incoming edges."""
        norm_rel = rel_path.replace("\\", "/").lstrip("./")
        abs_path = (self.repo_root / norm_rel).resolve()
        if not abs_path.is_file() or not is_supported_source(abs_path):
            self.remove_file(norm_rel)
            return []

        was_known = norm_rel in self._known_files_set()
        prior_importers: set[str] = set()
        for nid in self.nodes_by_file.get(norm_rel, []):
            for e in self.in_edges.get(nid, []):
                src_node = self.nodes.get(e.src)
                if src_node and src_node.rel_path != norm_rel:
                    prior_importers.add(src_node.rel_path)

        ext = extract_file_cpg(self.repo_root, abs_path)
        if ext is None:
            return []
        st = abs_path.stat()
        self._raw_cache[norm_rel] = ext
        self._write_nodes_for_file(ext)
        self._conn.execute(
            "INSERT OR REPLACE INTO graph_file_meta (rel_path, mtime_ns, size) VALUES (?, ?, ?)",
            (norm_rel, int(st.st_mtime_ns), int(st.st_size)),
        )
        self._conn.commit()
        self.sync_from_db(force=True)

        known_files = self._known_files_set()
        for ge in self._resolve_edges_for_extract(ext, known_files):
            self._conn.execute(
                "INSERT OR REPLACE INTO graph_edges (src, dst, kind, weight) VALUES (?, ?, ?, ?)",
                (ge.src, ge.dst, ge.kind, ge.weight),
            )

        # Re-resolve edges from existing importers / cached extracts targeting this file
        candidate_dependents = set(prior_importers)
        for cached_rel, cached_ext in list(self._raw_cache.items()):
            if cached_rel == norm_rel:
                continue
            for mod_spec, _imp_names in cached_ext.imports:
                if self._resolve_import_target(cached_rel, mod_spec, known_files) == norm_rel:
                    candidate_dependents.add(cached_rel)
                    break

        # If a brand-new file was created on disk, also check known files not yet in _raw_cache
        if not was_known:
            for kf in known_files:
                if kf == norm_rel or kf in self._raw_cache:
                    continue
                kpath = (self.repo_root / kf).resolve()
                if kpath.is_file():
                    kext = extract_file_cpg(self.repo_root, kpath)
                    if kext is not None:
                        self._raw_cache[kf] = kext
                        for mod_spec, _imp_names in kext.imports:
                            if self._resolve_import_target(kf, mod_spec, known_files) == norm_rel:
                                candidate_dependents.add(kf)
                                break

        for dep_rel in sorted(candidate_dependents):
            dep_ext = self._raw_cache.get(dep_rel)
            if dep_ext is None:
                dep_path = (self.repo_root / dep_rel).resolve()
                if dep_path.is_file():
                    dep_ext = extract_file_cpg(self.repo_root, dep_path)
                    if dep_ext is not None:
                        self._raw_cache[dep_rel] = dep_ext
            if dep_ext is None:
                continue
            dep_nids = [
                r[0]
                for r in self._conn.execute(
                    "SELECT id FROM graph_nodes WHERE rel_path = ?", (dep_rel,)
                ).fetchall()
            ]
            if dep_nids:
                placeholders = ",".join("?" for _ in dep_nids)
                self._conn.execute(
                    f"DELETE FROM graph_edges WHERE src IN ({placeholders})", dep_nids
                )
            for ge in self._resolve_edges_for_extract(dep_ext, known_files):
                self._conn.execute(
                    "INSERT OR REPLACE INTO graph_edges (src, dst, kind, weight) VALUES (?, ?, ?, ?)",
                    (ge.src, ge.dst, ge.kind, ge.weight),
                )

        self._conn.commit()
        self.sync_from_db(force=True)
        return [s.node.id for s in ext.symbols]

    def remove_file(self, rel_path: str, commit: bool = True) -> None:
        norm_rel = rel_path.replace("\\", "/").lstrip("./")
        old_node_ids = [
            r[0]
            for r in self._conn.execute(
                "SELECT id FROM graph_nodes WHERE rel_path = ?", (norm_rel,)
            ).fetchall()
        ]
        if old_node_ids:
            placeholders = ",".join("?" for _ in old_node_ids)
            self._conn.execute(
                f"DELETE FROM graph_edges WHERE src IN ({placeholders}) OR dst IN ({placeholders})",
                (*old_node_ids, *old_node_ids),
            )
            self._conn.execute(
                f"DELETE FROM graph_nodes_fts WHERE node_id IN ({placeholders})", old_node_ids
            )
        self._conn.execute("DELETE FROM graph_nodes WHERE rel_path = ?", (norm_rel,))
        self._conn.execute("DELETE FROM graph_file_meta WHERE rel_path = ?", (norm_rel,))
        if commit:
            self._conn.commit()
            self.sync_from_db(force=True)

    # ------------------------------------------------------------------
    # Algorithm 1: Reverse-BFS Transitive Blast-Radius Discovery
    # ------------------------------------------------------------------
    def blast_radius(
        self,
        rel_path: str,
        symbol: str | None = None,
        max_hops: int = 2,
    ) -> list[dict[str, str]]:
        """Run a reverse BFS over incoming CALLS/IMPORTS/INHERITS/TESTS edges up to `max_hops`."""
        self.sync_from_db()
        norm_rel = rel_path.replace("\\", "/").lstrip("./")
        seeds: list[str] = []
        if symbol:
            sym_id = f"sym:{norm_rel}:{symbol}"
            if sym_id in self.nodes:
                seeds.append(sym_id)
        file_id = f"file:{norm_rel}"
        if file_id in self.nodes:
            seeds.append(file_id)

        if not seeds:
            return []

        root_label = f"{norm_rel}:{symbol}" if symbol else norm_rel
        visited_nodes: set[str] = set(seeds)
        queue: deque[tuple[str, int, str]] = deque((s, 0, root_label) for s in seeds)
        affected_by_file: dict[str, dict[str, str]] = {}

        allowed = {"CALLS", "IMPORTS", "INHERITS", "TESTS"}
        while queue:
            cur_id, depth, chain = queue.popleft()
            if depth >= max_hops:
                continue
            for edge in self.in_edges.get(cur_id, []):
                if edge.kind not in allowed:
                    continue
                caller_id = edge.src
                if caller_id in visited_nodes:
                    continue
                visited_nodes.add(caller_id)
                caller_node = self.nodes.get(caller_id)
                if caller_node is None:
                    continue
                next_label = (
                    f"{caller_node.rel_path}:{caller_node.name}"
                    if caller_node.kind != "file"
                    else caller_node.rel_path
                )
                next_chain = f"{chain} -> affects {next_label}"
                if caller_node.rel_path != norm_rel and caller_node.rel_path not in affected_by_file:
                    affected_by_file[caller_node.rel_path] = {
                        "rel_path": caller_node.rel_path,
                        "symbol": caller_node.name if caller_node.kind != "file" else "*",
                        "hops": str(depth + 1),
                        "via_edge": edge.kind,
                        "path": next_chain,
                    }
                queue.append((caller_id, depth + 1, next_chain))

        return list(affected_by_file.values())

    # ------------------------------------------------------------------
    # Algorithm 2: Personalized PageRank + Budgeted Token-Knapsack Slicing
    # ------------------------------------------------------------------
    def _find_seed_scores(
        self, query: str, seed_files: list[str]
    ) -> dict[str, float]:
        scores: dict[str, float] = defaultdict(float)

        for sf in seed_files:
            norm_sf = str(sf).replace("\\", "/").lstrip("./")
            for nid in self.nodes_by_file.get(norm_sf, []):
                node = self.nodes.get(nid)
                if node is None:
                    continue
                if node.kind not in ("file", "test"):
                    scores[nid] += 2.5
                else:
                    scores[nid] += 1.0

        tokens = [
            tok
            for tok in re.findall(r"[A-Za-z0-9_]{2,40}", query or "")
            if tok.upper() not in {"AND", "OR", "NOT", "NEAR"}
        ][:10]

        if tokens:
            fts_query = " OR ".join(f"{t}*" for t in tokens)
            try:
                rows = self._conn.execute(
                    """
                    SELECT node_id, bm25(graph_nodes_fts) AS rank
                    FROM graph_nodes_fts
                    WHERE graph_nodes_fts MATCH ?
                    ORDER BY rank ASC
                    LIMIT 20
                    """,
                    (fts_query,),
                ).fetchall()
                for nid, bm in rows:
                    scores[nid] += max(0.8, 3.0 - abs(float(bm)) * 0.25)
            except sqlite3.Error:
                pass

            # Boost exact symbol/file matches
            lower_toks = {t.lower() for t in tokens}
            for nid, node in self.nodes.items():
                if node.kind == "file":
                    continue
                short = node.name.rsplit(".", 1)[-1].lower()
                if short in lower_toks:
                    scores[nid] += 4.0

        return dict(scores)

    def _run_ppr(
        self, seed_scores: dict[str, float], alpha: float = 0.55, iterations: int = 3
    ) -> dict[str, float]:
        if not seed_scores:
            return {}
        total_seed = sum(seed_scores.values()) or 1.0
        seed_vec = {nid: val / total_seed for nid, val in seed_scores.items()}
        ranks = dict(seed_vec)

        for _ in range(iterations):
            next_ranks: dict[str, float] = {
                nid: alpha * sv for nid, sv in seed_vec.items()
            }
            for nid, rval in ranks.items():
                neighbors: list[tuple[str, float]] = []
                for e in self.out_edges.get(nid, []):
                    neighbors.append((e.dst, e.weight))
                for e in self.in_edges.get(nid, []):
                    neighbors.append((e.src, e.weight * 0.85))
                if not neighbors:
                    next_ranks[nid] = next_ranks.get(nid, 0.0) + (1.0 - alpha) * rval
                    continue
                w_sum = sum(w for _, w in neighbors) or 1.0
                for dst_id, w in neighbors:
                    next_ranks[dst_id] = next_ranks.get(dst_id, 0.0) + (1.0 - alpha) * rval * (w / w_sum)
            ranks = next_ranks

        return ranks

    def _read_span(self, node: GraphNode, max_chars: int = 2400) -> str:
        abs_path = (self.repo_root / node.rel_path).resolve()
        try:
            all_lines = abs_path.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            return node.signature
        s = max(0, node.start_line - 1)
        e = min(len(all_lines), max(node.end_line, node.start_line))
        snippet = "\n".join(all_lines[s:e])
        if len(snippet) > max_chars:
            snippet = snippet[:max_chars].rstrip() + "\n# ... [truncated for token budget]"
        return snippet

    def query_context(
        self,
        query: str,
        seed_files: list[str] | None = None,
        token_budget: int = 2500,
        store: Any | None = None,
    ) -> dict[str, Any]:
        """Execute PPR graph slicing + greedy knapsack packing within `token_budget`."""
        self.sync_from_db()
        budget = max(128, int(token_budget))
        seeds_list = list(seed_files or [])
        seed_scores = self._find_seed_scores(query, seeds_list)
        ppr_ranks = self._run_ppr(seed_scores, alpha=0.55, iterations=3)

        ranked_syms = sorted(
            [
                (nid, sc)
                for nid, sc in ppr_ranks.items()
                if nid in self.nodes and nid.startswith("sym:")
            ],
            key=lambda kv: (kv[0] in seed_scores, kv[1]),
            reverse=True,
        )

        header = f"# [BUS_CONTEXT] query={query!r} budget={budget}"
        lines: list[str] = [header]
        used_tokens = estimate_tokens(header)
        included_nodes: list[dict[str, Any]] = []
        full_files_covered: set[str] = set()
        files_touched: list[str] = []
        seen_files: set[str] = set()
        neighbor_pool: list[str] = []

        def _touch_file(fp: str) -> None:
            if fp not in seen_files:
                seen_files.add(fp)
                files_touched.append(fp)

        # Seed files without symbols fallback or small seed full-body targets (up to ~65% budget)
        body_budget = max(96, int(budget * 0.65))
        top_body_limit = max(1, min(6, budget // 350))
        top_seeds = [nid for nid, _ in ranked_syms if nid in seed_scores][:top_body_limit]
        if not top_seeds and ranked_syms:
            top_seeds = [nid for nid, _ in ranked_syms[:3]]

        full_blocks: list[str] = []
        included_ids: set[str] = set()
        for nid in top_seeds:
            node = self.nodes[nid]
            code = self._read_span(node, max_chars=max(400, (body_budget * 4) // max(1, len(top_seeds))))
            block = (
                f"\n## {node.rel_path}:{node.start_line}-{node.end_line} [{node.kind} {node.name}]\n"
                f"```\n{code}\n```"
            )
            btok = estimate_tokens(block)
            if used_tokens + btok <= budget:
                full_blocks.append(block)
                used_tokens += btok
                included_ids.add(nid)
                _touch_file(node.rel_path)
                full_files_covered.add(node.rel_path)
                included_nodes.append(
                    {"id": nid, "rel_path": node.rel_path, "name": node.name, "mode": "full"}
                )
            for e in self.out_edges.get(nid, []):
                if e.dst not in included_ids:
                    neighbor_pool.append(e.dst)
            for e in self.in_edges.get(nid, []):
                if e.src not in included_ids:
                    neighbor_pool.append(e.src)

        # If a seed file has zero extracted symbols (e.g. small config), include bounded slice
        if not full_blocks and seeds_list:
            for sf in seeds_list[:2]:
                norm_sf = str(sf).replace("\\", "/").lstrip("./")
                fnode = self.nodes.get(f"file:{norm_sf}")
                if fnode is not None:
                    code = self._read_span(fnode, max_chars=max(400, (budget - used_tokens) * 3))
                    block = f"\n## {norm_sf}:1-{fnode.end_line} [file]\n```\n{code}\n```"
                    btok = estimate_tokens(block)
                    if used_tokens + btok <= budget:
                        full_blocks.append(block)
                        used_tokens += btok
                        _touch_file(norm_sf)
                        full_files_covered.add(norm_sf)
                        included_nodes.append(
                            {"id": fnode.id, "rel_path": norm_sf, "name": fnode.name, "mode": "full"}
                        )

        lines.extend(full_blocks)

        # Compressed 1-hop/2-hop neighbor signatures (reserve room for WAL + tombstones)
        neighbor_candidates: list[str] = []
        seen_nb: set[str] = set(included_ids)
        for nid in neighbor_pool + [k for k, _ in ranked_syms]:
            if nid not in seen_nb and nid.startswith("sym:") and nid in self.nodes:
                seen_nb.add(nid)
                neighbor_candidates.append(nid)

        sig_lines: list[str] = []
        reserve_for_meta = min(220, budget // 5)
        for nid in neighbor_candidates[:20]:
            node = self.nodes[nid]
            one_line_sig = _normalize_sig_for_hash(node.signature)
            if len(one_line_sig) > 140:
                one_line_sig = one_line_sig[:137] + "..."
            entry = f"- {node.rel_path}:{node.start_line}-{node.end_line} | {one_line_sig}"
            etok = estimate_tokens(entry)
            if used_tokens + etok + reserve_for_meta <= budget:
                sig_lines.append(entry)
                used_tokens += etok
                _touch_file(node.rel_path)
                included_nodes.append(
                    {"id": nid, "rel_path": node.rel_path, "name": node.name, "mode": "signature"}
                )

        if sig_lines:
            hdr = "\n## GRAPH_NEIGHBORS (1-2 hop signatures)"
            if used_tokens + estimate_tokens(hdr) <= budget:
                lines.append(hdr)
                used_tokens += estimate_tokens(hdr)
                lines.extend(sig_lines)

        # Zero-hit fallback: surface compact highest-degree REPO_MAP_FALLBACK
        if not ranked_syms and not full_blocks:
            fallback_candidates = sorted(
                [n for n in self.nodes.values() if n.id.startswith("sym:")],
                key=lambda n: (
                    len(self.in_edges.get(n.id, [])) + len(self.out_edges.get(n.id, [])),
                    -n.start_line,
                ),
                reverse=True,
            )[:10]
            if not fallback_candidates:
                fallback_candidates = sorted(
                    [n for n in self.nodes.values() if n.id.startswith("file:")],
                    key=lambda n: len(self.in_edges.get(n.id, [])) + len(self.out_edges.get(n.id, [])),
                    reverse=True,
                )[:10]
            fb_lines: list[str] = []
            for n in fallback_candidates:
                sig_txt = _normalize_sig_for_hash(n.signature)
                if len(sig_txt) > 140:
                    sig_txt = sig_txt[:137] + "..."
                entry = f"- {n.rel_path}:{n.start_line}-{n.end_line} | {sig_txt}"
                etok = estimate_tokens(entry)
                if used_tokens + etok <= budget:
                    fb_lines.append(entry)
                    used_tokens += etok
                    _touch_file(n.rel_path)
                    included_nodes.append(
                        {"id": n.id, "rel_path": n.rel_path, "name": n.name, "mode": "repo_map"}
                    )
            if fb_lines:
                fhdr = "\n## REPO_MAP_FALLBACK (top repository symbols)"
                if used_tokens + estimate_tokens(fhdr) <= budget:
                    lines.append(fhdr)
                    used_tokens += estimate_tokens(fhdr)
                lines.extend(fb_lines)

        # Attach scoped WAL facts & matching tombstones
        if store is not None:
            facts = store.get_latest_facts(limit=8, scope_paths=files_touched or None)
            if facts:
                fhdr = "\n## SCOPED_WAL_INVARIANTS"
                if used_tokens + estimate_tokens(fhdr) < budget:
                    lines.append(fhdr)
                    used_tokens += estimate_tokens(fhdr)
                    for f in facts:
                        fln = f"- {f['k']} = {f['v']} (author={f['author']})"
                        ftok = estimate_tokens(fln)
                        if used_tokens + ftok <= budget:
                            lines.append(fln)
                            used_tokens += ftok
            tombs = store.match_tombstones(
                error_text=query,
                rel_path=files_touched[0] if files_touched else "",
                limit=3,
            )
            if tombs:
                thdr = "\n## MATCHING_TOMBSTONES"
                if used_tokens + estimate_tokens(thdr) < budget:
                    lines.append(thdr)
                    used_tokens += estimate_tokens(thdr)
                    for t in tombs:
                        tln = f"- [WARN] {t['summary']} ({t['error_sig']})"
                        ttok = estimate_tokens(tln)
                        if used_tokens + ttok <= budget:
                            lines.append(tln)
                            used_tokens += ttok

        context_markdown = "\n".join(lines).strip()
        tokens_used = estimate_tokens(context_markdown)
        if tokens_used > budget:
            max_chars = max(64, budget * 4 - 4)
            context_markdown = context_markdown[:max_chars].rstrip()
            tokens_used = estimate_tokens(context_markdown)

        # Raw baseline estimate: full tokens of files referenced by this subgraph (or touched files)
        raw_files: set[str] = set(files_touched)
        for fp in list(files_touched):
            for e in self.out_edges.get(f"file:{fp}", []):
                dst_n = self.nodes.get(e.dst)
                if dst_n:
                    raw_files.add(dst_n.rel_path)
            for e in self.in_edges.get(f"file:{fp}", []):
                src_n = self.nodes.get(e.src)
                if src_n:
                    raw_files.add(src_n.rel_path)

        raw_tokens_est = 0
        for fp in raw_files:
            fn = self.nodes.get(f"file:{fp}")
            if fn is not None:
                raw_tokens_est += fn.token_est
        if raw_tokens_est == 0 and files_touched:
            raw_tokens_est = tokens_used

        tokens_saved_est = max(0, raw_tokens_est - tokens_used)
        return {
            "context_markdown": context_markdown,
            "tokens_used": tokens_used,
            "raw_tokens_est": raw_tokens_est,
            "tokens_saved_est": tokens_saved_est,
            "nodes_included": included_nodes,
            "files_touched": files_touched,
            "full_files_covered": sorted(full_files_covered),
        }

    # ------------------------------------------------------------------
    # Algorithm 3: Connected-Component / Greedy Min-Cut Task Partitioning
    # ------------------------------------------------------------------
    def partition_tasks(
        self, target_files: list[str], num_agents: int
    ) -> dict[str, list[str]]:
        """Partition `target_files` into disjoint agent slots minimizing cross-agent coupling."""
        self.sync_from_db()
        k = max(1, int(num_agents))
        clean_files: list[str] = []
        seen: set[str] = set()
        for f in target_files:
            norm = str(f).replace("\\", "/").lstrip("./")
            if norm and norm not in seen:
                seen.add(norm)
                clean_files.append(norm)

        slots = [f"agent-{i + 1}" for i in range(k)]
        if not clean_files:
            return {slot: [] for slot in slots}

        # Build file-level undirected coupling graph + weight per file
        file_adj: dict[str, dict[str, float]] = {f: defaultdict(float) for f in clean_files}
        file_cost: dict[str, int] = {}
        for f in clean_files:
            fn = self.nodes.get(f"file:{f}")
            file_cost[f] = max(1, fn.token_est if fn else 100)
            for nid in self.nodes_by_file.get(f, []):
                for e in self.out_edges.get(nid, []):
                    dst = self.nodes.get(e.dst)
                    if dst and dst.rel_path in file_adj and dst.rel_path != f:
                        file_adj[f][dst.rel_path] += e.weight
                        file_adj[dst.rel_path][f] += e.weight

        # 1. Connected components
        visited: set[str] = set()
        components: list[list[str]] = []
        for f in clean_files:
            if f in visited:
                continue
            comp: list[str] = []
            q = deque([f])
            visited.add(f)
            while q:
                cur = q.popleft()
                comp.append(cur)
                for nb in sorted(file_adj[cur]):
                    if nb not in visited:
                        visited.add(nb)
                        q.append(nb)
            components.append(sorted(comp))

        # 2. If fewer components than agents, bisect largest multi-file cluster along min-cut
        while len(components) < k:
            splittable = [c for c in components if len(c) >= 2]
            if not splittable:
                break
            splittable.sort(key=lambda c: sum(file_cost[f] for f in c), reverse=True)
            big = splittable[0]
            components.remove(big)

            # Seed two maximally distant / weakly linked hubs
            best_pair = (big[0], big[-1])
            min_edge = float("inf")
            for i in range(len(big)):
                for j in range(i + 1, len(big)):
                    w = file_adj[big[i]].get(big[j], 0.0)
                    if w < min_edge:
                        min_edge = w
                        best_pair = (big[i], big[j])

            part_a = {best_pair[0]}
            part_b = {best_pair[1]}
            remaining = [f for f in big if f not in part_a and f not in part_b]
            for f in remaining:
                pull_a = sum(file_adj[f].get(a, 0.0) for a in part_a)
                pull_b = sum(file_adj[f].get(b, 0.0) for b in part_b)
                cost_a = sum(file_cost[x] for x in part_a)
                cost_b = sum(file_cost[x] for x in part_b)
                if pull_a > pull_b or (pull_a == pull_b and cost_a <= cost_b):
                    part_a.add(f)
                else:
                    part_b.add(f)
            components.append(sorted(part_a))
            components.append(sorted(part_b))

        # 3. Greedy balanced bin-packing of intact clusters onto `k` agent buckets
        components.sort(key=lambda c: sum(file_cost[f] for f in c), reverse=True)
        buckets: list[list[str]] = [[] for _ in range(k)]
        bucket_weights = [0 for _ in range(k)]
        for comp in components:
            idx = min(range(k), key=lambda i: (bucket_weights[i], len(buckets[i])))
            buckets[idx].extend(comp)
            bucket_weights[idx] += sum(file_cost[f] for f in comp)

        return {slots[i]: sorted(buckets[i]) for i in range(k)}

    def snapshot_subgraph(self, limit: int = 150) -> dict[str, Any]:
        """Return top connected symbols + dependency edges for Mission Control UI `/api/graph`."""
        self.sync_from_db()
        sym_nodes = [n for n in self.nodes.values() if n.id.startswith("sym:") or n.kind in ("file", "test")]
        # Prefer symbol nodes with highest degree (in + out), then file nodes
        scored = sorted(
            sym_nodes,
            key=lambda n: (
                n.id.startswith("sym:"),
                len(self.in_edges.get(n.id, [])) + len(self.out_edges.get(n.id, [])),
                n.rel_path,
            ),
            reverse=True,
        )[:limit]
        chosen_ids = {n.id for n in scored}
        edges_out: list[dict[str, Any]] = []
        for nid in chosen_ids:
            for e in self.out_edges.get(nid, []):
                if e.dst in chosen_ids and e.kind != "DEFINES":
                    edges_out.append(
                        {"src": e.src, "dst": e.dst, "kind": e.kind, "weight": e.weight}
                    )
        return {
            "nodes": [
                {
                    "id": n.id,
                    "kind": n.kind,
                    "rel_path": n.rel_path,
                    "name": n.name,
                    "signature": n.signature,
                    "sig_hash": n.sig_hash,
                    "start_line": n.start_line,
                    "end_line": n.end_line,
                    "degree": len(self.in_edges.get(n.id, [])) + len(self.out_edges.get(n.id, [])),
                }
                for n in scored
            ],
            "edges": edges_out[:300],
            "total_nodes": len(self.nodes),
            "total_edges": sum(len(v) for v in self.out_edges.values()),
        }
