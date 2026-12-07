"""版本化规则包与两道工序的纯函数实现。

每个发布版本都带 ``organize``（整理文件）与 ``index``（生成索引）两套配套规则。
不同版本的输出结构、标记和统计口径明显不同，便于在演练结果中直接区分
“任务接单时钉住的版本”与“两道工序实际使用的版本”。

规则本身是确定性的：同样的输入 + 同样的版本永远得到同样的结果，
因此处理实例崩溃后重放不会产生第二份结果。
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence

# ---------------------------------------------------------------------------
# 规则包：版本 -> 两道工序配套参数
# ---------------------------------------------------------------------------

PACKS: Dict[str, Dict[str, Any]] = {
    "v1": {
        "version": "v1",
        "label": "经典规整 + 词项清单（v1）",
        "org_marker": "ORG-RULE-v1",
        "idx_marker": "IDX-RULE-v1",
        "org_mode": "sort-asc",
        "idx_mode": "token-list",
        "org_work_ms": 40,
        "idx_work_ms": 40,
        "description": "整理：去空行后按字典序排序；索引：词频清单 + 来源定位。",
    },
    "v2": {
        "version": "v2",
        "label": "去重归一 + 倒排索引（v2）",
        "org_marker": "ORG-RULE-v2",
        "idx_marker": "IDX-RULE-v2",
        "org_mode": "dedupe-lower",
        "idx_mode": "inverted-json",
        "org_work_ms": 80,
        "idx_work_ms": 80,
        "description": "整理：小写化、压缩空白、按首次出现去重；索引：JSON 倒排表（词项 -> 记录位置）。",
    },
    "v3": {
        "version": "v3",
        "label": "分类归组 + 分片索引（v3）",
        "org_marker": "ORG-RULE-v3",
        "idx_marker": "IDX-RULE-v3",
        "org_mode": "group-category",
        "idx_mode": "category-shard",
        "org_work_ms": 120,
        "idx_work_ms": 120,
        "description": "整理：按 error/warn/config/csv-data/info 分类归组；索引：按类别生成分片词项索引。",
    },
}

VERSION_ORDER = ["v1", "v2", "v3"]

_TOKEN_RE = re.compile(r"[A-Za-z0-9_.\-]+")
_KEYVALUE_RE = re.compile(r"^[A-Za-z0-9_.\-]+\s*=")


class RuleError(ValueError):
    """规则执行或输入数据不合法。"""


def get_pack(version: str) -> Dict[str, Any]:
    if version not in PACKS:
        raise RuleError(f"未知规则版本: {version!r}（已知: {', '.join(PACKS)}）")
    return PACKS[version]


def validate_files(input_dir: str | Path, files: Sequence[str]) -> List[Path]:
    """把任务引用的文件名限制在输入目录内，返回真实路径列表。"""
    base = Path(input_dir).resolve()
    if not base.is_dir():
        raise RuleError(f"输入目录不存在: {base}")
    if not files:
        raise RuleError("任务没有携带任何文件")
    paths: List[Path] = []
    for name in files:
        if not isinstance(name, str) or not name:
            raise RuleError(f"非法文件名: {name!r}")
        # 只允许纯文件名，杜绝路径穿越
        if name in (".", "..") or "/" in name or "\\" in name or "\x00" in name:
            raise RuleError(f"非法文件名（只允许输入目录内的纯文件名）: {name!r}")
        path = (base / name).resolve()
        if path.parent != base or not path.is_file():
            raise RuleError(f"输入文件不存在或不在输入目录内: {name}")
        paths.append(path)
    return paths


def _read_records(paths: Sequence[Path]) -> tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    records: List[Dict[str, Any]] = []
    files_meta: List[Dict[str, Any]] = []
    for path in paths:
        text = path.read_text(encoding="utf-8")
        lines = text.splitlines()
        files_meta.append({"name": path.name, "bytes": path.stat().st_size, "lines": len(lines)})
        for idx, line in enumerate(lines, start=1):
            records.append({"file": path.name, "line": idx, "text": line})
    return records, files_meta


def _fingerprint(obj: Any) -> str:
    raw = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]


def _sleep_ms(ms: int, wait: Callable[[float], None] = time.sleep) -> None:
    if ms and ms > 0:
        wait(ms / 1000.0)


# ---------------------------------------------------------------------------
# 工序一：整理文件
# ---------------------------------------------------------------------------

def _categorize(text: str) -> str:
    stripped = text.strip()
    low = stripped.lower()
    if stripped.startswith("[") and stripped.endswith("]"):
        return "config"
    if "error" in low or "fatal" in low or "traceback" in low:
        return "error"
    if "warn" in low:
        return "warn"
    if _KEYVALUE_RE.match(stripped):
        return "config"
    if "," in stripped and re.match(r"^[\w\-]+,", stripped):
        return "csv-data"
    return "info"


def organize_rule(
    version: str,
    task_id: str,
    files: Sequence[str],
    input_dir: str | Path,
    wait: Callable[[float], None] = time.sleep,
    extra_delay_ms: int = 0,
) -> Dict[str, Any]:
    """执行第一道工序，返回可序列化的整理产物（organize artifact）。"""
    pack = get_pack(version)
    _sleep_ms(int(pack.get("org_work_ms", 0)) + int(extra_delay_ms or 0), wait)

    paths = validate_files(input_dir, files)
    records, files_meta = _read_records(paths)
    if not records:
        raise RuleError(f"任务 {task_id} 的输入文件全部为空")

    mode = pack["org_mode"]
    if mode == "sort-asc":
        ordered = sorted(r["text"].strip() for r in records if r["text"].strip())
        body: Dict[str, Any] = {"mode": mode, "ordered_text": ordered}
    elif mode == "dedupe-lower":
        seen = set()
        ordered = []
        for r in records:
            normalized = re.sub(r"\s+", " ", r["text"].strip().lower())
            if normalized and normalized not in seen:
                seen.add(normalized)
                ordered.append(normalized)
        body = {"mode": mode, "normalize": "lowercase + collapse-whitespace + dedupe-first-seen",
                "ordered_text": ordered}
    elif mode == "group-category":
        groups: Dict[str, List[str]] = {}
        for r in records:
            cat = _categorize(r["text"])
            groups.setdefault(cat, []).append(r["text"].strip())
        counts = {cat: len(items) for cat, items in groups.items()}
        body = {"mode": mode, "categories": ["error", "warn", "config", "csv-data", "info"],
                "category_counts": counts, "groups": groups}
    else:  # pragma: no cover - 配置兜底
        raise RuleError(f"未知整理模式: {mode}")

    artifact = {
        "task_id": task_id,
        "version": version,
        "stage": "organize",
        "rule_label": pack["label"],
        "marker": pack["org_marker"],
        "mode": mode,
        "files": files_meta,
        "records": records,
        "body": body,
        "fingerprint": _fingerprint(records),
    }
    return artifact


# ---------------------------------------------------------------------------
# 工序二：生成索引
# ---------------------------------------------------------------------------

def _tokenize(text: str, lower: bool = False) -> List[str]:
    tokens = _TOKEN_RE.findall(text)
    if lower:
        tokens = [t.lower() for t in tokens]
    return tokens


def index_rule(
    version: str,
    artifact: Dict[str, Any],
    wait: Callable[[float], None] = time.sleep,
    extra_delay_ms: int = 0,
) -> Dict[str, Any]:
    """基于第一道工序的产物执行第二道工序，返回最终索引结果。"""
    pack = get_pack(version)
    if artifact.get("version") != version:
        raise RuleError(
            f"索引规则版本 {version} 与整理产物版本 {artifact.get('version')} 不一致；"
            "任务必须按接单时版本贯穿两道工序"
        )
    _sleep_ms(int(pack.get("idx_work_ms", 0)) + int(extra_delay_ms or 0), wait)

    records: List[Dict[str, Any]] = artifact["records"]
    files_meta = artifact.get("files", [])
    mode = pack["idx_mode"]

    if mode == "token-list":
        term_counts: Dict[str, int] = {}
        locations: Dict[str, List[str]] = {}
        for r in records:
            loc = f'{r["file"]}:{r["line"]}'
            for term in _tokenize(r["text"]):
                term_counts[term] = term_counts.get(term, 0) + 1
                locations.setdefault(term, []).append(loc)
        entries = [{"term": t, "count": c} for t, c in sorted(term_counts.items())]
        tokens_total = sum(term_counts.values())
        preview = [f"{e['term']}×{e['count']}" for e in entries[:8]]
        index = {"entries": entries, "locations": locations}
        headline = (
            f"{pack['idx_marker']} 词频清单：{len(files_meta)} 文件 / {len(records)} 行 / "
            f"{len(entries)} 词项 / {tokens_total} 词次（整理标记 {pack['org_marker']}）"
        )
        stats = {"files": len(files_meta), "lines": len(records),
                 "terms": len(entries), "tokens": tokens_total}

    elif mode == "inverted-json":
        postings: Dict[str, List[int]] = {}
        for pos, r in enumerate(records):
            for term in set(_tokenize(r["text"], lower=True)):
                postings.setdefault(term, []).append(pos)
        sorted_postings = {term: postings[term] for term in sorted(postings)}
        posting_total = sum(len(v) for v in sorted_postings.values())
        preview = [
            f"{term} -> [{', '.join(map(str, locs[:4]))}"
            f"{'…' if len(locs) > 4 else ''}]"
            for term, locs in list(sorted_postings.items())[:8]
        ]
        index = {"postings": sorted_postings}
        headline = (
            f"{pack['idx_marker']} JSON 倒排表：{len(files_meta)} 文件 / {len(records)} 记录 / "
            f"{len(sorted_postings)} 词项 / {posting_total} 倒排位置（整理标记 {pack['org_marker']}）"
        )
        stats = {"files": len(files_meta), "lines": len(records),
                 "terms": len(sorted_postings), "postings": posting_total}

    elif mode == "category-shard":
        groups = artifact["body"].get("groups", {})
        shards: Dict[str, Any] = {}
        preview: List[str] = []
        for cat in artifact["body"].get("categories", list(groups.keys())):
            texts = groups.get(cat, [])
            counts: Dict[str, int] = {}
            for text in texts:
                for term in _tokenize(text, lower=True):
                    counts[term] = counts.get(term, 0) + 1
            terms = [{"term": t, "count": c} for t, c in sorted(counts.items())]
            shards[cat] = {"lines": len(texts), "terms": len(terms),
                           "tokens": sum(t["count"] for t in terms), "entries": terms}
            preview.append(f"{cat}: {len(texts)} 行 / {len(terms)} 词项")
        index = {"shards": shards}
        counts_str = " ".join(
            f"{cat}={shards[cat]['lines']}" for cat in shards
        )
        headline = (
            f"{pack['idx_marker']} 类别分片索引：{len(files_meta)} 文件 / {len(records)} 行；{counts_str}"
            f"（整理标记 {pack['org_marker']}）"
        )
        stats = {"files": len(files_meta), "lines": len(records),
                 "categories": {c: shards[c]["lines"] for c in shards}}
    else:  # pragma: no cover
        raise RuleError(f"未知索引模式: {mode}")

    return {
        "task_id": artifact["task_id"],
        "version": version,
        "stage": "index",
        "rule_label": pack["label"],
        "markers": {"organize": pack["org_marker"], "index": pack["idx_marker"]},
        "scheme": mode,
        "stats": stats,
        "headline": headline,
        "preview": preview,
        "index": index,
        "artifact_fingerprint": artifact.get("fingerprint"),
    }


def result_version_markers(result: Dict[str, Any]) -> Dict[str, str]:
    """从最终结果中取出两道工序实际使用的版本标记。"""
    markers = result.get("markers", {})
    return {"organize_marker": markers.get("organize", ""), "index_marker": markers.get("index", "")}
