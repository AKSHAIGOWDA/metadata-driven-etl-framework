"""Configuration loader and topological dependency resolver."""

from dataclasses import dataclass, field
import json
from pathlib import Path
from typing import Dict, List


@dataclass(frozen=True)
class TableConfig:
    name: str
    source_path: str
    primary_key: str
    watermark_column: str
    depends_on: List[str] = field(default_factory=list)
    max_retries: int = 2
    validations: Dict[str, List[str]] = field(default_factory=dict)


def load_configs(config_path: str) -> List[TableConfig]:
    """Load table configs and return them in topological dependency order."""
    raw = json.loads(Path(config_path).read_text(encoding="utf-8"))
    configs = {t["name"]: TableConfig(**t) for t in raw["tables"]}
    return resolve_execution_order(configs)


def resolve_execution_order(configs: Dict[str, TableConfig]) -> List[TableConfig]:
    """Topologically sort tables based on depends_on; raises on missing or cyclic deps."""
    visited: Dict[str, str] = {}  # "visiting" | "done"
    ordered: List[TableConfig] = []

    def dfs(name: str) -> None:
        state = visited.get(name)
        if state == "done":
            return
        if state == "visiting":
            raise ValueError(f"Cyclic dependency detected involving '{name}'")
        if name not in configs:
            raise ValueError(f"Unknown dependency table '{name}'")

        visited[name] = "visiting"
        for dep in configs[name].depends_on:
            dfs(dep)
        visited[name] = "done"
        ordered.append(configs[name])

    for table_name in configs:
        dfs(table_name)
    return ordered
