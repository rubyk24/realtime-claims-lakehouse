"""Data contracts: read an event, convert its types, and say exactly what is wrong with it.

The whole contract becomes one projection, so checking twenty rules costs one pass over the
data and no Python per row.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

UNREADABLE = "payload.unreadable"
_CORRUPT = "_corrupt"


@dataclass(frozen=True)
class Field:
    name: str
    path: str
    type: str
    required: bool = False
    one_of: tuple[str, ...] = ()
    pattern: str | None = None
    min: float | None = None
    max: float | None = None
    action: str = "reject"

    @property
    def is_list(self) -> bool:
        return self.type.startswith("array")

    def value(self, raw: Column) -> Column:
        if self.is_list:
            tidy = F.transform(raw, lambda x: F.upper(F.trim(x)))
            return F.coalesce(F.filter(tidy, lambda x: F.length(x) > 0), F.array().cast(self.type))
        text = F.nullif(F.trim(raw), F.lit(""))
        return text if self.type == "string" else text.try_cast(self.type)

    def broken(self, raw: Column) -> list[tuple[str, Column]]:
        """(rule id, condition that means the rule is broken)"""
        if self.is_list:
            return []
        text, value = F.nullif(F.trim(raw), F.lit("")), self.value(raw)
        checks: list[tuple[str, Column]] = []
        if self.required:
            checks.append(("required", text.isNull()))
        if self.type != "string":
            checks.append(("type", text.isNotNull() & value.isNull()))
        if self.one_of:
            checks.append(("one_of", ~value.isin(*self.one_of)))
        if self.pattern:
            checks.append(("pattern", ~value.rlike(self.pattern)))
        if self.min is not None:
            checks.append(("min", value < F.lit(self.min)))
        if self.max is not None:
            checks.append(("max", value > F.lit(self.max)))
        return [(f"{self.name}.{kind}", condition) for kind, condition in checks]


@dataclass(frozen=True)
class Rule:
    """A check across fields. `must` is SQL; a missing value never breaks it."""

    id: str
    must: str
    action: str = "reject"


@dataclass(frozen=True)
class Contract:
    dataset: str
    fields: tuple[Field, ...]
    rules: tuple[Rule, ...]

    @classmethod
    def load(cls, path: str | Path) -> Contract:
        spec = yaml.safe_load(Path(path).read_text())
        fields = []
        for name, options in spec["fields"].items():
            options = dict(options)
            options["one_of"] = tuple(options.get("one_of", ()))
            fields.append(Field(name=name, **options))
        rules = tuple(Rule(**rule) for rule in spec.get("rules", []))
        return cls(spec["dataset"], tuple(fields), rules)

    @property
    def text_schema(self) -> T.StructType:
        """The event's shape with every leaf left as text."""
        tree: dict = {}
        for field in self.fields:
            *parents, leaf = field.path.split(".")
            node = tree
            for parent in parents:
                node = node.setdefault(parent, {})
            node[leaf] = T.ArrayType(T.StringType()) if field.is_list else T.StringType()

        def struct(node: dict) -> T.StructType:
            return T.StructType(
                [T.StructField(k, struct(v) if isinstance(v, dict) else v) for k, v in node.items()]
            )

        return struct(tree).add(_CORRUPT, T.StringType())

    def check(self, events: DataFrame, payload: str = "value") -> DataFrame:
        """Adds the typed fields, `failed_rules` and `warnings` to each event."""
        options = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": _CORRUPT}
        parsed = events.withColumn("_raw", F.from_json(F.col(payload), self.text_schema, options))
        unreadable = F.col("_raw").isNull() | F.col(f"_raw.{_CORRUPT}").isNotNull()

        typed = parsed.withColumns({f.name: f.value(F.col(f"_raw.{f.path}")) for f in self.fields})
        broken = [
            (rule_id, field.action, condition)
            for field in self.fields
            for rule_id, condition in field.broken(F.col(f"_raw.{field.path}"))
        ]
        broken += [(rule.id, rule.action, ~F.coalesce(F.expr(rule.must), F.lit(True))) for rule in self.rules]

        def ids(action: str) -> Column:
            hits = [F.when(condition, F.lit(rule_id)) for rule_id, act, condition in broken if act == action]
            if not hits:
                return F.array().cast("array<string>")
            return F.filter(F.array(*hits), lambda x: x.isNotNull())

        none = F.array().cast("array<string>")
        return typed.withColumns(
            {
                "failed_rules": F.when(unreadable, F.array(F.lit(UNREADABLE))).otherwise(ids("reject")),
                "warnings": F.when(unreadable, none).otherwise(ids("warn")),
            }
        ).drop("_raw")
