"""DataContract — loads YAML, provides accessors and system prompt generation."""

from __future__ import annotations

import enum
import json
import logging
from pathlib import Path
from typing import TYPE_CHECKING

import yaml

from agentic_data_contracts._yaml_load import load_yaml
from agentic_data_contracts.core.pinning import digest_bytes, normalize_newlines
from agentic_data_contracts.core.principal import principal_in_scope
from agentic_data_contracts.core.schema import (
    DataContractSchema,
    Domain,
    Enforcement,
    SemanticRule,
)

if TYPE_CHECKING:
    from datetime import date

    from agentic_data_contracts.adapters.base import DatabaseAdapter
    from agentic_data_contracts.core.prompt import PromptRenderer
    from agentic_data_contracts.core.schema import (
        SemanticSource as SemanticSourceConfig,
    )
    from agentic_data_contracts.core.staleness import StaleFinding
    from agentic_data_contracts.semantic.base import SemanticSource
    from agentic_data_contracts.semantic.layered import LayeredSource


logger = logging.getLogger(__name__)


class _Default(enum.Enum):
    """Sentinel for "load the contract's own semantic source".

    ``None`` already means "render without a source", so the default needs a
    value of its own. A one-member enum narrows cleanly for type checkers.
    """

    TOKEN = enum.auto()


_LOAD_FROM_CONFIG = _Default.TOKEN


class SemanticSourceUnavailableError(RuntimeError):
    """A contract declares a semantic source that could not be loaded.

    Deliberately **not** a subclass of ``FileNotFoundError`` so generic
    file-error handling in a calling application cannot silently swallow it.
    A declared-but-unavailable semantic source is a governance failure: the
    agent would otherwise run with relationship/metric enforcement and the
    discovery tools (``list_metrics``, ``lookup_metric``, ``lookup_relationships``)
    silently degraded. Enforcement construction fails closed instead.
    """


class DataContract:
    """Main entry point: load a YAML data contract and interact with it."""

    def __init__(self, schema: DataContractSchema) -> None:
        self.schema = schema
        self._tables_resolved: bool = False
        self._source_dir: Path | None = None

    @property
    def name(self) -> str:
        return self.schema.name

    @classmethod
    def from_yaml(cls, path: str | Path) -> DataContract:
        resolved = Path(path).resolve()
        contract = cls._from_text(
            resolved.read_text(encoding="utf-8"), name=str(resolved)
        )
        contract._source_dir = resolved.parent
        return contract

    @classmethod
    def from_yaml_string(cls, text: str) -> DataContract:
        return cls._from_text(text)

    @classmethod
    def _from_text(cls, text: str, *, name: str | None = None) -> DataContract:
        raw = load_yaml(text, name=name)
        schema = DataContractSchema.model_validate(raw)
        return cls(schema=schema)

    def has_wildcard_tables(self) -> bool:
        """Check if any schema uses wildcard ('*') for tables."""
        return any("*" in entry.tables for entry in self.schema.semantic.allowed_tables)

    def resolve_tables(self, adapter: DatabaseAdapter, *, force: bool = False) -> None:
        """Expand wildcard tables using the database adapter.

        Replaces ["*"] entries with actual table names from the database.
        Results are cached — subsequent calls are no-ops unless force=True.
        """
        if self._tables_resolved and not force:
            return
        for entry in self.schema.semantic.allowed_tables:
            if "*" in entry.tables:
                entry.tables = adapter.list_tables(entry.schema_)
        self._tables_resolved = True

    def allowed_table_names(self) -> list[str]:
        names: list[str] = []
        for entry in self.schema.semantic.allowed_tables:
            for table in entry.tables:
                if table == "*":
                    continue  # unresolved wildcard — skip
                names.append(f"{entry.schema_}.{table}")
        return names

    def allowed_table_names_for(self, principal: str | None) -> set[str]:
        """Return the set of qualified table names the given principal may access.

        Rules:
        - Table with neither allowed_principals nor blocked_principals → open to all.
        - Table with either field set and principal=None or "" → denied (fail-closed).
        - Table with allowed_principals set → principal must be in the list.
        - Table with blocked_principals set → principal must not be in the list.

        Note: ``resolve_principal()`` passes ``""`` through unchanged; this method
        treats ``""`` as unauthenticated for policy decisions. The split keeps the
        resolver neutral and concentrates access-policy in
        :func:`principal_in_scope`, which is the single source of truth shared
        with per-rule principal scoping in the Validator.
        """
        result: set[str] = set()
        for entry in self.schema.semantic.allowed_tables:
            if not principal_in_scope(
                principal, entry.allowed_principals, entry.blocked_principals
            ):
                continue
            for table in entry.tables:
                if table == "*":
                    continue
                result.add(f"{entry.schema_}.{table}")
        return result

    def block_rules(self) -> list[SemanticRule]:
        return [
            r for r in self.schema.semantic.rules if r.enforcement == Enforcement.BLOCK
        ]

    def warn_rules(self) -> list[SemanticRule]:
        return [
            r for r in self.schema.semantic.rules if r.enforcement == Enforcement.WARN
        ]

    def get_domain(self, name: str) -> Domain | None:
        """Find a domain by exact name, or None."""
        for d in self.schema.semantic.domains:
            if d.name == name:
                return d
        return None

    def log_rules(self) -> list[SemanticRule]:
        return [
            r for r in self.schema.semantic.rules if r.enforcement == Enforcement.LOG
        ]

    def to_sdk_config(self) -> dict[str, object]:
        """Generate Claude Agent SDK configuration from contract limits.

        Returns a dict of SDK options derived from contract resource/temporal
        constraints, suitable for passing to ClaudeAgentOptions.
        """
        config: dict[str, object] = {}
        res = self.schema.resources
        if res:
            if res.token_budget is not None:
                config["task_budget"] = res.token_budget
            if res.max_retries is not None:
                config["max_turns"] = res.max_retries
        return config

    def load_semantic_source(self) -> SemanticSource | None:
        """Load the semantic source declared by the contract.

        Prefers an inline snapshot (a frozen, self-contained contract — see
        :meth:`freeze_semantic_source`) over the external ``path``, so a contract
        rehydrated on another machine enforces identically with no file access.
        Returns None if no source is configured. A contract with
        ``semantic.sources`` loads them all as one
        :class:`~agentic_data_contracts.semantic.layered.LayeredSource`.
        """
        if self.schema.semantic.sources is not None:
            return self._load_layered_source()

        source_config = self.schema.semantic.source
        if source_config is None:
            return None

        if source_config.inline is not None:
            from agentic_data_contracts.semantic.yaml_source import YamlSource

            return YamlSource.from_raw(
                source_config.inline,
                expected_extras=source_config.expected_extras,
            )

        return self._load_semantic_source_from_file(source_config)

    def _load_layered_source(self) -> LayeredSource:
        """Load every ``semantic.sources`` entry, in order, as one merged source.

        Each entry loads as a single source would, except that a ``yaml`` entry
        loads in layered mode: its ``annotations`` become the layer's, and its
        cross-references are checked against the merged result instead of the
        file alone.
        """
        from agentic_data_contracts.semantic.layered import Layer, LayeredSource
        from agentic_data_contracts.semantic.yaml_source import YamlSource

        entries = self.schema.semantic.sources
        assert entries is not None  # `load_semantic_source` checked
        layers: list[Layer] = []
        for entry in entries:
            # The schema requires a name on every entry.
            assert entry.name is not None
            label = f"semantic.sources entry {entry.name!r}"
            try:
                if entry.inline is not None:
                    source: SemanticSource = YamlSource.from_raw(
                        entry.inline,
                        expected_extras=entry.expected_extras,
                        _layered=True,
                    )
                else:
                    source = self._load_semantic_source_from_file(
                        entry, layered=True, label=label
                    )
            except ValueError as e:
                # The loaders' messages name a field or a metric but not the
                # entry, and with several files that is the first thing to
                # know. `LayeredSource` names sources itself, so its errors,
                # raised after this loop, are left as they are.
                raise ValueError(f"{label}: {e}") from e
            is_yaml = isinstance(source, YamlSource)
            layers.append(
                Layer(
                    name=entry.name,
                    source=source,
                    annotations=source.layer_annotations if is_yaml else None,
                    overlay=is_yaml,
                )
            )
        return LayeredSource(layers)

    def _load_semantic_source_from_file(
        self,
        source_config: SemanticSourceConfig,
        *,
        layered: bool = False,
        label: str | None = None,
    ) -> SemanticSource:
        """Load a semantic source from its external ``path``, failing closed.

        *layered* loads a ``yaml`` source in layered mode, for a
        ``semantic.sources`` entry. *label* names that entry in warnings and
        errors; ``None`` keeps the single-source wording.
        """
        from agentic_data_contracts.semantic.cube import CubeSource
        from agentic_data_contracts.semantic.dbt import DbtSource
        from agentic_data_contracts.semantic.ossie import OssieSource
        from agentic_data_contracts.semantic.yaml_source import YamlSource

        source_type = source_config.type.lower()
        # How the warnings and errors below name the source. The single-source
        # wording is unchanged, so existing logs and messages read as before.
        where = (
            f"{label}, a {source_type!r} source"
            if label
            else f"a {source_type!r} semantic source"
        )
        path = source_config.path
        if path is None:
            raise SemanticSourceUnavailableError(
                f"Contract {self.name!r} declares {label or 'a semantic source'}"
                " with neither an inline snapshot nor a path."
            )
        if self._source_dir is not None and not Path(path).is_absolute():
            path = str(self._source_dir / path)

        loaders: dict[str, type] = {
            "yaml": YamlSource,
            "dbt": DbtSource,
            "cube": CubeSource,
            "ossie": OssieSource,
        }

        loader_cls = loaders.get(source_type)
        if loader_cls is None:
            msg = (
                f"Unknown semantic source type: '{source_type}'."
                f" Supported: {list(loaders.keys())}"
            )
            raise ValueError(msg)

        # Only YamlSource takes the policy; the others would raise TypeError on
        # the keyword. OssieSource is the near-miss: it *does* produce extras,
        # but they are synthesized by the parser under fixed keys, not authored
        # as free top-level sections — and Ossie's schema sets
        # ``additionalProperties: false`` throughout, so the typo this policy
        # guards against fails in the model's own validator, not here.
        kwargs: dict[str, object] = {}
        if loader_cls is OssieSource:
            kwargs["dialect"] = source_config.dialect
        elif source_config.dialect is not None:
            logger.warning(
                "Contract %r declares dialect %r on %s, but the setting applies"
                " only to 'ossie' sources and is being ignored.",
                self.name,
                source_config.dialect,
                where,
            )
        if loader_cls is YamlSource:
            kwargs["expected_extras"] = source_config.expected_extras
            if layered:
                kwargs["_layered"] = True
        elif source_config.expected_extras is not None:
            # Say so rather than dropping it. An author who writes
            # `expected_extras: []` believes strict mode is on; for an ossie
            # source — which does produce extras — the mismatch would otherwise
            # surface much later, as a load error on a frozen contract.
            logger.warning(
                "Contract %r declares expected_extras on %s, but the policy"
                " applies only to 'yaml' sources and is being ignored. Remove"
                " it, or move the declaration to a yaml source.",
                self.name,
                where,
            )

        # Fail closed: a declared source that cannot be loaded must raise a
        # governance-specific error, not a raw OSError/parse error an app might
        # catch as routine file handling and proceed under-enforcing. OSError
        # covers missing file, a directory path, and permission denial;
        # yaml.YAMLError a malformed YAML/Cube source; json.JSONDecodeError a
        # malformed dbt manifest. (Content errors past a successful parse — e.g. a
        # KeyError on a missing metric name — are out of scope: that is a
        # malformed-but-present source, which still fails loud, just not as this
        # type.)
        #
        # A pinned entry is read once: the bytes that are hashed are the bytes
        # that are parsed, so the file cannot change between check and use.
        # UnicodeDecodeError (non-UTF-8 content) fails closed the same way.
        text: str | None = None
        if source_config.digest is not None:
            try:
                data = Path(path).read_bytes()
            except OSError as exc:
                raise self._unavailable(where, path, label, exc) from exc
            actual = digest_bytes(data)
            if actual != source_config.digest:
                origin = (
                    f" (pinned origin: {source_config.origin})"
                    if source_config.origin
                    else ""
                )
                raise SemanticSourceUnavailableError(
                    f"Contract {self.name!r} pins {where} at {path!r} to"
                    f" {source_config.digest}, but the file's digest is"
                    f" {actual}: it differs from the pinned release{origin}."
                    " Refusing to build enforcement from an unverified"
                    " semantic source. Restore the pinned file, or update"
                    " `digest` after reviewing the change."
                )
            try:
                text = normalize_newlines(data).decode("utf-8")
            except UnicodeDecodeError as exc:
                raise self._unavailable(where, path, label, exc) from exc
        try:
            if text is not None:
                return loader_cls(path, _text=text, **kwargs)
            return loader_cls(path, **kwargs)
        except (
            OSError,
            yaml.YAMLError,
            json.JSONDecodeError,
            UnicodeDecodeError,
        ) as exc:
            raise self._unavailable(where, path, label, exc) from exc

    def _unavailable(
        self, where: str, path: str, label: str | None, exc: Exception
    ) -> SemanticSourceUnavailableError:
        remedy = (
            "Provide the file or remove the entry from `semantic.sources`."
            if label
            else "Provide the source file or remove `semantic.source` from"
            " the contract."
        )
        return SemanticSourceUnavailableError(
            f"Contract {self.name!r} declares {where} at {path!r}, but it"
            f" could not be loaded: {exc}. Refusing to build enforcement"
            " without the declared semantic source (this would silently"
            " drop relationship/metric enforcement and the discovery"
            f" tools). {remedy}"
        )

    def freeze_semantic_source(self, *, force: bool = False) -> None:
        """Snapshot the semantic source inline so the contract is self-contained.

        After freezing, ``model_dump`` → rehydrate preserves relationship/metric
        enforcement with no filesystem access — the contract artifact carries its
        own semantics (the basis for publishing a portable, content-addressed
        contract, e.g. as an ARD ``data-contract`` attestation). Captures metrics,
        relationships, metric impacts, and table column-schemas.

        Clears the external ``path``, ``dialect``, ``digest`` and ``origin``
        (spent: the snapshot holds the expressions it chose, and the pin was
        verified when the file was read) and normalizes ``type`` to ``"yaml"`` once
        frozen: the path is machine-specific (so it must not enter the content
        address or leak into a published catalog), and the inline snapshot always
        rehydrates as a :class:`YamlSource`. A non-``yaml`` source's
        ``expected_extras``, which its loader ignored, becomes the sorted extras
        keys in the snapshot, as on the layered path. Idempotent; a no-op when
        no source is configured, when one is already frozen (unless ``force``),
        or when there is no ``path`` to (re)load from. Loads from the external
        source, so it fails closed (:class:`SemanticSourceUnavailableError`) if
        it is unavailable.

        A layered contract (``semantic.sources``) freezes into the same shape:
        the entries are loaded and merged, the result becomes one inline
        ``source``, and ``sources`` is cleared. ``expected_extras`` is then the
        sorted extras keys present in the merged result when any entry declared
        a policy (so the snapshot rehydrates strictly, ``ossie_*`` sections
        included), else ``None``. ``force`` is ignored there: a layered contract
        always has entries to load from, and is never already frozen while
        ``sources`` is set.
        """
        from agentic_data_contracts.semantic.base import (
            ExtensibleSemanticSource,
            dump_semantic_source,
        )

        semantic = self.schema.semantic
        if semantic.sources is not None:
            from agentic_data_contracts.core.schema import (
                SemanticSource as SemanticSourceConfig,
            )

            merged = self._load_layered_source()
            has_policy = any(e.expected_extras is not None for e in semantic.sources)
            semantic.source = SemanticSourceConfig(
                type="yaml",
                inline=dump_semantic_source(merged),
                expected_extras=sorted(merged.get_extras()) if has_policy else None,
            )
            semantic.sources = None
            return

        source_config = self.schema.semantic.source
        if source_config is None:
            return
        if source_config.inline is not None and not force:
            return
        # Nothing to (re)load from — an inline-only contract is already its own
        # source; force cannot improve on it.
        if source_config.path is None:
            return
        loaded = self._load_semantic_source_from_file(source_config)
        source_config.inline = dump_semantic_source(loaded)
        source_config.path = None
        if (
            source_config.type.lower() != "yaml"
            and source_config.expected_extras is not None
        ):
            # The original loader ignored the policy (it applies to `yaml` only),
            # but the snapshot rehydrates as `yaml`, which would enforce it
            # against extras the parser synthesized. As on the layered path, the
            # policy becomes the extras the snapshot holds.
            extras = (
                loaded.get_extras()
                if isinstance(loaded, ExtensibleSemanticSource)
                else {}
            )
            source_config.expected_extras = sorted(extras)
        source_config.type = "yaml"
        # Spent: the snapshot holds the expressions it chose, and the pin
        # checked the file it was taken from. `digest` is invalid beside
        # `inline`, and `origin` labels a file that is no longer referenced.
        source_config.dialect = None
        source_config.digest = None
        source_config.origin = None

    def find_stale(
        self,
        semantic_source: SemanticSource | None = None,
        *,
        threshold_days: int = 90,
        today: date | None = None,
    ) -> list[StaleFinding]:
        """Return governance artefacts whose review is missing or expired.

        Convenience entry point that pulls metrics and metric impacts from an
        optional ``SemanticSource`` and delegates to :func:`find_stale_reviews`.
        Pass no source to check only domain-level staleness.
        """
        from agentic_data_contracts.core.staleness import find_stale_reviews

        impacts = (
            semantic_source.get_metric_impacts() if semantic_source is not None else []
        )
        metrics = semantic_source.get_metrics() if semantic_source is not None else []
        return find_stale_reviews(
            self, impacts, metrics=metrics, threshold_days=threshold_days, today=today
        )

    def to_system_prompt(
        self,
        semantic_source: SemanticSource | None | _Default = _LOAD_FROM_CONFIG,
        *,
        renderer: PromptRenderer | None = None,
        principal: str | None = None,
    ) -> str:
        """Generate a formatted system prompt section for an AI agent.

        Args:
            semantic_source: The semantic source for metric/relationship data.
                Left out, the contract's configured source is loaded, the same
                default as ``create_tools()``, so the prompt can name the
                metrics the tools already know; a declared source that cannot
                be loaded raises ``SemanticSourceUnavailableError``, as it does
                there. Pass ``None`` to render without a source (the v0.64.0
                rendering), or a source to use instead of the configured one.
                Callers that already hold a loaded source should pass it, so it
                is not read twice.
            renderer: Optional custom prompt renderer. Defaults to XmlPromptRenderer.
            principal: Resolved caller identity. Renderers use this to filter
                per-principal sections (e.g. `required_filter_values`) so the
                prompt only exposes policy that applies to this caller.
        """
        if renderer is None:
            from agentic_data_contracts.core.prompt import XmlPromptRenderer

            renderer = XmlPromptRenderer()
        if semantic_source is _LOAD_FROM_CONFIG:
            semantic_source = self.load_semantic_source()
        return renderer.render(self, semantic_source, principal=principal)
