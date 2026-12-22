"""Phase 9.0 deterministic national report engine (stdlib + polars only).

Submodules:
- grouping: shared six-dimension grouping rules (used by master builder, API and tests)
- definitions: six-dimension definitions, formulas, NBS region mapping
- factpack_builder: deterministic factpack construction from release + master CSV
- renderer: contract-compliant report JSON renderer (pure stdlib)
- svg_charts / exporters: offline vector SVG and Markdown/HTML exporters (pure stdlib)
- validate: deterministic report validator (pure stdlib)
"""

__version__ = "9.0.0"

__all__ = [
    "grouping",
    "definitions",
    "factpack_builder",
    "renderer",
    "svg_charts",
    "exporters",
    "validate",
]
