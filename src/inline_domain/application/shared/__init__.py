"""Keep optional report caches out of the file-only alert input path."""
from importlib import import_module

_EXPORTS = {
    "InMemoryFeaturesSource": "decorated_features",
    "fetch_decorated_features": "decorated_features",
    "get_decision_signature": "decision_signature",
    "get_scope_decision_signature": "decision_signature",
}
__all__ = list(_EXPORTS)


def __getattr__(name: str):
    if name not in _EXPORTS:
        raise AttributeError(name)
    return getattr(import_module(f"{__name__}.{_EXPORTS[name]}"), name)
