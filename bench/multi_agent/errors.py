"""One error type for every failure the CLI reports. `code` is stable and machine-readable."""
from __future__ import annotations


class ToolError(Exception):
    def __init__(self, code: str, message: str, **details):
        super().__init__(message)
        self.code = code
        self.details = details

    def to_dict(self) -> dict:
        return {'error': self.code, 'message': str(self), **self.details}
