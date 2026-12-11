"""Deterministic logical clock used by scenarios and convergence checks."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class LogicalClock:
    now_ms: int = 0

    def advance(self, delta_ms: int) -> int:
        if delta_ms < 0:
            raise ValueError("logical clock cannot move backwards")
        self.now_ms += int(delta_ms)
        return self.now_ms

    def set(self, now_ms: int) -> int:
        if now_ms < self.now_ms:
            raise ValueError("logical clock cannot move backwards")
        self.now_ms = int(now_ms)
        return self.now_ms
