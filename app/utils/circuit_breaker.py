"""
Circuit Breaker pattern for external calls (webhook delivery, etc.)

Implements a classic three-state circuit breaker:
  CLOSED   → requests pass through normally
  OPEN     → requests fail-fast (don't even try the call)
  HALF_OPEN → a single probe request is allowed to test recovery

This protects the worker pool from being blocked by an unresponsive
webhook endpoint. Instead of N workers all timing out against a dead
server, the circuit opens after `failure_threshold` consecutive failures
and stays open for `recovery_timeout` seconds. After that, a single
probe request decides whether to close or re-open the circuit.

Thread-safety: uses a threading.Lock so it's safe in both prefork
and thread-pool Celery configurations.

Design pattern reference:
  Martin Fowler – "CircuitBreaker" (2014)
  https://martinfowler.com/bliki/CircuitBreaker.html
"""
from __future__ import annotations

import logging
import threading
import time
from enum import Enum
from typing import Any, Callable

logger = logging.getLogger(__name__)


class CircuitState(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreakerError(Exception):
    """Raised when the circuit is open and the call is rejected."""

    def __init__(self, name: str, recovery_in: float) -> None:
        super().__init__(
            f"Circuit breaker '{name}' is OPEN. "
            f"Recovery probe in {recovery_in:.1f}s."
        )
        self.name = name
        self.recovery_in = recovery_in


class CircuitBreaker:
    """
    Thread-safe circuit breaker with configurable thresholds.

    Usage:
        cb = CircuitBreaker("webhooks", failure_threshold=5, recovery_timeout=30)

        try:
            result = cb.call(some_function, arg1, arg2)
        except CircuitBreakerError:
            # circuit is open – skip the call
            pass
    """

    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        success_threshold: int = 2,
    ) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.success_threshold = success_threshold

        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._success_count = 0
        self._last_failure_time: float = 0.0
        self._lock = threading.Lock()

        # Metrics
        self.total_calls = 0
        self.total_successes = 0
        self.total_failures = 0
        self.total_rejected = 0

    @property
    def state(self) -> CircuitState:
        with self._lock:
            if self._state == CircuitState.OPEN:
                # Check if recovery timeout has elapsed → transition to HALF_OPEN
                if time.monotonic() - self._last_failure_time >= self.recovery_timeout:
                    self._state = CircuitState.HALF_OPEN
                    self._success_count = 0
                    logger.info(
                        "Circuit '%s': OPEN → HALF_OPEN (probing)", self.name
                    )
            return self._state

    def call(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """
        Execute `func` through the circuit breaker.

        Raises CircuitBreakerError if the circuit is OPEN.
        """
        current_state = self.state  # property handles OPEN→HALF_OPEN transition

        if current_state == CircuitState.OPEN:
            time_since = time.monotonic() - self._last_failure_time
            recovery_in = max(0, self.recovery_timeout - time_since)
            self.total_rejected += 1
            raise CircuitBreakerError(self.name, recovery_in)

        self.total_calls += 1
        try:
            result = func(*args, **kwargs)
            self._on_success()
            return result
        except Exception as exc:
            self._on_failure()
            raise

    def _on_success(self) -> None:
        with self._lock:
            self.total_successes += 1
            self._failure_count = 0
            if self._state == CircuitState.HALF_OPEN:
                self._success_count += 1
                if self._success_count >= self.success_threshold:
                    self._state = CircuitState.CLOSED
                    logger.info(
                        "Circuit '%s': HALF_OPEN → CLOSED (recovered)", self.name
                    )
            else:
                self._state = CircuitState.CLOSED

    def _on_failure(self) -> None:
        with self._lock:
            self.total_failures += 1
            self._failure_count += 1
            self._last_failure_time = time.monotonic()
            if self._state == CircuitState.HALF_OPEN:
                # Probe failed → re-open
                self._state = CircuitState.OPEN
                logger.warning(
                    "Circuit '%s': HALF_OPEN → OPEN (probe failed)", self.name
                )
            elif self._failure_count >= self.failure_threshold:
                self._state = CircuitState.OPEN
                logger.warning(
                    "Circuit '%s': CLOSED → OPEN after %d consecutive failures",
                    self.name,
                    self._failure_count,
                )

    def get_metrics(self) -> dict:
        """Return circuit breaker metrics for observability."""
        return {
            "name": self.name,
            "state": self.state.value,
            "failure_count": self._failure_count,
            "total_calls": self.total_calls,
            "total_successes": self.total_successes,
            "total_failures": self.total_failures,
            "total_rejected": self.total_rejected,
            "failure_threshold": self.failure_threshold,
            "recovery_timeout_seconds": self.recovery_timeout,
        }

    def reset(self) -> None:
        """Manually reset the breaker (e.g., from an admin endpoint)."""
        with self._lock:
            self._state = CircuitState.CLOSED
            self._failure_count = 0
            self._success_count = 0
            logger.info("Circuit '%s' manually reset to CLOSED", self.name)
