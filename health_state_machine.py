"""Simulated gRPC Health Checking Protocol state machine.

This module models the interaction between a gRPC health server (Watch
streaming RPC), a client-side health state machine, and a proxy that caches
health statuses for routing decisions. It does NOT open real gRPC
connections; all inputs are discrete events.

Problems modeled:

* Out-of-order Watch responses (sequence numbers).
* Stale Watch streams from before a reconnect (stream generations).
* Connection breaks that must invalidate the authoritative state.
* A proxy cache that keeps SERVING entries forever, causing requests to be
  routed to backends that have transitioned to NOT_SERVING.
* Proxy restarts that clear the cache.

The output of a run is a RoutingReport describing, for every route_request
event, the backends that were actually available, the backends the proxy
would have picked, any misrouted requests, stale cache entries, and the
order in which backends recovered.
"""

import enum
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple


class HealthStatus(enum.Enum):
    """Statuses defined by grpc.health.v1.HealthCheckResponse."""

    UNKNOWN = 0
    SERVING = 1
    NOT_SERVING = 2
    SERVICE_UNKNOWN = 3

    @classmethod
    def parse(cls, value):
        if isinstance(value, cls):
            return value
        return cls[str(value).upper()]


ROUTABLE_STATUSES = frozenset({HealthStatus.SERVING})


@dataclass
class WatchResponse:
    """One message on a health Watch stream."""

    stream_id: int
    service: str
    backend: str
    status: HealthStatus
    seq: int


@dataclass
class BackendState:
    """Authoritative client-side view of one backend's health."""

    service: str
    backend: str
    status: HealthStatus = HealthStatus.UNKNOWN
    stream_id: Optional[int] = None
    last_seq: int = -1
    connected: bool = False


@dataclass
class StaleEvent:
    """A Watch response that was dropped instead of applied."""

    reason: str
    response: WatchResponse
    detail: str


@dataclass
class MisroutedRequest:
    """A request the proxy sent to a backend that was not routable."""

    request_id: str
    service: str
    backend: str
    cached_status: HealthStatus
    actual_status: HealthStatus


@dataclass
class RecoveryEvent:
    """A backend transition back to SERVING, in application order."""

    backend: str
    service: str
    from_status: HealthStatus
    seq: int
    stream_id: int


@dataclass
class RequestOutcome:
    """Routing decision for a single route_request event."""

    request_id: str
    service: str
    available_backends: List[str]
    proxy_selected: List[str]
    misrouted: List[MisroutedRequest] = field(default_factory=list)


@dataclass
class RoutingReport:
    """Aggregate result of replaying an event log."""

    outcomes: List[RequestOutcome] = field(default_factory=list)
    misrouted_requests: List[MisroutedRequest] = field(default_factory=list)
    stale_events: List[StaleEvent] = field(default_factory=list)
    recovery_order: List[RecoveryEvent] = field(default_factory=list)
    stale_cache_entries: List[Tuple[str, str, HealthStatus, HealthStatus]] = (
        field(default_factory=list)
    )


class ProxyCache:
    """Models a proxy that caches health statuses for routing.

    The cache is updated from Watch responses but, like the buggy proxy in
    the incident, it does not invalidate entries when a Watch stream
    disconnects: a SERVING entry can therefore outlive the backend's real
    health. A proxy restart clears the cache entirely.
    """

    def __init__(self):
        self._entries = {}  # type: Dict[Tuple[str, str], HealthStatus]

    def update(self, service, backend, status):
        self._entries[(service, backend)] = status

    def get(self, service, backend):
        return self._entries.get((service, backend), HealthStatus.UNKNOWN)

    def routable_backends(self, service, candidates):
        return [
            backend
            for backend in candidates
            if self._entries.get((service, backend)) in ROUTABLE_STATUSES
        ]

    def clear(self):
        self._entries.clear()

    def entries(self):
        return dict(self._entries)


class HealthStateMachine:
    """Replays health/routing events and computes routing outcomes."""

    def __init__(self):
        self._backends = {}  # type: Dict[Tuple[str, str], BackendState]
        self._active_streams = {}  # type: Dict[int, Tuple[str, str]]
        self.proxy_cache = ProxyCache()
        self.report = RoutingReport()

    def apply(self, event):
        """Apply one event dict and return the per-event result, if any."""
        event_type = event.get("type")
        handler = {
            "watch_response": self._on_watch_response,
            "stream_disconnect": self._on_stream_disconnect,
            "stream_reconnect": self._on_stream_reconnect,
            "proxy_restart": self._on_proxy_restart,
            "route_request": self._on_route_request,
        }.get(event_type)
        if handler is None:
            raise ValueError("unknown event type: %r" % (event_type,))
        return handler(event)

    def apply_all(self, events):
        """Apply an ordered iterable of event dicts."""
        results = []
        for event in events:
            results.append(self.apply(event))
        return results

    def _on_watch_response(self, event):
        response = WatchResponse(
            stream_id=int(event["stream_id"]),
            service=event["service"],
            backend=event["backend"],
            status=HealthStatus.parse(event["status"]),
            seq=int(event["seq"]),
        )
        key = (response.service, response.backend)
        state = self._backends.get(key)

        if response.stream_id not in self._active_streams:
            self.report.stale_events.append(
                StaleEvent(
                    reason="dead_stream",
                    response=response,
                    detail="stream %d is not connected" % response.stream_id,
                )
            )
            return None
        if state is not None and response.stream_id != state.stream_id:
            self.report.stale_events.append(
                StaleEvent(
                    reason="stale_stream",
                    response=response,
                    detail=(
                        "response from old stream %d; current stream is %s"
                        % (response.stream_id, state.stream_id)
                    ),
                )
            )
            return None
        if state is not None and response.seq <= state.last_seq:
            self.report.stale_events.append(
                StaleEvent(
                    reason="out_of_order",
                    response=response,
                    detail=(
                        "seq %d already covered by last_seq %d"
                        % (response.seq, state.last_seq)
                    ),
                )
            )
            return None

        if state is None:
            state = BackendState(
                service=response.service,
                backend=response.backend,
                stream_id=response.stream_id,
            )
            self._backends[key] = state

        previous = state.status
        state.status = response.status
        state.last_seq = response.seq
        self.proxy_cache.update(response.service, response.backend, response.status)

        if response.status == HealthStatus.SERVING and previous != HealthStatus.SERVING:
            self.report.recovery_order.append(
                RecoveryEvent(
                    backend=response.backend,
                    service=response.service,
                    from_status=previous,
                    seq=response.seq,
                    stream_id=response.stream_id,
                )
            )
        return state

    def _on_stream_disconnect(self, event):
        stream_id = int(event["stream_id"])
        key = self._active_streams.pop(stream_id, None)
        if key is None:
            return None
        state = self._backends.get(key)
        if state is not None and state.stream_id == stream_id:
            # The authoritative state must not survive a broken connection;
            # the proxy cache intentionally keeps its entry (the bug).
            state.status = HealthStatus.UNKNOWN
            state.connected = False
        return state

    def _on_stream_reconnect(self, event):
        stream_id = int(event["stream_id"])
        service = event["service"]
        backend = event["backend"]
        key = (service, backend)
        state = self._backends.get(key)
        if state is None:
            state = BackendState(service=service, backend=backend)
            self._backends[key] = state
        state.stream_id = stream_id
        state.last_seq = -1
        state.connected = True
        state.status = HealthStatus.UNKNOWN
        self._active_streams[stream_id] = key
        return state

    def _on_proxy_restart(self, event):
        self.proxy_cache.clear()
        return None

    def _on_route_request(self, event):
        request_id = str(event.get("request_id", len(self.report.outcomes)))
        service = event["service"]
        candidates = sorted(
            state.backend
            for (svc, _), state in self._backends.items()
            if svc == service
        )
        available = [
            backend
            for backend in candidates
            if self._backends[(service, backend)].status in ROUTABLE_STATUSES
        ]
        proxy_selected = self.proxy_cache.routable_backends(service, candidates)

        misrouted = []
        for backend in proxy_selected:
            actual = self._backends[(service, backend)].status
            if actual not in ROUTABLE_STATUSES:
                misrouted.append(
                    MisroutedRequest(
                        request_id=request_id,
                        service=service,
                        backend=backend,
                        cached_status=self.proxy_cache.get(service, backend),
                        actual_status=actual,
                    )
                )
        self.report.misrouted_requests.extend(misrouted)

        for backend in candidates:
            cached = self.proxy_cache.get(service, backend)
            actual = self._backends[(service, backend)].status
            if cached != actual:
                entry = (service, backend, cached, actual)
                if entry not in self.report.stale_cache_entries:
                    self.report.stale_cache_entries.append(entry)

        outcome = RequestOutcome(
            request_id=request_id,
            service=service,
            available_backends=available,
            proxy_selected=proxy_selected,
            misrouted=misrouted,
        )
        self.report.outcomes.append(outcome)
        return outcome

    def backend_status(self, service, backend):
        state = self._backends.get((service, backend))
        return state.status if state is not None else HealthStatus.UNKNOWN

    def available_backends(self, service):
        return sorted(
            state.backend
            for (svc, _), state in self._backends.items()
            if svc == service and state.status in ROUTABLE_STATUSES
        )
