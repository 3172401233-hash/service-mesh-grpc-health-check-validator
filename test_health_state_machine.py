import unittest

from health_state_machine import (
    HealthStateMachine,
    HealthStatus,
)


def reconnect(stream_id, service="svc", backend="b1"):
    return {
        "type": "stream_reconnect",
        "stream_id": stream_id,
        "service": service,
        "backend": backend,
    }


def response(stream_id, seq, status, service="svc", backend="b1"):
    return {
        "type": "watch_response",
        "stream_id": stream_id,
        "service": service,
        "backend": backend,
        "status": status,
        "seq": seq,
    }


def request(request_id, service="svc"):
    return {"type": "route_request", "request_id": request_id, "service": service}


class ServingNotServingTest(unittest.TestCase):
    def test_serving_backend_is_routable(self):
        sm = HealthStateMachine()
        sm.apply_all([reconnect(1), response(1, 1, "SERVING"), request("r1")])
        outcome = sm.report.outcomes[-1]
        self.assertEqual(outcome.available_backends, ["b1"])
        self.assertEqual(outcome.proxy_selected, ["b1"])
        self.assertEqual(outcome.misrouted, [])

    def test_not_serving_backend_is_not_routable(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [
                reconnect(1),
                response(1, 1, "SERVING"),
                response(1, 2, "NOT_SERVING"),
                request("r1"),
            ]
        )
        outcome = sm.report.outcomes[-1]
        self.assertEqual(outcome.available_backends, [])
        self.assertEqual(outcome.proxy_selected, [])
        self.assertEqual(sm.report.misrouted_requests, [])

    def test_status_round_trip(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [
                reconnect(1),
                response(1, 1, "SERVING"),
                response(1, 2, "NOT_SERVING"),
                response(1, 3, "SERVING"),
            ]
        )
        self.assertEqual(sm.backend_status("svc", "b1"), HealthStatus.SERVING)
        self.assertEqual(len(sm.report.recovery_order), 2)
        self.assertEqual(
            sm.report.recovery_order[-1].from_status, HealthStatus.NOT_SERVING
        )


class OutOfOrderTest(unittest.TestCase):
    def test_older_seq_is_dropped(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [
                reconnect(1),
                response(1, 5, "NOT_SERVING"),
                response(1, 3, "SERVING"),
            ]
        )
        self.assertEqual(sm.backend_status("svc", "b1"), HealthStatus.NOT_SERVING)
        self.assertEqual(len(sm.report.stale_events), 1)
        self.assertEqual(sm.report.stale_events[0].reason, "out_of_order")

    def test_duplicate_seq_is_dropped(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [reconnect(1), response(1, 2, "SERVING"), response(1, 2, "NOT_SERVING")]
        )
        self.assertEqual(sm.backend_status("svc", "b1"), HealthStatus.SERVING)
        self.assertEqual(sm.report.stale_events[0].reason, "out_of_order")


class StaleStreamTest(unittest.TestCase):
    def test_old_stream_response_is_dropped_after_reconnect(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [
                reconnect(1),
                response(1, 1, "SERVING"),
                reconnect(2),
                response(2, 1, "NOT_SERVING"),
                response(1, 9, "SERVING"),
            ]
        )
        self.assertEqual(sm.backend_status("svc", "b1"), HealthStatus.NOT_SERVING)
        reasons = [e.reason for e in sm.report.stale_events]
        self.assertIn("stale_stream", reasons)

    def test_response_on_dead_stream_is_dropped(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [
                reconnect(1),
                response(1, 1, "SERVING"),
                {"type": "stream_disconnect", "stream_id": 1},
                response(1, 2, "SERVING"),
            ]
        )
        self.assertEqual(sm.backend_status("svc", "b1"), HealthStatus.UNKNOWN)
        self.assertEqual(sm.report.stale_events[-1].reason, "dead_stream")


class DisconnectTest(unittest.TestCase):
    def test_disconnect_invalidates_authoritative_state(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [
                reconnect(1),
                response(1, 1, "SERVING"),
                {"type": "stream_disconnect", "stream_id": 1},
                request("r1"),
            ]
        )
        outcome = sm.report.outcomes[-1]
        self.assertEqual(outcome.available_backends, [])

    def test_proxy_cached_serving_causes_misroute_after_disconnect(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [
                reconnect(1),
                response(1, 1, "SERVING"),
                {"type": "stream_disconnect", "stream_id": 1},
                request("r1"),
            ]
        )
        outcome = sm.report.outcomes[-1]
        self.assertEqual(outcome.proxy_selected, ["b1"])
        self.assertEqual(len(outcome.misrouted), 1)
        misroute = outcome.misrouted[0]
        self.assertEqual(misroute.cached_status, HealthStatus.SERVING)
        self.assertEqual(misroute.actual_status, HealthStatus.UNKNOWN)
        self.assertEqual(sm.report.misrouted_requests, outcome.misrouted)

    def test_stale_cache_entry_reported(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [
                reconnect(1),
                response(1, 1, "SERVING"),
                {"type": "stream_disconnect", "stream_id": 1},
                request("r1"),
            ]
        )
        self.assertIn(
            ("svc", "b1", HealthStatus.SERVING, HealthStatus.UNKNOWN),
            sm.report.stale_cache_entries,
        )


class ReconnectTest(unittest.TestCase):
    def test_reconnect_recovers_and_records_recovery_order(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [
                reconnect(1),
                response(1, 1, "SERVING"),
                {"type": "stream_disconnect", "stream_id": 1},
                reconnect(2),
                response(2, 1, "SERVING"),
                request("r1"),
            ]
        )
        outcome = sm.report.outcomes[-1]
        self.assertEqual(outcome.available_backends, ["b1"])
        self.assertEqual(outcome.misrouted, [])
        recovery = sm.report.recovery_order[-1]
        self.assertEqual(recovery.stream_id, 2)
        self.assertEqual(recovery.from_status, HealthStatus.UNKNOWN)

    def test_recovery_order_across_backends(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [
                reconnect(1, backend="b1"),
                reconnect(2, backend="b2"),
                response(1, 1, "NOT_SERVING", backend="b1"),
                response(2, 1, "NOT_SERVING", backend="b2"),
                response(2, 2, "SERVING", backend="b2"),
                response(1, 2, "SERVING", backend="b1"),
            ]
        )
        order = [e.backend for e in sm.report.recovery_order]
        self.assertEqual(order, ["b2", "b1"])


class ProxyRestartTest(unittest.TestCase):
    def test_restart_clears_cache_and_stops_misrouting(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [
                reconnect(1),
                response(1, 1, "SERVING"),
                {"type": "stream_disconnect", "stream_id": 1},
                request("r-before"),
                {"type": "proxy_restart"},
                request("r-after"),
            ]
        )
        before, after = sm.report.outcomes
        self.assertEqual(before.proxy_selected, ["b1"])
        self.assertEqual(len(before.misrouted), 1)
        self.assertEqual(after.proxy_selected, [])
        self.assertEqual(after.misrouted, [])
        self.assertEqual(sm.proxy_cache.entries(), {})

    def test_restart_then_fresh_watch_restores_routing(self):
        sm = HealthStateMachine()
        sm.apply_all(
            [
                reconnect(1),
                response(1, 1, "SERVING"),
                {"type": "proxy_restart"},
                request("r-empty"),
                reconnect(2),
                response(2, 1, "SERVING"),
                request("r-restored"),
            ]
        )
        empty, restored = sm.report.outcomes
        self.assertEqual(empty.proxy_selected, [])
        self.assertEqual(restored.available_backends, ["b1"])
        self.assertEqual(restored.proxy_selected, ["b1"])


class ValidationTest(unittest.TestCase):
    def test_unknown_event_type_raises(self):
        sm = HealthStateMachine()
        with self.assertRaises(ValueError):
            sm.apply({"type": "bogus"})

    def test_status_names_are_case_insensitive(self):
        sm = HealthStateMachine()
        sm.apply_all([reconnect(1), response(1, 1, "serving")])
        self.assertEqual(sm.backend_status("svc", "b1"), HealthStatus.SERVING)


if __name__ == "__main__":
    unittest.main()
