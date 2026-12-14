"""
The Square SDKs raise transport-level failures (a dropped connection, a timeout, a
body cut off mid-stream) as exceptions from their HTTP library rather than as an
error response. These tests pin down that the tap's retry wrappers treat them as
retryable instead of letting a single blip fail the whole sync.
"""
import unittest
from unittest.mock import MagicMock, patch

import httpx
import requests
from square.core.api_error import ApiError

from tap_square.client import SquareClient, should_giveup_api_error


def _ok_result():
    return MagicMock(is_error=MagicMock(return_value=False), body={'payments': []})


def _error_result(status_code, message):
    return MagicMock(is_error=MagicMock(return_value=True), status_code=status_code, errors=message)


class RetryTestCase(unittest.TestCase):
    def setUp(self):
        # backoff sleeps between attempts; keep the tests instant.
        sleep_patcher = patch('time.sleep')
        self.mock_sleep = sleep_patcher.start()
        self.addCleanup(sleep_patcher.stop)


class TestLegacySdkRetriesTransportErrors(RetryTestCase):
    """`_retryable_v2_method` wraps `square_legacy` calls, which go through `requests`."""

    def test_retries_a_dropped_connection(self):
        # The exact failure seen on a production payments sync: Square closed the
        # socket without answering, and the tap died instead of retrying.
        dropped = requests.exceptions.ConnectionError(
            "('Connection aborted.', RemoteDisconnected('Remote end closed connection without response'))")
        ok = _ok_result()
        request_method = MagicMock(side_effect=[dropped, dropped, ok])

        result = SquareClient._retryable_v2_method(request_method, {'location_id': 'L1'})

        self.assertIs(ok, result)
        self.assertEqual(3, request_method.call_count)
        self.assertEqual(2, self.mock_sleep.call_count)

    def test_retries_a_read_timeout(self):
        ok = _ok_result()
        request_method = MagicMock(side_effect=[requests.exceptions.ReadTimeout('read timed out'), ok])

        result = SquareClient._retryable_v2_method(request_method, {})

        self.assertIs(ok, result)
        self.assertEqual(2, request_method.call_count)

    def test_retries_a_body_cut_off_mid_stream(self):
        ok = _ok_result()
        request_method = MagicMock(
            side_effect=[requests.exceptions.ChunkedEncodingError('incomplete read'), ok])

        result = SquareClient._retryable_v2_method(request_method, {})

        self.assertIs(ok, result)
        self.assertEqual(2, request_method.call_count)

    def test_still_retries_server_error_responses(self):
        ok = _ok_result()
        request_method = MagicMock(side_effect=[_error_result(503, 'Service Unavailable'), ok])

        result = SquareClient._retryable_v2_method(request_method, {})

        self.assertIs(ok, result)
        self.assertEqual(2, request_method.call_count)

    def test_still_fails_fast_on_client_error_responses(self):
        request_method = MagicMock(return_value=_error_result(400, 'bad request'))

        with self.assertRaises(RuntimeError):
            SquareClient._retryable_v2_method(request_method, {})

        self.assertEqual(1, request_method.call_count)
        self.mock_sleep.assert_not_called()


class TestNewSdkRetriesTransportErrors(RetryTestCase):
    """`_retryable_new_sdk_call` wraps `square` calls, which go through `httpx`."""

    def test_retries_a_dropped_connection(self):
        dropped = httpx.RemoteProtocolError('Server disconnected without sending a response.')
        call = MagicMock(side_effect=[dropped, dropped, 'page'])

        self.assertEqual('page', SquareClient._retryable_new_sdk_call(call))
        self.assertEqual(3, call.call_count)
        self.assertEqual(2, self.mock_sleep.call_count)

    def test_retries_a_connect_error(self):
        call = MagicMock(side_effect=[httpx.ConnectError('connection refused'), 'page'])

        self.assertEqual('page', SquareClient._retryable_new_sdk_call(call))
        self.assertEqual(2, call.call_count)

    def test_retries_a_read_timeout(self):
        call = MagicMock(side_effect=[httpx.ReadTimeout('timed out'), 'page'])

        self.assertEqual('page', SquareClient._retryable_new_sdk_call(call))
        self.assertEqual(2, call.call_count)

    def test_still_retries_rate_limit_and_server_errors(self):
        call = MagicMock(side_effect=[ApiError(status_code=429), ApiError(status_code=503), 'page'])

        self.assertEqual('page', SquareClient._retryable_new_sdk_call(call))
        self.assertEqual(3, call.call_count)

    def test_still_fails_fast_on_client_errors(self):
        call = MagicMock(side_effect=ApiError(status_code=400))

        with self.assertRaises(ApiError):
            SquareClient._retryable_new_sdk_call(call)

        self.assertEqual(1, call.call_count)
        self.mock_sleep.assert_not_called()


class TestShouldGiveupApiErrorOnTransportErrors(unittest.TestCase):
    def test_never_gives_up_on_transport_errors(self):
        for ex in (httpx.RemoteProtocolError('x'), httpx.ConnectError('x'), httpx.ReadTimeout('x')):
            self.assertFalse(should_giveup_api_error(ex), ex)
