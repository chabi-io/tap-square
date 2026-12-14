from datetime import timedelta
import urllib.parse
import json
import requests
import httpx
from square_legacy.client import Client
from square import Square
from square.environment import SquareEnvironment
from square.core.api_error import ApiError
from singer import utils
import singer
import backoff


LOGGER = singer.get_logger()
REFRESH_TOKEN_BEFORE = 22

# Transport-level failures surface as exceptions from the HTTP library rather than as
# an error response, so the `result.is_error()` / `ApiError` checks below never see
# them: a dropped connection ("Remote end closed connection without response"), a
# timeout, or a body cut off mid-stream. They are transient and get the same backoff
# as a 5xx. The legacy SDK (`square_legacy`) speaks HTTP through `requests`...
RETRYABLE_REQUESTS_ERRORS = (
    requests.exceptions.ConnectionError,
    requests.exceptions.Timeout,
    requests.exceptions.ChunkedEncodingError,
)
# ...and the new SDK (`square`) through `httpx`.
RETRYABLE_HTTPX_ERRORS = (
    httpx.TimeoutException,
    httpx.NetworkError,
    httpx.RemoteProtocolError,
)

def get_batch_token_from_headers(headers):
    link = headers.get('link')
    if link:
        batch_token_url = requests.utils.parse_header_links(link)[0]['url']
        parsed_link = urllib.parse.urlparse(batch_token_url)
        parsed_query = urllib.parse.parse_qs(parsed_link.query)
        return parsed_query['batch_token'][0]
    else:
        return None

def should_not_retry(ex):
    """
    Marks certain exception types (e.g., 400) as non-retryable
    """
    if hasattr(ex, "response") and \
       hasattr(ex.response, "status_code") and \
       ex.response.status_code in {400, 401}:
        return True
    return False


def should_giveup_api_error(ex):
    """
    Giveup predicate for the new Square SDK, which raises `ApiError` on non-2xx
    responses. We retry only rate-limit (429) and server (5xx) errors and give up
    on everything else (e.g. 400/401/403/410). Transport failures carry no status
    code and are always retried.
    """
    if isinstance(ex, RETRYABLE_HTTPX_ERRORS):
        return False
    code = getattr(ex, "status_code", None)
    return not (code == 429 or (code is not None and code >= 500))


def log_backoff(details):
    '''
    Logs a backoff retry message
    '''
    LOGGER.warning('Error receiving data from square. Sleeping %.1f seconds before trying again', details['wait'])


def write_config(config, config_path, data):
    '''
    Updates the provided filepath with json format of the `data` object
    '''
    config.update(data)
    with open(config_path, "w", encoding='utf-8') as tap_config:
        json.dump(config, tap_config, indent=2)
    return config


def require_new_access_token(access_token, client):
    '''
    Checks if the access token needs to be refreshed
    '''
    # If there is no access token, we need to generate a new one
    if not access_token:
        return True

    # `retrieve_token_status` authenticates with the access token configured on the
    # client (sent as the `Authorization: Bearer <token>` header), so `client` must
    # be built with the token being checked. See `_get_access_token`.
    with singer.http_request_timer('Check access token expiry'):
        response = client.o_auth.retrieve_token_status()

    if response.is_error():
        error_message = response.errors if response.errors else response.body
        LOGGER.error(error_message)
        return True

    # Parse the token expiry date
    token_expiry_date = singer.utils.strptime_with_tz(response.body['expires_at'])
    now = utils.now()
    return (token_expiry_date - now).days <= REFRESH_TOKEN_BEFORE


class RetryableError(Exception):
    pass


class SquareClient():
    def __init__(self, config, config_path):
        self._refresh_token = config['refresh_token']
        self._client_id = config['client_id']
        self._client_secret = config['client_secret']

        self._environment = 'sandbox' if config.get('sandbox') == 'true' else 'production'

        self._access_token = self._get_access_token(config, config_path)

        headers = {}
        if 'merchant_token' in config:
            headers["x-sq-auth-organization-oauth-merchant-token"] = config['merchant_token']

        self._client = Client(access_token=self._access_token, environment=self._environment, additional_headers=headers)

        # The Timecards (Labor API) endpoint only exists in the rewritten Square SDK, so we
        # keep a second client built from the new SDK alongside the legacy one. It reuses the
        # same access token obtained above.
        new_sdk_environment = (SquareEnvironment.SANDBOX if self._environment == 'sandbox'
                               else SquareEnvironment.PRODUCTION)
        self._new_client = Square(token=self._access_token, environment=new_sdk_environment, headers=headers)

    def _get_access_token(self, config, config_path):
        '''
        Retrieves the access token from the config file. If the access token is expired, it will refresh it.
        Otherwise, it will return the cached access token.
        '''
        access_token = config.get("access_token")
        # Build the client with the cached access token so the token-status check can
        # authenticate as that token. When there is no cached token, `require_new_access_token`
        # short-circuits to True and only `obtain_token` (which authenticates via the request
        # body) is used.
        client = Client(access_token=access_token, environment=self._environment)

        # Check if the access token needs to be refreshed
        if require_new_access_token(access_token, client):
            LOGGER.info('Refreshing access token...')
            body = {
                'client_id': self._client_id,
                'client_secret': self._client_secret,
                'grant_type': 'refresh_token',
                'refresh_token': self._refresh_token
            }

            with singer.http_request_timer('GET access token'):
                result = client.o_auth.obtain_token(body)

            if result.is_error():
                error_message = result.errors if result.errors else result.body
                raise RuntimeError(error_message)

            access_token = result.body['access_token']
            write_config(
                config,
                config_path,
                {
                    'access_token': access_token,
                    'refresh_token': result.body['refresh_token'],
                },
            )

        return access_token

    @staticmethod
    @backoff.on_exception(
        backoff.expo,
        (RetryableError,) + RETRYABLE_REQUESTS_ERRORS,
        max_time=600, # seconds
        giveup=should_not_retry,
        on_backoff=log_backoff,
        jitter=backoff.full_jitter,
    )
    def _retryable_v2_method(request_method, body, **kwargs):
        result = request_method(body, **kwargs)

        if result.is_error():
            LOGGER.info("HTTP status code when it errors out: %s", result.status_code)
            error_message = result.errors if result.errors else result.body

            # Refactor the conditions into separate variables for readability
            is_service_unavailable = 'Service Unavailable' in error_message
            is_upstream_error = 'upstream connect error or disconnect/reset before headers' in error_message
            is_cf_error_1101 = '<span class="cf-error-code">1101</span>' in error_message
            is_html_error = isinstance(error_message, str) and error_message.startswith('<!DOCTYPE html>')
            is_status_429_or_500 = result.status_code == 429 or result.status_code >= 500

            retryable_conditions = {is_service_unavailable, is_upstream_error, is_cf_error_1101, is_html_error, is_status_429_or_500}
            if any(retryable_conditions):
                raise RetryableError(error_message)
            else:
                raise RuntimeError(error_message)

        return result

    @staticmethod
    @backoff.on_exception(
        backoff.expo,
        (ApiError,) + RETRYABLE_HTTPX_ERRORS,
        max_time=600, # seconds
        giveup=should_giveup_api_error,
        on_backoff=log_backoff,
        jitter=backoff.full_jitter,
    )
    def _retryable_new_sdk_call(call):
        '''
        Invokes a new-SDK call (a zero-arg callable). The new SDK raises `ApiError`
        on non-2xx responses; retryable ones (429/5xx) are retried with backoff, as
        are `httpx` transport failures (see `RETRYABLE_HTTPX_ERRORS`).
        '''
        return call()

    def _get_v2_objects(self, request_timer_suffix, request_method, body, body_key):
        cursor = body.get('cursor', '__initial__')
        while cursor:
            if cursor != '__initial__':
                body['cursor'] = cursor

            with singer.http_request_timer('GET ' + request_timer_suffix):
                result = self._retryable_v2_method(request_method, body)

            cursor = result.body.get('cursor')
            yield (result.body.get(body_key, []), cursor)


    def get_catalog(self, object_type, start_time):
        # Move the max_updated_at back the smallest unit possible
        # because the begin_time query param is exclusive
        start_time = utils.strptime_to_utc(start_time)
        start_time = start_time - timedelta(milliseconds=1)
        start_time = utils.strftime(start_time)

        body = {
            "object_types": [object_type],
            "include_deleted_objects": True,
        }

        body['begin_time'] = start_time

        yield from self._get_v2_objects(
            object_type,
            lambda bdy: self._client.catalog.search_catalog_objects(body=bdy),
            body,
            'objects')

    def get_locations(self):
        body = {}

        yield from self._get_v2_objects(
            'locations',
            lambda bdy: self._client.locations.list_locations(**bdy),
            body,
            'locations')

    def get_bank_accounts(self):
        body = {}

        yield from self._get_v2_objects(
            'bank_accounts',
            lambda bdy: self._client.bank_accounts.list_bank_accounts(**bdy),
            body,
            'bank_accounts')

    def get_customers(self, start_time, end_time):
        body = {
            "query": {
                "filter": {
                    "updated_at": {
                        "start_at": start_time, # Inclusive on start_at
                        'end_at': end_time      # Exclusive on end_at
                    }
                }
            }
        }

        yield from self._get_v2_objects(
            'customers',
            lambda bdy: self._client.customers.search_customers(body=bdy),
            body,
            'customers')

    def get_orders(self, location_ids, start_time):
        body = {
            "query": {
                "filter": {
                    "date_time_filter": {
                        "updated_at": {
                            "start_at": start_time
                        }
                    }
                },
                "sort": {
                    "sort_field": "UPDATED_AT",
                    "sort_order": "ASC"
                }
            }
        }

        body['location_ids'] = location_ids

        yield from self._get_v2_objects(
            'orders',
            lambda bdy: self._client.orders.search_orders(body=bdy),
            body,
            'orders')

    def get_team_members(self, location_ids):
        body = {
            "query": {
                "filter": {
                    "location_ids": location_ids
                }
            },
            "limit": 200
        }
        yield from self._get_v2_objects(
            'team_members',
            lambda bdy: self._client.team.search_team_members(body=bdy),
            body,
            'team_members')

    def get_inventories(self, start_time, bookmarked_cursor):
        body = {'updated_after': start_time}

        if bookmarked_cursor:
            body['cursor'] = bookmarked_cursor

        yield from self._get_v2_objects(
            'inventories',
            lambda bdy: self._client.inventory.batch_retrieve_inventory_counts(body=bdy),
            body,
            'counts')

    def get_timecards(self, order="ASC"):
        '''
        Yields pages of Timecard records (Labor API), sorted by `updated_at` in `order`
        ("ASC" or "DESC"). The endpoint can sort on `updated_at` but cannot filter on it,
        so callers bound the result themselves -- see the `Timecards` stream.

        Timecards are only available in the new Square SDK, so this uses `self._new_client`
        and its exception-based error handling rather than the legacy `_get_v2_objects`
        helper. Pagination is driven manually via the `cursor` request param / response field,
        mirroring the legacy cursor pattern. Each page is yielded as a `(records, cursor)`
        tuple to match the interface the streams layer expects.
        '''
        query = {
            "sort": {
                "field": "UPDATED_AT",
                "order": order
            }
        }

        cursor = '__initial__' # initial value so the while loop is always entered once
        while cursor:
            # The API needs either a valid cursor or None on the first request
            call_cursor = None if cursor == '__initial__' else cursor

            with singer.http_request_timer('GET timecards'):
                result = self._retryable_new_sdk_call(
                    lambda cur=call_cursor: self._new_client.labor.search_timecards(
                        query=query,
                        limit=200,
                        cursor=cur,
                    )
                )

            cursor = result.cursor
            yield ([timecard.dict() for timecard in (result.timecards or [])], cursor)


    def get_loyalty_accounts(self, bookmarked_cursor):
        body = {
            "limit": 200
        }

        if bookmarked_cursor:
            body['cursor'] = bookmarked_cursor

        yield from self._get_v2_objects(
            'loyalty_accounts',
            lambda bdy: self._client.loyalty.search_loyalty_accounts(body=bdy),
            body,
            'loyalty_accounts')


    def get_refunds(self, start_time):
        # Filter and sort on `updated_at` so the stream can replicate incrementally.
        # Move the bookmark back the smallest unit possible because the
        # updated_at_begin_time query param is treated as exclusive.
        start_time = utils.strptime_to_utc(start_time)
        start_time = start_time - timedelta(milliseconds=1)
        start_time = utils.strftime(start_time)

        body = {
            'updated_at_begin_time': start_time,
            'sort_field': 'UPDATED_AT',
            'sort_order': 'ASC',
        }

        yield from self._get_v2_objects(
            'refunds',
            lambda bdy: self._client.refunds.list_payment_refunds(**bdy),
            body,
            'refunds')

    def get_payments(self, location_id, start_time, bookmarked_cursor):
        if bookmarked_cursor:
            cursor = bookmarked_cursor
        else:
            cursor = '__initial__' # initial value so while loop is always entered one time

        end_time = utils.strftime(utils.now(), utils.DATETIME_PARSE)
        while cursor:
            if cursor == '__initial__':
                # Initial text was needed to go into the while loop, but api needs
                # it to be a valid bookmarked cursor or None
                cursor = bookmarked_cursor

            with singer.http_request_timer('GET payments'):
                result = self._retryable_v2_method(
                    lambda bdy: self._client.payments.list_payments(
                        location_id=location_id,
                        begin_time=start_time,
                        end_time=end_time,
                        cursor=cursor,
                        limit=100,
                    ),
                    None,
                )

            yield (result.body.get('payments', []), result.body.get('cursor'))

            cursor = result.body.get('cursor')

    def get_cash_drawer_shifts(self, location_id, start_time, bookmarked_cursor):
        if bookmarked_cursor:
            cursor = bookmarked_cursor
        else:
            cursor = '__initial__' # initial value so while loop is always entered one time

        end_time = utils.strftime(utils.now(), utils.DATETIME_PARSE)
        while cursor:
            if cursor == '__initial__':
                # initial text was needed to go into the while loop, but api needs
                # it to be a valid bookmarked cursor or None
                cursor = bookmarked_cursor

            with singer.http_request_timer('GET cash drawer shifts'):
                result = self._retryable_v2_method(
                    lambda bdy: self._client.cash_drawers.list_cash_drawer_shifts(
                        location_id=location_id,
                        begin_time=start_time,
                        end_time=end_time,
                        cursor=cursor,
                        limit=1000,
                    ),
                    None,
                )

            yield (result.body.get('items', []), result.body.get('cursor'))

            cursor = result.body.get('cursor')

    def _get_v1_objects(self, url, params, request_timer_suffix, bookmarked_cursor):
        headers = {
            'content-type': 'application/json',
            'authorization': f'Bearer {self._access_token}'
        }

        if bookmarked_cursor:
            batch_token = bookmarked_cursor
        else:
            batch_token = '__initial__'

        session = requests.Session()
        session.headers.update(headers)

        while batch_token:
            if batch_token != '__initial__':
                params['batch_token'] = batch_token

            with singer.http_request_timer('GET ' + request_timer_suffix):
                result = self._retryable_v1_method(session, url, params)

            batch_token = get_batch_token_from_headers(result.headers)

            yield (result.json(), batch_token)

    @staticmethod
    @backoff.on_exception(
        backoff.expo,
        requests.exceptions.RequestException,
        max_time=600, # seconds
        giveup=should_not_retry,
        on_backoff=log_backoff,
        jitter=backoff.full_jitter,
    )
    def _retryable_v1_method(session, url, params):
        result = session.get(url, params=params)
        result.raise_for_status()

        return result


    def get_payouts(self, location_id, start_time, bookmarked_cursor):
        if bookmarked_cursor:
            cursor = bookmarked_cursor
        else:
            cursor = '__initial__' # initial value so while loop is always entered one time

        end_time = utils.strftime(utils.now(), utils.DATETIME_PARSE)
        while cursor:
            if cursor == '__initial__':
                # initial text was needed to go into the while loop, but api needs
                # it to be a valid bookmarked cursor or None
                cursor = bookmarked_cursor

            with singer.http_request_timer('GET payouts details'):
                result = self._retryable_v2_method(
                    lambda bdy: self._client.payouts.list_payouts(
                        location_id=location_id,
                        begin_time=start_time,
                        end_time=end_time,
                        cursor=cursor,
                        limit=100,
                    ),
                    None,
                )

            yield (result.body.get('payouts', []), result.body.get('cursor'))

            cursor = result.body.get('cursor')
