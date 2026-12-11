from base64 import b64encode
import re
import json
import decimal
import sys
import math
from os.path import join
from datetime import datetime, date, time, timedelta
import requests
from singer.utils import strftime, strptime_to_utc
import six
import pytz
import backoff
import singer
import time
from http.client import RemoteDisconnected
from requests.exceptions import ConnectionError,ReadTimeout,ChunkedEncodingError
from urllib3.exceptions import ProtocolError
from threading import Lock

LOGGER = singer.get_logger()

BASE_URL = "https://api.xero.com/api.xro/2.0"
CONNECTIONS_URL = "https://api.xero.com/connections"

class RateLimiter:
    def __init__(self, max_calls, period):
        self.max_calls = max_calls  # e.g., 60 calls
        self.period = period        # in seconds, e.g., 60 seconds
        self.calls = []
        self.lock = Lock()

    def acquire(self):
        with self.lock:
            now = time.time()

            # Remove timestamps older than the period
            self.calls = [call for call in self.calls if now - call < self.period]
            
            if len(self.calls) >= self.max_calls:
                sleep_time = self.period - (now - self.calls[0])

                # Only log if there is a substantial wait time.
                if sleep_time > 20:
                    LOGGER.info("RateLimiter/API rate limit exceeded -- sleeping for %s seconds", str(sleep_time))

                time.sleep(sleep_time) # Gonna wait for {sleep_time} secs before making next API call.
                # Update time after sleeping
                now = time.time()
                self.calls = [call for call in self.calls if now - call < self.period]
            
            self.calls.append(time.time())


rate_limiter = RateLimiter(max_calls=60, period=60)  # Xero allows 60 API calls per minute

class XeroError(Exception):
    def __init__(self, message=None, response=None):
        super().__init__(message)
        self.message = message
        self.response = response


class XeroBadRequestError(XeroError):
    pass


class XeroUnauthorizedError(XeroError):
    pass


class XeroForbiddenError(XeroError):
    pass


class XeroNotFoundError(XeroError):
    pass


class XeroPreConditionFailedError(XeroError):
    pass


class XeroTooManyError(XeroError):
    pass


class XeroTooManyInMinuteError(XeroError):
    pass


class XeroInternalError(XeroError):
    pass


class XeroNotImplementedError(XeroError):
    pass


class XeroNotAvailableError(XeroError):
    pass


ERROR_CODE_EXCEPTION_MAPPING = {
    400: {
        "raise_exception": XeroBadRequestError,
        "message": "A validation exception has occurred."
    },
    401: {
        "raise_exception": XeroUnauthorizedError,
        "message": "Invalid authorization credentials."
    },
    403: {
        "raise_exception": XeroForbiddenError,
        "message": "User doesn't have permission to access the resource."
    },
    404: {
        "raise_exception": XeroNotFoundError,
        "message": "The resource you have specified cannot be found."
    },
    412: {
        "raise_exception": XeroPreConditionFailedError,
        "message": "One or more conditions given in the request header fields were invalid."
    },
    429: {
        "raise_exception": XeroTooManyError,
        "message": "The API rate limit for your organisation/application pairing has been exceeded"
    },
    500: {
        "raise_exception": XeroInternalError,
        "message": "An unhandled error with the Xero API. Contact the Xero API team if problems persist."
    },
    501: {
        "raise_exception": XeroNotImplementedError,
        "message": "The method you have called has not been implemented."
    },
    503: {
        "raise_exception": XeroNotAvailableError,
        "message": "API service is currently unavailable."
    },
    504: {
        "raise_exception": XeroInternalError,
        "message": "An unhandled error with the Xero API. Contact the Xero API team if problems persist."
    }
}


def parse_date(value):
    # Xero datetimes can be .NET JSON date strings which look like
    # "/Date(1419937200000+0000)/"
    # https://developer.xero.com/documentation/api/requests-and-responses
    pattern = r'Date\((\-?\d+)([-+])?(\d+)?\)'
    match = re.search(pattern, value)

    iso8601pattern = r'((\d{4})-([0-2]\d)-0?([0-3]\d)T([0-5]\d):([0-5]\d):([0-6]\d))'

    if not match:
        iso8601match = re.search(iso8601pattern, value)
        if iso8601match:
            try:
                return strptime_to_utc(value)
            except Exception:
                return None
        else:
            return None

    millis_timestamp, offset_sign, offset = match.groups()
    if offset:
        if offset_sign == '+':
            offset_sign = 1
        else:
            offset_sign = -1
        offset_hours = offset_sign * int(offset[:2])
        offset_minutes  = offset_sign * int(offset[2:])
    else:
        offset_hours = 0
        offset_minutes = 0

    return datetime.utcfromtimestamp((int(millis_timestamp) / 1000)) \
        + timedelta(hours=offset_hours, minutes=offset_minutes)


def _json_load_object_hook(_dict):
    """Hook for json.parse(...) to parse Xero date formats."""
    # This was taken from the pyxero library and modified
    # to format the dates according to RFC3339
    for key, value in _dict.items():
        if isinstance(value, six.string_types):
            value = parse_date(value)
            if value:
                # NB> Pylint disabled because, regardless of idioms, this is more explicit than isinstance.
                if type(value) is date: # pylint: disable=unidiomatic-typecheck
                    value = datetime.combine(value, time.min)
                value = value.replace(tzinfo=pytz.UTC)
                _dict[key] = strftime(value)
    return _dict

def update_config_file(config, config_path):
    with open(config_path, 'w') as config_file:
        json.dump(config, config_file, indent=2)

def is_not_status_code_fn(status_code):
    def gen_fn(exc):
        if getattr(exc, 'response', None) and getattr(exc.response, 'status_code', None) and exc.response.status_code not in status_code:
            return True
        # Retry other errors up to the max
        return False
    return gen_fn

def retry_after_wait_gen():
    while True:
        # This is called in an except block so we can retrieve the exception
        # and check it.
        exc_info = sys.exc_info()
        resp = exc_info[1].response
        sleep_time_str = resp.headers.get('Retry-After')
        LOGGER.info("API rate limit exceeded -- sleeping for %s seconds", sleep_time_str)
        yield math.floor(float(sleep_time_str))

def _mask_secret(value, visible=4):
    """Return a log-safe suffix, e.g. abcdef -> ***cdef."""
    secret = "" if value is None else str(value)
    if len(secret) <= visible:
        return "***"
    return f"***{secret[-visible:]}"


class XeroClient():
    def __init__(self, config):
        self.session = requests.Session()
        self.user_agent = config.get("user_agent")
        self.tenant_id = None
        self.access_token = None
        self.request_count = 0
        self.daily_start_limit = None
        self.rate_limit_day_remaining = None
        self.first_request_logged = False

    def refresh_credentials(self, config, config_path):
        LOGGER.info("Refreshing OAuth credentials")
        header_token = b64encode((config["client_id"] + ":" + config["client_secret"]).encode('utf-8'))

        headers = {
            "Authorization": "Basic " + header_token.decode('utf-8'),
            "Content-Type": "application/x-www-form-urlencoded"
        }

        post_body = {
            "grant_type": "refresh_token",
            "refresh_token": config["refresh_token"],
        }
        resp = self.session.post("https://identity.xero.com/connect/token", headers=headers, data=post_body, timeout=300)

        if resp.status_code != 200:
            self.raise_for_error(resp)
        else:
            resp = resp.json()
            logged = {
                key: _mask_secret(value) if key in ("access_token", "refresh_token") else value
                for key, value in resp.items()
            }
            LOGGER.info("Completed refresh of OAuth tokens. response=%s", logged)

            # Write to config file
            config['refresh_token'] = resp["refresh_token"]
            update_config_file(config, config_path)
            self.access_token = resp["access_token"]
            self.tenant_id = config['tenant_id']


    @backoff.on_exception(backoff.expo, (json.decoder.JSONDecodeError, XeroInternalError,RemoteDisconnected,ConnectionError,ReadTimeout,ChunkedEncodingError,ProtocolError), max_tries=3)
    @backoff.on_exception(retry_after_wait_gen, XeroTooManyInMinuteError, giveup=is_not_status_code_fn([429,504]), jitter=None, max_tries=3)
    def check_platform_access(self, config, config_path):

        # Validating the authentication of the provided configuration
        self.refresh_credentials(config, config_path)

        headers = {
            "Authorization": "Bearer " + self.access_token,
            "Xero-Tenant-Id": self.tenant_id,
            "Content-Type": "application/json"
        }

        # Validating the authorization of the provided configuration
        currencies_url = join(BASE_URL, "Currencies")
        request = requests.Request("GET", currencies_url, headers=headers)
        response = self.session.send(request.prepare())
        # Track requests and extract rate limit headers
        self.request_count += 1
        self._extract_rate_limit_headers(response)
        if not self.first_request_logged and self.rate_limit_day_remaining is not None:
            self.daily_start_limit = int(self.rate_limit_day_remaining) + 1 # +1 because we already made 1 request
            LOGGER.info(f"Discover started. Day limit starting at: {self.daily_start_limit}. Day limit remaining: {self.rate_limit_day_remaining}, requests made: {self.request_count}")
            self.first_request_logged = True

        if response.status_code != 200:
            self.raise_for_error(response)

    def log_backoff_attempt(details):
        """
        For logging attempts to connect with Amazon
        :param details:
        :return:
        """
        LOGGER.info("Error detected communicating with Xero, triggering backoff: %d try", details.get("tries"))

    @backoff.on_exception(backoff.expo, (json.decoder.JSONDecodeError, XeroInternalError,RemoteDisconnected,ConnectionError,ReadTimeout,ChunkedEncodingError,ProtocolError), on_backoff=log_backoff_attempt, max_tries=5, factor=5)
    @backoff.on_exception(retry_after_wait_gen, XeroTooManyInMinuteError, giveup=is_not_status_code_fn([429]), jitter=None, max_tries=3)
    def filter(self, tap_stream_id, since=None, **params):
        rate_limiter.acquire()

        xero_resource_name = tap_stream_id.title().replace("_", "")
        #override resource name for Journals with payments only stream.
        if xero_resource_name == "JournalsPaymentsOnly":
            xero_resource_name = "Journals"
        is_report = False
        if xero_resource_name.startswith("Reports"):
            is_report = True
            xero_resource_name = xero_resource_name.replace("Reports", "Reports/")
        url = join(BASE_URL, xero_resource_name)
        LOGGER.info(f"Request to url {url} with tenant id {self.tenant_id}")
        headers = {"Accept": "application/json",
                   "Authorization": "Bearer " + self.access_token,
                   "Xero-tenant-id": self.tenant_id}
        if params.get("headers"):
            headers.update(params.pop("headers"))
        if self.user_agent:
            headers["User-Agent"] = self.user_agent
        if since:
            headers["If-Modified-Since"] = since
        if tap_stream_id == "journals_payments_only":
            params.update({"paymentsOnly":'true'})
        request = requests.Request("GET", url, headers=headers, params=params)
        response = self.session.send(request.prepare())

        # Track requests and extract rate limit headers
        self.request_count += 1
        self._extract_rate_limit_headers(response)
        
        # Log rate limit info on first request (sync start)
        if not self.first_request_logged and self.rate_limit_day_remaining is not None:
            self.daily_start_limit = int(self.rate_limit_day_remaining) + 1 # +1 because we already made 1 request
            LOGGER.info(f"Sync started. Day limit starting at: {self.daily_start_limit}. Day limit remaining: {self.rate_limit_day_remaining}")
            self.first_request_logged = True

        if response.status_code != 200:
            self.raise_for_error(response)
            return None
        else:
            response_body = json.loads(response.text,
                                    object_hook=_json_load_object_hook,
                                    parse_float=decimal.Decimal)
            if not is_report:
                response_body = response_body.pop(xero_resource_name)
            return response_body

    def _extract_rate_limit_headers(self, response):
        """Extract rate limit information from response headers."""
        headers = response.headers
        # Xero API returns rate limit headers
        self.rate_limit_day_remaining = headers.get("X-DayLimit-Remaining")

    def _get_accessible_tenants_info(self):
        """Retrieve accessible tenant information for 403 error messages."""
        headers = {
            "Accept": "application/json",
            "Authorization": "Bearer " + self.access_token,
        }
        
        try:
            tenants_response = requests.get(CONNECTIONS_URL, headers=headers)
            # Track requests and extract rate limit headers
            self.request_count += 1
            self._extract_rate_limit_headers(tenants_response)
            if not self.first_request_logged and self.rate_limit_day_remaining is not None:
                self.daily_start_limit = int(self.rate_limit_day_remaining) + 1 # +1 because we already made 1 request
                LOGGER.info(f"Discover started. Day limit starting at: {self.daily_start_limit}. Day limit remaining: {self.rate_limit_day_remaining}, requests made: {self.request_count}")
                self.first_request_logged = True

            if tenants_response.status_code == 200:
                tenants_data = tenants_response.json()
                tenant_ids = {tenant["tenantId"] for tenant in tenants_data}
                requested_tenant = self.tenant_id or "<unknown>"
                accessible_tenants = ', '.join(tenant_ids) if tenant_ids else 'None'
                
                return (
                    f"User doesn't have permission to access the resource. "
                    f"Requested tenant: {requested_tenant}. "
                    f"Accessible tenants: {accessible_tenants}."
                )
            else:
                return (
                    f"User doesn't have permission to access the resource. "
                    f"(Failed to retrieve accessible tenants: {tenants_response.status_code})"
                )
        except Exception:
            return "User doesn't have permission to access the resource."
        
    def raise_for_error(self, resp):
        try:
            resp.raise_for_status()
        except (requests.HTTPError, requests.ConnectionError) as error:
            try:
                error_code = resp.status_code

                # Handling status code 429 specially since the required information is present in the headers
                if error_code == 429:
                    resp_headers = resp.headers
                    api_rate_limit_message = ERROR_CODE_EXCEPTION_MAPPING[429]["message"]
                    message = "HTTP-error-code: 429, Error: {}. Hit limit {} - please retry after {} seconds. \nRemaining API calls for this day: {}".format(
                        api_rate_limit_message,
                        resp_headers.get("X-Rate-Limit-Problem"),
                        resp_headers.get("Retry-After"),
                        resp_headers.get("X-DayLimit-Remaining"),
                    )
                    LOGGER.warning(message)

                    #Raise XeroTooManyInMinuteError exception if minute limit is reached
                    # if resp_headers.get("X-Rate-Limit-Problem") == 'minute':
                    raise XeroTooManyInMinuteError(message, resp) from None
                # Handling status code 403 specially since response of API does not contain enough information
                elif error_code == 403:
                    api_message = self._get_accessible_tenants_info()
                    message = f"HTTP-error-code: {error_code}, Error: {api_message}"
                elif error_code == 401:
                    api_message = ERROR_CODE_EXCEPTION_MAPPING[error_code]["message"]
                    message = "HTTP-error-code: {}, Error: {}".format(error_code, api_message)
                elif error_code == 504:
                    message = "HTTP-error-code: 504, Error: Gateway Timeout"
                    raise ReadTimeout(message)
                else:
                    # Forming a response message for raising custom exception
                    try:
                        response_json = resp.json()
                    except Exception:
                        response_json = {}

                    message = "HTTP-error-code: {}, Error: {}".format(
                        error_code,
                        response_json.get(
                            "error", response_json.get(
                                "Title", response_json.get(
                                    "Detail", ERROR_CODE_EXCEPTION_MAPPING.get(
                                        error_code, {}).get("message", "Unknown Error")
                                    ))))

                exc = ERROR_CODE_EXCEPTION_MAPPING.get(error_code, {}).get("raise_exception", XeroError)
                raise exc(message, resp) from None

            except (ValueError, TypeError):
                raise XeroError(error) from None
