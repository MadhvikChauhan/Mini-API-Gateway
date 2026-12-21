from contextlib import asynccontextmanager
import math
import httpx
import secrets
from fastapi import Header, Depends
from fastapi import FastAPI, APIRouter, Request, Response, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
import logging
import uuid
import time
import dotenv
import os
from pathlib import Path
from datetime import datetime, timedelta, timezone
import json
import hashlib
import asyncio
from collections import deque
import random

# application secrets and environment variables.
ENV_FILE = Path(__file__).resolve().parent / "mini_gateway.env"
dotenv.load_dotenv(ENV_FILE)
# HTTP headers that apply only to a single connection
# and should not be forwarded between gateway and backend.
HOP_BY_HOP_HEADERS = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "proxy-connection",
    "host",
}


# Absolute path to the JSON file used for API key
# persistence, including client details and expiry.
CONFIG_FILE = Path(__file__).resolve().parent / "config.json"


# --------------------------------------------------
# APPLICATION LOGGING CONFIGURATION
# --------------------------------------------------

# Configure application logging.
# INFO level captures general application activity,
# while the format includes timestamp, logger name,
# severity and message.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    # filename="app.log",
    handlers=[logging.FileHandler("app.log"), logging.StreamHandler()],
)


# --------------------------------------------------
# BACKEND SERVICE CONFIGURATION
# --------------------------------------------------

# Maps each logical service name to its available
# backend instances.
#
# Multiple URLs represent multiple instances of the
# same service and are used by the load balancer.
#
# A single URL represents a service with one instance.

BACKEND_POOLS = {
    "products": ["http://127.0.0.1:10001", "http://127.0.0.1:10010", "http://127.0.0.1:10011", "http://127.0.0.1:10012"],
    "users": ["http://127.0.0.1:10006"],
    "orders": ["http://127.0.0.1:10003"],
    "payments": ["http://127.0.0.1:10004"],
    "inventory": ["http://127.0.0.1:10005"],
}

# --------------------------------------------------
# LOAD BALANCING CONFIGURATION
# --------------------------------------------------

# Number of recent successful response-time samples
# retained for each backend instance.
ROLLING_WINDOW_SIZE = 5

# Stores rolling response-time metrics for each backend instance.
INSTANCE_METRICS = dict()

# Maintains the round-robin scheduling queue for each service.
ROUND_ROBBIN_QUEUE = dict()

# Total scheduling slots in one adaptive load-balancing cycle.
SCHEDULING_CYCLE_SIZE = dict()

# Tracks the number of successful downstream responses per service.
REQUESTS_INSTANCE_WISE = dict()

# Number of scheduling slots allocated to the fastest instance.
FASTEST_SERVER_REQUEST_COUNT = dict()

# Stores the fastest backend instance identified for each service.
FASTEST_SERVER = dict()

# Stores the adaptive scheduling pattern for each service.
# 1 = select the fastest instance.
# 0 = select an instance using round-robin.
SEQUENCE = dict()

# Number of retries allowed after the initial backend attempt.
# Total maximum attempts = MAX_RETRIES + 1.
MAX_RETRIES = 2

# Circuit breaker configuration
CIRCUIT_CONFIG = dict()
CLOSED_STATUS = "closed"
OPENED_STATUS = "opened"
HALF_OPENED_STATUS = "half_opened"
FAILURE_THRESHOLD=int(os.getenv("FAILURE_THRESHOLD", 5))
RECOVERY_TIMEOUT=int(os.getenv("RECOVERY_TIMEOUT", 30))
HALF_OPENED_LIMIT=int(os.getenv("HALF_OPENED_LIMIT", 1))

for service, instances in BACKEND_POOLS.items():

    for instance in instances:
        INSTANCE_METRICS[instance] = deque(maxlen=ROLLING_WINDOW_SIZE)
        CIRCUIT_CONFIG[instance] = {
            'status': CLOSED_STATUS,
            'failure_count': 0,
            'retry_after': None,
            'half_opened_count': 0
        }

    ROUND_ROBBIN_QUEUE[service] = deque(maxlen=len(instances))
    SCHEDULING_CYCLE_SIZE[service] = len(instances) * ROLLING_WINDOW_SIZE
    REQUESTS_INSTANCE_WISE[service] = 0
    FASTEST_SERVER_REQUEST_COUNT[service] = 0
    FASTEST_SERVER[service] = None
    SEQUENCE[service] = []

dotenv.load_dotenv(ENV_FILE)
DEV_API_KEY  = os.getenv('DEV_API_KEY')
QA_API_KEY = os.getenv('QA_API_KEY')

# --------------------------------------------------
# TRAFFIC MANAGEMENT CONFIGURATION
# --------------------------------------------------

# Maximum number of requests allowed within the
# configured rate-limit window for an unlisted API key.
DEFAULT_RATE_LIMIT = 100

# Duration of the rate-limiting window in seconds.
RATE_LIMIT_WINDOW = 60

# Rate limits assigned to individual API keys.
DEV_RATE_LIMIT = 500
QA_RATE_LIMIT = 250

# Daily request quotas assigned to individual API keys.
DEV_API_QUOTA = 5000
QA_API_QUOTA = 2500

# Default daily quota for API keys without a specific quota.
DEFAULT_API_QUOTA = 500

# Duration of the daily quota period in seconds.
QUOTA_DURATION = 86400


# --------------------------------------------------
# REQUEST SIZE CONFIGURATION
# --------------------------------------------------

# Maximum request body size accepted by the gateway (1 MiB).
MAX_REQUEST_BODY_SIZE = 1 * 1024 * 1024


# --------------------------------------------------
# CLIENT CONCURRENCY CONFIGURATION
# --------------------------------------------------

# Maximum number of simultaneous requests permitted
# for each client type.
CLIENT_CONCURRENCY_LIMITS = {
    "dev": 5,
    "user": 2,
}

# Stores concurrency semaphores for each client.
CLIENT_SEMAPHORES = {}

# Stores asynchronous locks used to synchronize
# concurrent access to client request counters.
CLIENT_LOCKS = {}

# Tracks the number of currently active requests
# for each client.
CLIENT_ACTIVE_REQUESTS = {}


# --------------------------------------------------
# ENVIRONMENT VALIDATION
# --------------------------------------------------

# Ensure that both required API keys are configured
# and that they are different from each other.
if not DEV_API_KEY or not QA_API_KEY:
    raise RuntimeError("Required API keys are missing from environment")

if DEV_API_KEY == QA_API_KEY:
    raise RuntimeError("API keys must be unique")


# --------------------------------------------------
# QUOTA DATE INITIALIZATION
# --------------------------------------------------

# Get the current UTC date with the time set to midnight.
# Used to initialize the daily API quota expiry timestamp.
CURRENT_DATE = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)

# Convert the UTC midnight date into a Unix timestamp.
CURRENT_TIMESTAMP = int(datetime.timestamp(CURRENT_DATE))

# --------------------------------------------------
# API KEY PERSISTENCE AND AUTHENTICATION
# --------------------------------------------------

# Stores API key details in the JSON configuration file.
# API keys are stored using their SHA-256 hashes.
def save_api_keys(stats):
    data = {"api_keys":stats}
    with open(CONFIG_FILE, 'w') as f:
        json.dump(data, f, indent=4)

# Generates a SHA-256 hash of the supplied API key.
def hash_api_key(api_key: str) -> str:
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()

# Loads existing API key records from the configuration file.
# If the file does not exist, initializes and saves the default keys.
def load_api_keys():
    if CONFIG_FILE.exists():
        with open(CONFIG_FILE, 'r') as f:
            data = json.load(f)
            return data['api_keys']

    else:
        initial_data = initialize_api_keys()
        save_api_keys(initial_data)
        return initial_data

# Creates the initial API key records for DEV and QA clients.
# Each record includes client details, role, expiry and daily quota.
def initialize_api_keys():
    dev_api_key, qa_api_key = DEV_API_KEY, QA_API_KEY
    hashed_dev_key, hashed_qa_key = hash_api_key(dev_api_key), hash_api_key(qa_api_key)
    auth_data = {hashed_dev_key: {
        "client": "dev",
        "role": "admin",
        "expires_at": int(datetime.timestamp(datetime.now(timezone.utc) + timedelta(hours=1))),
        "quota_count": DEV_API_QUOTA,
        "quota_expires_at": CURRENT_TIMESTAMP + QUOTA_DURATION
        },
    hashed_qa_key: {
        "client": "user",
        "role": "user",
        "expires_at": int(datetime.timestamp(datetime.now(timezone.utc) + timedelta(hours=1))),
        "quota_count": QA_API_QUOTA,
        "quota_expires_at": CURRENT_TIMESTAMP + QUOTA_DURATION
    }}
    return auth_data

# Stores all active API key records, indexed by their hashes.
ACTIVE_API_KEYS = load_api_keys()

# Maps API key hashes to their respective per-minute rate limits.
RATE_LIMIT_KEY_WISE = {hash_api_key(DEV_API_KEY): DEV_RATE_LIMIT,
                       hash_api_key(QA_API_KEY): QA_RATE_LIMIT}

# Maps API key hashes to their respective daily request quotas.
QUOTA_LIMIT_KEY_WISE = {hash_api_key(DEV_API_KEY): DEV_API_QUOTA,
                       hash_api_key(QA_API_KEY): QA_API_QUOTA}

# Tracks request counts and timestamps for rate limiting.
API_RATE = {}

# Defines the HTTP methods each role can access
# for each backend service.

ROLE_METHOD_MAP = {
    'admin':{
                "products": ["GET", "POST", "PUT", "PATCH", "DELETE"],
                "users": ["GET", "POST", "PUT", "PATCH", "DELETE"],
                "orders": ["GET", "POST", "PUT", "PATCH", "DELETE"]
            },
    'user':{"products": ["GET", "POST"]}
}

# Timeout configuration
CONNECT_TIMEOUT = float(os.getenv("CONNECT_TIMEOUT", 10.0))
READ_TIMEOUT = float(os.getenv("READ_TIMEOUT", 30.0))
WRITE_TIMEOUT = float(os.getenv("WRITE_TIMEOUT", 30.0))
POOL_TIMEOUT = float(os.getenv("POOL_TIMEOUT", 10.0))

# Health Configuration setup
HEALTH_CHECK_INTERVAL = int(os.getenv("HEALTH_CHECK_INTERVAL", 10))
HEALTH_CHECK_TIMEOUT = float(os.getenv("HEALTH_CHECK_TIMEOUT", 3))
HEALTH_CHECK_PATH = "/health"

HEALTH_STATUS = {
    url: False
    for instances in BACKEND_POOLS.values()
    for url in instances
}

# Graceful Shutdown setup
GRACEFUL_SHUTDOWN_TIMEOUT = int(os.getenv("GRACEFUL_SHUTDOWN_TIMEOUT", 10))



def initialize_client_concurrency():

    for client in CLIENT_CONCURRENCY_LIMITS:
        CLIENT_LOCKS[client] = asyncio.Lock()
        CLIENT_ACTIVE_REQUESTS[client] = 0
        


def initialize_client_semaphores():
    for client, limit in CLIENT_CONCURRENCY_LIMITS.items():
        CLIENT_SEMAPHORES[client] = asyncio.BoundedSemaphore(limit)

async def acquire_client_slot(client):
    async with CLIENT_LOCKS[client]:
        if CLIENT_ACTIVE_REQUESTS[client] >= CLIENT_CONCURRENCY_LIMITS[client]:
            return False

        CLIENT_ACTIVE_REQUESTS[client] += 1
        return True

async def release_client_slot(client):
    async with CLIENT_LOCKS[client]:
        if CLIENT_ACTIVE_REQUESTS[client] > 0:
            CLIENT_ACTIVE_REQUESTS[client] -= 1
            return True

        return False

def check_api_rate(hashed_api_key):
    current_timestamp = time.monotonic()
    quota_timestamp = int(datetime.now(timezone.utc).timestamp())

    rate_data = API_RATE.get(
        hashed_api_key,
        {'count': 0, 'last_updated': current_timestamp}
    )

    time_difference = current_timestamp - rate_data['last_updated']

    if time_difference >= RATE_LIMIT_WINDOW:
        rate_data['count'] = 1
        rate_data['last_updated'] = current_timestamp
        time_difference = 0
    else:
        rate_data['count'] += 1

    API_RATE[hashed_api_key] = rate_data

    limit = RATE_LIMIT_KEY_WISE.get(
        hashed_api_key,
        DEFAULT_RATE_LIMIT
    )
    next_midnight = (
            datetime.fromtimestamp(quota_timestamp, timezone.utc)
            .replace(hour=0, minute=0, second=0, microsecond=0)
            + timedelta(days=1)
    )


    if quota_timestamp >= ACTIVE_API_KEYS[hashed_api_key]["quota_expires_at"]:
        ACTIVE_API_KEYS[hashed_api_key]["quota_count"] = QUOTA_LIMIT_KEY_WISE.get(hashed_api_key, DEFAULT_API_QUOTA)
        ACTIVE_API_KEYS[hashed_api_key]["quota_expires_at"] = int(next_midnight.timestamp())

    daily_allowed = ACTIVE_API_KEYS[hashed_api_key]["quota_count"] > 0
    rate_allowed = rate_data['count'] <= limit
    if daily_allowed and rate_allowed:
        ACTIVE_API_KEYS[hashed_api_key]["quota_count"] -= 1

    save_api_keys(ACTIVE_API_KEYS)
    return {
        "allowed": rate_data['count'] <= limit,
        "daily_allowed": daily_allowed,
        "limit": limit,
        "daily_limit": QUOTA_LIMIT_KEY_WISE.get(hashed_api_key, DEFAULT_API_QUOTA),
        "remaining": max(0, limit - rate_data['count']),
        "daily_remaining": max(0, ACTIVE_API_KEYS[hashed_api_key]["quota_count"]),
        "reset_after": math.ceil(max(0, RATE_LIMIT_WINDOW - time_difference)),
        "daily_reset_after": ACTIVE_API_KEYS[hashed_api_key]["quota_expires_at"] - quota_timestamp
    }



def generate_api_key():
    return secrets.token_urlsafe(32)


def revoke_api_key(api_key: str):
    hashed_key = hash_api_key(api_key)
    if hashed_key not in ACTIVE_API_KEYS:
        return False
    ACTIVE_API_KEYS.pop(hashed_key)
    if hashed_key in API_RATE:
        API_RATE.pop(hashed_key)
    save_api_keys(ACTIVE_API_KEYS)
    return True

def register_api_key(client: str, role: str, expiry_hours:float=1):
    if role not in ROLE_METHOD_MAP:
        raise ValueError(f"Invalid role: {role}")
    if expiry_hours <= 0:
        raise ValueError(f"Invalid duration: {expiry_hours}")
    new_key = generate_api_key()
    hashed_new_key = hash_api_key(new_key)

    ACTIVE_API_KEYS[hashed_new_key] = {'client':client, 'role':role,
                                "expires_at": int(datetime.timestamp(datetime.now(timezone.utc) + timedelta(hours=expiry_hours))),
                                       "quota_count": QUOTA_LIMIT_KEY_WISE.get(hashed_new_key, DEFAULT_API_QUOTA),
                                       "quota_expires_at": CURRENT_TIMESTAMP + QUOTA_DURATION
                                       }

    save_api_keys(ACTIVE_API_KEYS)
    return new_key

def record_response_time(duration, base_url):
    if base_url not in INSTANCE_METRICS:
        raise ValueError(f"url {base_url} not supported")
    INSTANCE_METRICS[base_url].append(duration)



async def verify_api_key(api_key: str = Header(default=None, alias="X-API-Key")):
    if not api_key:
        raise HTTPException(
            status_code=401,
            detail="API key is missing"
        )
    hashed_key = hash_api_key(api_key)
    client_data = next(
        (
            data
            for stored_key, data in ACTIVE_API_KEYS.items()
            if secrets.compare_digest(hashed_key, stored_key)
        ),
        None
    )

    if client_data is None:
        raise HTTPException(
            status_code=401,
            detail="Invalid API key"
        )

    current_time = int(datetime.now(timezone.utc).timestamp())
    expires_at = client_data["expires_at"]

    if current_time >= expires_at:
        raise HTTPException(
            status_code=401,
            detail="Token expired"
        )


    return client_data, hashed_key

# Creating pooled client connection
@asynccontextmanager
async def lifespan(app: FastAPI):
    initialize_client_concurrency()

    app.state.circuit_lock = asyncio.Lock()

    timeout_config = httpx.Timeout(
        connect=CONNECT_TIMEOUT,
        read=READ_TIMEOUT,
        write=WRITE_TIMEOUT,
        pool=POOL_TIMEOUT
    )

    app.state.http_client = httpx.AsyncClient(timeout=timeout_config)
    logging.info("Shared HTTPX client initialized")
    task = asyncio.create_task(periodic_task(app.state.http_client))
    try:
        yield

    finally:

        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            logging.info("Health-check background task cancelled")

        await app.state.http_client.aclose()
        logging.info("Shared HTTPX client closed")


app = FastAPI(lifespan=lifespan)
router = APIRouter()


@app.middleware("http")
async def request_observability(request: Request, call_next):
    request_id = str(uuid.uuid4())
    start = time.perf_counter()
    request.state.request_id = request_id  # Add this line

    logging.info(
        "Request started | id=%s | method=%s | path=%s",
        request_id,
        request.method,
        request.url.path,
    )

    try:
        response = await call_next(request)
    except Exception:
        logging.exception(
            "Request failed | id=%s | path=%s",
            request_id,
            request.url.path,
        )
        raise

    duration_ms = (time.perf_counter() - start) * 1000

    response.headers["X-Request-ID"] = request_id
    response.headers["X-Request-Duration"] = f"{duration_ms:.2f}ms"

    logging.info(
        "Request completed | id=%s | status=%s | duration_ms=%.2f",
        request_id,
        response.status_code,
        duration_ms,
    )

    return response

def get_backend_url(service_name: str) -> list[str]|None:

    if service_name not in BACKEND_POOLS:
        raise ValueError(f"Backend service '{service_name}' not found")

    return BACKEND_POOLS[service_name]

async def check_backend_health(url: str, client: httpx.AsyncClient):
    health_url = f"{url}{HEALTH_CHECK_PATH}"

    try:
        response = await client.get(
            health_url,
            timeout=HEALTH_CHECK_TIMEOUT
        )

        HEALTH_STATUS[url] = response.status_code == 200
        logging.info(
            "Backend health status | backend=%s | healthy=%s",
            url,
            HEALTH_STATUS[url]
        )

    except httpx.PoolTimeout:
        # Gateway-side resource issue; this does not establish
        # that the backend itself is unhealthy.

        logging.warning("Health check skipped due to HTTP pool exhaustion | backend=%s", url)


    except httpx.RequestError:
        HEALTH_STATUS[url] = False
        logging.warning("Backend health check failed | backend=%s", url)


async def periodic_task(client: httpx.AsyncClient):
    while True:
        health_checks = [
            check_backend_health(url, client)
            for instances in BACKEND_POOLS.values()
            for url in instances
        ]

        await asyncio.gather(*health_checks)
        print(f"health: {HEALTH_STATUS}")
        print(f"CIRCUIT_CONFIG: {CIRCUIT_CONFIG}")
        await asyncio.sleep(HEALTH_CHECK_INTERVAL)


def get_eligible_instances(base_urls, excluded_instances=None):

    if excluded_instances is None:
        excluded_instances = set()

    eligible_instances = []

    current_timestamp = int(datetime.now(timezone.utc).timestamp())

    for url in base_urls:

        if url in excluded_instances:
            continue

        if not HEALTH_STATUS.get(url, False):
            continue

        circuit = CIRCUIT_CONFIG[url]
        status = circuit['status']

        if status == CLOSED_STATUS:
            eligible_instances.append(url)

        elif status == OPENED_STATUS:

            retry_after = circuit['retry_after']

            if retry_after is not None and current_timestamp >= retry_after:
                circuit['status'] = HALF_OPENED_STATUS

                if circuit['half_opened_count'] < HALF_OPENED_LIMIT:
                    eligible_instances.append(url)

        elif status == HALF_OPENED_STATUS:

            if circuit['half_opened_count'] < HALF_OPENED_LIMIT:
                eligible_instances.append(url)

    return eligible_instances

def reserve_instance(url):
    if CIRCUIT_CONFIG[url]['status'] == HALF_OPENED_STATUS:
        CIRCUIT_CONFIG[url]['half_opened_count'] += 1

    return url

async def update_circuit_state(base_url, circuit_lock, is_half_open_probe, success):
    async with circuit_lock:

        circuit = CIRCUIT_CONFIG[base_url]

        if is_half_open_probe:
            circuit['half_opened_count'] -= 1

        if success:
            circuit['failure_count'] = 0

            if is_half_open_probe:
                circuit['status'] = CLOSED_STATUS
                circuit['retry_after'] = None

        else:
            circuit['failure_count'] += 1

            if (
                is_half_open_probe
                or circuit['failure_count'] >= FAILURE_THRESHOLD
            ):
                circuit['status'] = OPENED_STATUS
                circuit['retry_after'] = (
                    int(datetime.now(timezone.utc).timestamp())
                    + RECOVERY_TIMEOUT
                )
        print(f"circuit :{circuit}")

async def release_half_open_slot(base_url, circuit_lock):
    async with circuit_lock:
        circuit = CIRCUIT_CONFIG[base_url]

        if (
                circuit['status'] == HALF_OPENED_STATUS
                and circuit['half_opened_count'] > 0
        ):
            circuit['half_opened_count'] -= 1
        print(circuit)
        print(HEALTH_STATUS[base_url])


async def get_target_url(base_urls, service_name, circuit_lock, excluded_instances=None):

    if excluded_instances is None:
        excluded_instances = set()

    # if len(base_urls) == 1:
    #     url = base_urls[0]
    #     if CIRCUIT_CONFIG[url]['status'] == CLOSED_STATUS:
    #         return url
    #
    #     elif CIRCUIT_CONFIG[url]['status'] == OPENED_STATUS and\
    #             int(datetime.now().timestamp()) >= CIRCUIT_CONFIG[url]['retry_after']:
    #         CIRCUIT_CONFIG[url]['status'] = HALF_OPENED_STATUS
    #         return url
    #
    #     raise HTTPException(
    #         status_code=503,
    #         detail="No available backend instances for this service"
    #         )

    global FASTEST_SERVER, FASTEST_SERVER_REQUEST_COUNT, SEQUENCE

    async with circuit_lock:

        eligible_instances = get_eligible_instances(
            base_urls,
            excluded_instances
        )

        # print(f"eligible instances {eligible_instances}")
        if not eligible_instances:
            # print("from line 645")
            raise HTTPException(
                status_code=503,
                detail="No available backend instances for this service"
            )
        # If only one backend is eligible, use it directly.
        if len(eligible_instances) == 1:
            return reserve_instance(eligible_instances[0])

        warmup_complete = all(
            len(INSTANCE_METRICS[url]) == ROLLING_WINDOW_SIZE
            for url in eligible_instances
        )

        if not warmup_complete:
            expected_pool = eligible_instances
            missing_instances = [
                url for url in expected_pool
                if url not in ROUND_ROBBIN_QUEUE[service_name]
            ]

            ROUND_ROBBIN_QUEUE[service_name].extend(missing_instances)

            if not ROUND_ROBBIN_QUEUE[service_name]:
                # print("from line 666")
                raise HTTPException(
                    status_code=503,
                    detail="No available backend instances for this service"
                )

            queue = ROUND_ROBBIN_QUEUE[service_name]
            queue_length = len(queue)

            for _ in range(queue_length):
                candidate_url = queue.popleft()
                queue.append(candidate_url)

                if candidate_url in eligible_instances:
                    return reserve_instance(candidate_url)

            # print("from line 683")
            raise HTTPException(
                status_code=503,
                detail="No available backend instances for this service"
            )



        else:
            # Assumed windows of each instance to be full
            # Calculate average response time
            if not SEQUENCE[service_name]:
                min_avg_time = float("inf")


                for url in eligible_instances:

                    average_time = sum(INSTANCE_METRICS[url]) / ROLLING_WINDOW_SIZE
                    average_time = round(average_time, 2)


                    if average_time < min_avg_time:
                        FASTEST_SERVER[service_name] = url
                        min_avg_time = average_time


                FASTEST_SERVER_REQUEST_COUNT[service_name] = int(0.4 * SCHEDULING_CYCLE_SIZE[service_name])

                ROUND_ROBBIN_QUEUE[service_name].clear()

                for url in eligible_instances:
                    if url != FASTEST_SERVER[service_name]:
                        ROUND_ROBBIN_QUEUE[service_name].append(url)


                SEQUENCE[service_name] = [1] * FASTEST_SERVER_REQUEST_COUNT[service_name]
                SEQUENCE[service_name].extend([0]*(SCHEDULING_CYCLE_SIZE[service_name]-FASTEST_SERVER_REQUEST_COUNT[service_name]))
                random.shuffle(SEQUENCE[service_name])

            # else:
            #     if not excluded_instances:
            #         for url in base_urls:
            #             if url != FASTEST_SERVER[service_name] and url not in ROUND_ROBBIN_QUEUE[service_name]:
            #                 ROUND_ROBBIN_QUEUE[service_name].append(url)

            value = SEQUENCE[service_name].pop(0)
            if value:
                fastest_server = FASTEST_SERVER[service_name]

                if fastest_server in eligible_instances:
                    return reserve_instance(fastest_server)

                # eligible_instances = [
                #     url for url in eligible_instances
                #     if url not in excluded_instances
                # ]
                # if not eligible_instances:
                #     raise HTTPException(
                #         status_code=503,
                #         detail="No available backend instances for this service"
                #     )

                fastest_server = min(
                    eligible_instances,
                    key=lambda url: sum(INSTANCE_METRICS[url]) / len(INSTANCE_METRICS[url])
                )

                # print(f"fastest server: {fastest_server}")
                return reserve_instance(fastest_server)

            else:
                # print(ROUND_ROBBIN_QUEUE)
                queue = ROUND_ROBBIN_QUEUE[service_name]
                queue_length = len(queue)

                # print(f"queue_length: {queue_length}")

                for _ in range(queue_length):
                    candidate_url = queue.popleft()
                    # print(f"Eligible instances: {eligible_instances}")
                    # Your implementation here
                    if candidate_url in eligible_instances:
                        queue.append(candidate_url)
                        return reserve_instance(candidate_url)

                    queue.append(candidate_url)

                # print("from line 767")
                raise HTTPException(status_code=503,
                                    detail="No available backend instances for this service")




def get_service_name(request:Request):

    endpoint_path = request.url.path
    path_segments = endpoint_path.split("/")

    if len(path_segments) < 3 or path_segments[1] != "api":
        raise ValueError("Invalid API path")

    service_name = path_segments[2]

    if service_name not in BACKEND_POOLS:
        raise HTTPException(
            status_code=404,
            detail="Service not found"
        )

    return service_name

@router.api_route("/api/{url_path:path}", methods=['GET','POST','PUT','PATCH','DELETE','HEAD','OPTIONS'])
async def general_gateway(request: Request, url_path, client_details=Depends(verify_api_key)):
    try:
        # Retrieve the client details already validated by the API-key dependency.
        client_data, hashed_api_key = client_details

        # Apply the client's per-minute rate limit and daily API quota.
        api_rate_data = check_api_rate(hashed_api_key)

        rate_headers = {
            "X-RateLimit-Limit": str(api_rate_data["limit"]),
            "X-RateLimit-Remaining": str(api_rate_data["remaining"]),
            "X-RateLimit-Reset": str(api_rate_data["reset_after"]),
            "X-RateLimit-Daily-Limit": str(api_rate_data["daily_limit"]),
            "X-RateLimit-Daily-Remaining": str(api_rate_data["daily_remaining"]),
            "X-RateLimit-Daily-Reset": str(api_rate_data["daily_reset_after"])
        }

        # Reject the request if either traffic limit has been exceeded.
        if not api_rate_data["allowed"]:
            rate_headers["Retry-After"] = str(api_rate_data["reset_after"])
            raise HTTPException(
                status_code=429,
                detail="Request limit exceeded",
                headers=rate_headers
            )

        if not api_rate_data["daily_allowed"]:
            rate_headers["Daily-Retry-After"] = str(api_rate_data["daily_reset_after"])
            raise HTTPException(
                status_code=429,
                detail="Request limit exceeded",
                headers=rate_headers
            )

        # Identify which backend service the incoming URL targets.
        service_name = get_service_name(request)
        method = request.method
        role = client_data.get("role")

        # Check whether the client's role permits access to this service and method.
        role_permissions = ROLE_METHOD_MAP.get(role)

        if role_permissions is None:
            raise HTTPException(
                status_code=403,
                detail="Invalid or unauthorized role"
            )

        allowed_methods = role_permissions.get(service_name)

        if allowed_methods is None:
            raise HTTPException(
                status_code=403,
                detail="You are not authorized to access this service"
            )

        if method not in allowed_methods:
            raise HTTPException(
                status_code=403,
                detail="You are not authorized to perform this operation"
            )

        # Retrieve the service's backend pool and initialize the per-request exclusion set.
        base_urls = get_backend_url(service_name)
        excluded_instances = set()

        # Reuse the request ID created by middleware
        req_id = request.state.request_id

        # Forward incoming headers and attach the same request ID
        http_data = dict(request.headers)
        hop_by_hop_headers = HOP_BY_HOP_HEADERS.copy()

        connection_headers = http_data.get("connection", "")

        hop_by_hop_headers.update(
            header.strip().lower()
            for header in connection_headers.split(",")
            if header.strip()
        )

        for header in hop_by_hop_headers:
            http_data.pop(header, None)

        http_data.pop("x-api-key", None)
        http_data.pop("x-request-id", None)
        http_data["X-Request-ID"] = req_id



        # Get the shared HTTP client and identify the authenticated client's concurrency group.
        client = request.app.state.http_client # Use the created connection instance

        client_type = client_data["client"]
        acquired = await acquire_client_slot(client_type)

        if not acquired:
            raise HTTPException(status_code=429, detail="Concurrency limit exceeded")

        try:
            # Enforce the request-body size limit before forwarding the payload.
            content_length = request.headers.get("content-length")

            if content_length and int(content_length) > MAX_REQUEST_BODY_SIZE:
                raise HTTPException(
                    status_code=413,
                    detail="Request body too large"
                )

            exact_bytes = 0

            chunks = []
            async for chunk in request.stream():
                exact_bytes += len(chunk)
                if exact_bytes > MAX_REQUEST_BODY_SIZE:
                    raise HTTPException(
                        status_code=413,
                        detail="Request body too large"
                    )
                chunks.append(chunk)

            # Buffer the body once so the same payload can be reused for retry attempts.
            content = b"".join(chunks)
            backend_path = url_path[len(service_name):].lstrip("/")

            # Select a backend and forward the request, retrying eligible connection failures.

            for attempt in range(MAX_RETRIES + 1):

                base_url = await get_target_url(
                    base_urls,
                    service_name,
                    request.app.state.circuit_lock,
                    excluded_instances
                )

                async with request.app.state.circuit_lock:
                    is_half_open_probe = (
                            CIRCUIT_CONFIG[base_url]['status'] == HALF_OPENED_STATUS
                    )
                    probe_handled = False

                url = f"{base_url}/{service_name}"

                if backend_path:
                    url = f"{url}/{backend_path}"

                logging.info(
                    "Forwarding request | id=%s | url=%s | attempt=%s",
                    req_id,
                    url,
                    attempt + 1
                )

                start = time.perf_counter()

                try:
                    try:
                        response = await client.request(
                            method=method,
                            url=url,
                            headers=http_data,
                            params=request.query_params,
                            content=content,
                        )

                    except (httpx.ConnectError, httpx.ConnectTimeout):
                        await update_circuit_state(
                            base_url,
                            request.app.state.circuit_lock,
                            is_half_open_probe,
                            success=False
                        )
                        probe_handled = True

                        excluded_instances.add(base_url)

                        logging.warning(
                            "Backend connection failed | id=%s | backend=%s | attempt=%s",
                            req_id,
                            base_url,
                            attempt + 1,
                            exc_info=True
                        )

                        if (
                                attempt == MAX_RETRIES
                                or len(excluded_instances) == len(base_urls)
                        ):
                            raise

                        continue

                    if 500 <= response.status_code < 600:

                        await update_circuit_state(
                            base_url,
                            request.app.state.circuit_lock,
                            is_half_open_probe,
                            success=False
                        )

                        probe_handled = True
                        logging.warning(
                            "Backend returned server error | id=%s | backend=%s | status=%s",
                            req_id,
                            base_url,
                            response.status_code
                        )

                        break



                    elif response.status_code < 500:

                        # The backend responded, so reset consecutive failures.
                        await update_circuit_state(
                            base_url,
                            request.app.state.circuit_lock,
                            is_half_open_probe,
                            success=True
                        )
                        probe_handled = True

                        if 200 <= response.status_code < 300:
                            # Measure the downstream response time and update metrics for successful responses.
                            duration_ms = (time.perf_counter() - start) * 1000
                            record_response_time(duration_ms, base_url)
                            REQUESTS_INSTANCE_WISE[service_name] += 1

                            logging.info(
                                "Downstream response | id=%s | status=%s | content_type=%s | bytes=%s",
                                req_id,
                                response.status_code,
                                response.headers.get("content-type"),
                                len(response.content),
                            )

                        break

                finally:
                    # Release the HALF-OPEN probe slot if the attempt was not handled.
                    # print(CIRCUIT_CONFIG[base_url])
                    if is_half_open_probe and not probe_handled:
                        await release_half_open_slot(
                            base_url,
                            request.app.state.circuit_lock
                        )

        finally:
            await release_client_slot(client_type)


        # Return the downstream response with its status and body, plus gateway rate-limit headers.
        return Response(
            content=response.content,
            status_code=response.status_code,
            media_type=response.headers.get("content-type"),
            headers=rate_headers
        )

    except HTTPException:
        raise
    except httpx.PoolTimeout:
        logging.exception(
            "HTTP connection pool exhausted | id=%s",
            getattr(request.state, "request_id", "unknown"),
        )
        # print("from line 1062")
        raise HTTPException(
            status_code=503,
            detail="Gateway connection pool exhausted",
        )
    except httpx.TimeoutException:
        logging.exception(
            "Downstream request timed out | id=%s",
            getattr(request.state, "request_id", "unknown"),
        )
        raise HTTPException(
            status_code=504,
            detail="Downstream service timed out",
        )

    except httpx.RequestError:
        logging.exception(
            "Downstream request failed | id=%s",
            getattr(request.state, "request_id", "unknown"),
        )
        raise HTTPException(
            status_code=502,
            detail="Downstream service unavailable",
        )

    except Exception:
        logging.exception("Unexpected error in general gateway")
        raise

app.include_router(router)


# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Run Application
if __name__ == "__main__":

    uvicorn.run(
        app,
        host="127.0.0.1",
        port=10002,
        timeout_graceful_shutdown=GRACEFUL_SHUTDOWN_TIMEOUT
    )
    # curl -i -H "X-API-Key: xGRvh2rqo3aCFVtgzWt8jUaraP0I44ALASXofmtsB-4" -X GET http://127.0.0.1:10002/api/products/1