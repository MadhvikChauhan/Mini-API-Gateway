from http import HTTPStatus
from http.client import responses
from contextlib import asynccontextmanager
import math
import httpx
import secrets
from fastapi import Header, Depends
from fastapi import FastAPI, APIRouter, Request, status, Response, HTTPException
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
import logging
import requests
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

from sqlalchemy.orm import InstanceEvents

ENV_FILE = Path(__file__).resolve().parent / "mini_gateway.env"
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
                    filename="app.log"
                    )
file_path = Path(__file__).resolve().parent / "config.json"

BACKEND_SERVICES = {
    "products": "http://127.0.0.1:10001",
    "users": "http://127.0.0.1:10006",
    "orders": "http://127.0.0.1:10003",
    "payments": "http://127.0.0.1:10004",
    "inventory": "http://127.0.0.1:10005",
}

BACKEND_POOLS = {
    "products": ["http://127.0.0.1:10001", "http://127.0.0.1:10010", "http://127.0.0.1:10011", "http://127.0.0.1:10012"],
    "users": ["http://127.0.0.1:10006"],
    "orders": ["http://127.0.0.1:10003"],
    "payments": ["http://127.0.0.1:10004"],
    "inventory": ["http://127.0.0.1:10005"],
}

ROLLING_WINDOW_SIZE = 5
INSTANCE_METRICS = dict()
ROUND_ROBBIN_QUEUE = dict()
SCHEDULING_CYCLE_SIZE = dict()
REQUESTS_INSTANCE_WISE = dict()
FASTEST_SERVER_REQUEST_COUNT = dict()
FASTEST_SERVER = dict()
SEQUENCE = dict()

for service, instances in BACKEND_POOLS.items():

    for instance in instances:
        INSTANCE_METRICS[instance] = deque(maxlen=ROLLING_WINDOW_SIZE)

    ROUND_ROBBIN_QUEUE[service] = deque(maxlen=len(instances))
    SCHEDULING_CYCLE_SIZE[service] = len(instances) * ROLLING_WINDOW_SIZE
    REQUESTS_INSTANCE_WISE[service] = 0
    FASTEST_SERVER_REQUEST_COUNT[service] = 0
    FASTEST_SERVER[service] = None
    SEQUENCE[service] = []

dotenv.load_dotenv(ENV_FILE)
DEV_API_KEY  = os.getenv('DEV_API_KEY')
QA_API_KEY = os.getenv('QA_API_KEY')

DEFAULT_RATE_LIMIT = 100
RATE_LIMIT_WINDOW = 60  # seconds
DEV_RATE_LIMIT = 500
QA_RATE_LIMIT = 250
DEV_API_QUOTA = 5000
QA_API_QUOTA = 2500
DEFAULT_API_QUOTA = 500
QUOTA_DURATION = 86400

MAX_REQUEST_BODY_SIZE = 1 * 1024 * 1024

CLIENT_CONCURRENCY_LIMITS = {
    "dev": 5,
    "user": 2,
}

CLIENT_SEMAPHORES = {}
CLIENT_LOCKS = {}

CLIENT_ACTIVE_REQUESTS = {}


if not DEV_API_KEY or not QA_API_KEY:
    raise RuntimeError("Required API keys are missing from environment")

if DEV_API_KEY == QA_API_KEY:
    raise RuntimeError("API keys must be unique")

CURRENT_DATE = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
CURRENT_TIMESTAMP = int(datetime.timestamp(CURRENT_DATE))


def save_api_keys(stats):
    data = {"api_keys":stats}
    with open(file_path, 'w') as f:
        json.dump(data, f, indent=4)

def hash_api_key(api_key: str) -> str:
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()


def load_api_keys():
    if file_path.exists():
        with open(file_path, 'r') as f:
            data = json.load(f)
            return data['api_keys']

    else:
        initial_data = initialize_api_keys()
        save_api_keys(initial_data)
        return initial_data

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


ACTIVE_API_KEYS = load_api_keys()
RATE_LIMIT_KEY_WISE = {hash_api_key(DEV_API_KEY): DEV_RATE_LIMIT,
                       hash_api_key(QA_API_KEY): QA_RATE_LIMIT}
QUOTA_LIMIT_KEY_WISE = {hash_api_key(DEV_API_KEY): DEV_API_QUOTA,
                       hash_api_key(QA_API_KEY): QA_API_QUOTA}

API_RATE = {}

ROLE_METHOD_MAP = {
    'admin':{
                "products": ["GET", "POST", "PUT", "PATCH", "DELETE"],
                "users": ["GET", "POST", "PUT", "PATCH", "DELETE"],
                "orders": ["GET", "POST", "PUT", "PATCH", "DELETE"]
            },
    'user':{"products": ["GET", "POST"]}
}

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
                                "expires_at": int(datetime.timestamp(datetime.now(timezone.utc) + timedelta(hours=expiry_hours)))}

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
    app.state.http_client = httpx.AsyncClient(
        timeout=100.0
    )
    logging.info("Shared HTTPX client initialized")
    try:
        yield
    finally:
        await app.state.http_client.aclose()
        logging.info("Shared HTTPX client closed")


app = FastAPI(lifespan=lifespan)
router = APIRouter()
TIMEOUT = (10,30)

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

def get_target_url(base_urls, service_name):
    if len(base_urls) == 1:
        return base_urls[0]

    global FASTEST_SERVER, FASTEST_SERVER_REQUEST_COUNT, SEQUENCE

    warmup_complete = all(
        len(INSTANCE_METRICS[url]) == ROLLING_WINDOW_SIZE
        for url in base_urls
    )

    if not warmup_complete:
        if not ROUND_ROBBIN_QUEUE[service_name]:
            ROUND_ROBBIN_QUEUE[service_name].extend(base_urls)


        candidate_url = ROUND_ROBBIN_QUEUE[service_name].popleft()
        ROUND_ROBBIN_QUEUE[service_name].append(candidate_url)
        return candidate_url



    else:
        # Assumed windows of each instance to be full
        # Calculate average response time
        if not SEQUENCE[service_name]:
            min_avg_time = float("inf")


            for url in base_urls:
                print(f"url: {url}")
                average_time = sum(INSTANCE_METRICS[url]) / ROLLING_WINDOW_SIZE
                average_time = round(average_time, 2)

                print(INSTANCE_METRICS[url])
                print(average_time)
                if average_time < min_avg_time:
                    FASTEST_SERVER[service_name] = url
                    min_avg_time = average_time

            print(f"fastest_server :{FASTEST_SERVER[service_name]}")
            FASTEST_SERVER_REQUEST_COUNT[service_name] = int(0.4 * SCHEDULING_CYCLE_SIZE[service_name])

            ROUND_ROBBIN_QUEUE[service_name].clear()

            for url in base_urls:
                if url != FASTEST_SERVER[service_name]:
                    ROUND_ROBBIN_QUEUE[service_name].append(url)


            SEQUENCE[service_name] = [1] * FASTEST_SERVER_REQUEST_COUNT[service_name]
            SEQUENCE[service_name].extend([0]*(SCHEDULING_CYCLE_SIZE[service_name]-FASTEST_SERVER_REQUEST_COUNT[service_name]))
            random.shuffle(SEQUENCE[service_name])

        value = SEQUENCE[service_name].pop(0)
        if value:
            print(f"Fastest server is selected: {FASTEST_SERVER[service_name]}")
            return FASTEST_SERVER[service_name]

        else:
            candidate_url = ROUND_ROBBIN_QUEUE[service_name].popleft()
            ROUND_ROBBIN_QUEUE[service_name].append(candidate_url)
            print("candidate_url:", candidate_url)
            return candidate_url



def get_service_name(request:Request):

    endpoint_path = request.url.path
    path_segments = endpoint_path.split("/")

    if len(path_segments) < 3 or path_segments[1] != "api":
        raise ValueError("Invalid API path")

    service_name = path_segments[2]

    if service_name not in BACKEND_SERVICES:
        raise HTTPException(
            status_code=404,
            detail="Service not found"
        )

    return service_name

@router.api_route("/api/{url_path:path}", methods=['GET','POST','PUT','PATCH','DELETE','HEAD','OPTIONS'])
async def general_gateway(request: Request, url_path, client_details=Depends(verify_api_key)):
    try:
        client_data, hashed_api_key = client_details
        api_rate_data = check_api_rate(hashed_api_key)

        rate_headers = {
            "X-RateLimit-Limit": str(api_rate_data["limit"]),
            "X-RateLimit-Remaining": str(api_rate_data["remaining"]),
            "X-RateLimit-Reset": str(api_rate_data["reset_after"]),
            "X-RateLimit-Daily-Limit": str(api_rate_data["daily_limit"]),
            "X-RateLimit-Daily-Remaining": str(api_rate_data["daily_remaining"]),
            "X-RateLimit-Daily-Reset": str(api_rate_data["daily_reset_after"])
        }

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


        service_name = get_service_name(request)
        method = request.method
        role = client_data.get("role")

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

        base_urls = get_backend_url(service_name)

        base_url = get_target_url(base_urls, service_name)

        backend_path = url_path[len(service_name):].lstrip("/")
        url = f"{base_url}/{service_name}"

        if backend_path:
            url = f"{url}/{backend_path}"


        # Reuse the request ID created by middleware
        req_id = request.state.request_id

        # Forward incoming headers and attach the same request ID
        http_data = dict(request.headers)
        http_data.pop("x-api-key", None)
        http_data["X-Request-ID"] = req_id

        logging.info(
            "Forwarding request | id=%s | url=%s",
            req_id,
            f"{url}",
        )

        client = request.app.state.http_client # Use the created connection instance

        client_type = client_data["client"]
        acquired = await acquire_client_slot(client_type)

        if not acquired:
            raise HTTPException(status_code=429, detail="Concurrency limit exceeded")

        try:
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

            content = b"".join(chunks)
            start = time.perf_counter()
            response = await client.request(
                method=method,
                url=url,
                headers=http_data,
                params=request.query_params,
                content=content,
            )

            duration_ms = (time.perf_counter() - start) * 1000

            if 200 <= response.status_code < 300:
                record_response_time(duration_ms, base_url)
                REQUESTS_INSTANCE_WISE[service_name] += 1

            logging.info(
                "Downstream response | id=%s | status=%s | content_type=%s | bytes=%s",
                req_id,
                response.status_code,
                response.headers.get("content-type"),
                len(response.content),
            )
        finally:
            await release_client_slot(client_type)


        # Preserve the downstream response status and body
        return Response(
            content=response.content,
            status_code=response.status_code,
            media_type=response.headers.get("content-type"),
            headers=rate_headers
        )

    except HTTPException:
        raise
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
        port=10002
    )
    # curl -i -H "X-API-Key: xGRvh2rqo3aCFVtgzWt8jUaraP0I44ALASXofmtsB-4" -X GET http://127.0.0.1:10002/api/products/1