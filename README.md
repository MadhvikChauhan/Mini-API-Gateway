# Mini API Gateway

A Python-based API Gateway built with **FastAPI** and **HTTPX**. It acts as a single entry point for client requests, handling authentication, authorization, traffic management, request forwarding, load balancing, and backend failure recovery.

## 1. Project Overview

The Mini API Gateway sits between clients and backend services.

Instead of clients communicating directly with individual backend services, they send requests to the gateway. The gateway validates the request, applies security and traffic policies, selects an appropriate backend instance, and forwards the request.

### Key Features

- Centralized API request routing and forwarding.
- API key-based authentication.
- Role-based access control (RBAC).
- API key expiration handling.
- Per-client rate limiting and daily quotas.
- Request body size restrictions.
- Per-client concurrency limits.
- Request correlation IDs and duration tracking.
- Round Robin load balancing.
- Adaptive load balancing based on backend response times.
- Backend retry and recovery handling.
- Backend instance exclusion during retry attempts.

## 2. Architecture

```text
                 Client
                   |
                   v
            Mini API Gateway
                   |
          Authentication
                   |
          Authorization (RBAC)
                   |
           Traffic Management
                   |
          Request Processing
                   |
           Load Balancer
                   |
          Backend Selection
                   |
          Retry / Recovery
                   |
          +--------+--------+
          |        |        |
          v        v        v
       Backend  Backend  Backend
       Instance Instance Instance
```

The gateway forwards requests to the configured backend service and returns the backend response to the client.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Core programming language |
| FastAPI | Gateway API framework |
| HTTPX | Asynchronous HTTP communication |
| Uvicorn | ASGI server |
| asyncio | Asynchronous concurrency management |
| python-dotenv | Environment variable management |
| JSON | Configuration and API key persistence |
| Logging | Application and request logging |

## 4. Request Routing and Forwarding

The gateway provides a generic API route:

```text
/api/{url_path:path}
```

It supports the following HTTP methods:

- GET
- POST
- PUT
- PATCH
- DELETE
- HEAD
- OPTIONS

The gateway identifies the target backend service using the incoming request path and forwards the request to the corresponding configured backend.

### Backend Configuration

Backend instances are maintained in service-specific pools.

| Service | Backend Instances |
|---|---|
| Products | 10001, 10010, 10011, 10012 |
| Users | 10006 |
| Orders | 10003 |
| Payments | 10004 |
| Inventory | 10005 |

The Products and Users backend services are currently implemented. The remaining services are configured for future development.

## 5. Authentication and Authorization

### API Key Authentication

The gateway uses API keys for client authentication.

- API keys are provided through the `X-API-Key` request header.
- API keys are stored as SHA-256 hashes in `config.json`.
- API keys are loaded using environment-based configuration.
- Expired, missing, or invalid API keys are rejected.

Environment variables:

```env
DEV_API_KEY=your_dev_api_key
QA_API_KEY=your_qa_api_key
```

### Role-Based Access Control (RBAC)

The gateway assigns roles to authenticated clients and restricts access based on HTTP methods and service permissions.

| Role | Products | Users | Orders |
|---|---|---|---|
| Admin | GET, POST, PUT, PATCH, DELETE | GET, POST, PUT, PATCH, DELETE | GET, POST, PUT, PATCH, DELETE |
| User | GET, POST | Not configured | Not configured |

Requests that do not satisfy the authorization rules are rejected.

## 6. Traffic Management

### Rate Limiting

The gateway implements a time-window-based rate limiter to control the number of requests a client can make.

Current configured limits:

| Client | Requests per 60 seconds |
|---|---:|
| Dev | 500 |
| QA | 250 |
| Default | 100 |

### Daily API Quotas

Daily quotas restrict the total number of requests a client can make within a 24-hour window.

| Client | Daily Quota |
|---|---:|
| Dev | 5,000 |
| QA | 2,500 |
| Default | 500 |

### Request Body Size Restriction

The gateway restricts incoming request bodies to a maximum size of **1 MiB**.

Requests exceeding this limit are rejected with HTTP 413.

### Concurrency Control

The gateway limits the number of simultaneously active requests per client.

| Client | Maximum Concurrent Requests |
|---|---:|
| Dev | 5 |
| User | 2 |

Requests exceeding the configured concurrency limit are rejected with HTTP 429.

## 7. Request Tracking and Logging

The gateway generates a unique UUID for every incoming request.

This identifier is used to correlate gateway activity and downstream requests.

### Request Tracking Headers

| Header | Description |
|---|---|
| `X-Request-ID` | Unique request correlation identifier |
| `X-Request-Duration` | Time taken to process the request |

The gateway:

- Generates a unique request ID.
- Stores the ID in the request state.
- Forwards the request ID to the backend.
- Adds the request ID and request duration to the response.
- Logs request initiation and completion.

This helps trace individual requests across the gateway and backend services.

## 8. Load Balancing

The gateway supports multiple backend instances for a service and distributes incoming requests between them.

### Round Robin Load Balancing

During the initial warm-up period, backend instances are selected using Round Robin scheduling.

The gateway maintains a queue of backend instances and rotates selections to distribute requests.

### Adaptive Load Balancing

After collecting sufficient response-time metrics, the gateway switches to adaptive scheduling.

Key characteristics:

- Maintains a rolling window of five response-time samples per backend instance.
- Calculates the average response time of each instance.
- Identifies the fastest backend instance.
- Allocates 40% of the scheduling cycle to the fastest instance.
- Distributes the remaining 60% among other instances using Round Robin.
- Regenerates the scheduling cycle after every 20 selections for a four-instance pool.

Only successful HTTP 2xx backend responses contribute to response-time metrics.

This prevents unsuccessful backend responses from being treated as evidence of good performance.

### Backend Instance Exclusion

The load balancer supports temporarily excluding backend instances.

- Excluded instances are skipped during backend selection.
- Remaining eligible instances continue receiving requests.
- If the fastest instance is excluded, the next fastest eligible instance can be selected.
- If all instances are excluded, the gateway returns HTTP 503.

The Round Robin queue retains excluded instances so they can become eligible again when the exclusion is no longer applicable.

## 9. Backend Retry and Recovery

The gateway implements retry handling for configured backend connection failures.

### Retry Handling

- Supports retry attempts for HTTPX connection errors and connection timeouts.
- Excludes failed backend instances from subsequent attempts for the current request.
- Selects another eligible backend instance for the next attempt.
- Uses a maximum of two retries after the initial attempt.

### Backend Recovery

Backend exclusions are temporary and apply to the current request.

When a subsequent request arrives, previously excluded instances can participate in backend selection again.

If no eligible backend instance is available, the gateway returns HTTP 503.

This allows the gateway to continue serving requests through available backend instances without permanently removing temporarily failing instances from the pool.

## 10. Error Handling

The gateway handles common request and backend failures.

| HTTP Status | Scenario |
|---|---|
| 401 | Missing, invalid, or expired API key |
| 403 | Unauthorized access based on RBAC |
| 413 | Request body exceeds the allowed size |
| 429 | Rate limit, quota, or concurrency limit exceeded |
| 502 | Backend service unavailable due to a request-level failure |
| 503 | No eligible backend instances available |
| 504 | Backend request timeout |

The gateway returns appropriate error responses rather than exposing internal implementation details to clients.

## 11. Running the Project

### Prerequisites

- Python 3.10+
- pip

### Install Dependencies

```bash
pip install fastapi uvicorn httpx python-dotenv
```

Install any additional dependencies required by your implementation.

### Configure Environment Variables

Create the environment file referenced by the gateway configuration and provide the required API keys.

### Start the Gateway

Run the gateway application:

```bash
python main.py
```

The gateway runs using Uvicorn.

### Example API Request

```bash
curl -X GET "http://127.0.0.1:8000/api/products" ^
-H "X-API-Key: your_dev_api_key"
```

Replace the URL, port, and API key according to your local configuration.

## 12. Project Roadmap

### Implemented

- API routing and request forwarding.
- API key authentication and expiration.
- Role-based access control.
- Rate limiting and daily quotas.
- Request body size restrictions.
- Client concurrency limits.
- Request IDs and duration tracking.
- Round Robin load balancing.
- Adaptive response-time-based load balancing.
- Backend retry and recovery handling.

### Upcoming

**Phase 4 – Reliability and Resilience**
- Configurable connection, read, and write timeouts.
- Circuit breaker implementation.
- Backend health checks.
- Graceful shutdown.

**Phase 5 – Observability**
- Structured logging improvements.
- Prometheus metrics.
- Grafana dashboards.
- OpenTelemetry integration.

**Phase 6 – Automated Testing and Performance**
- Pytest integration.
- HTTPX mock transport.
- Integration and failure scenario testing.
- Load and performance benchmarking.

**Phase 7 – Deployment**
- Dockerization.
- Production ASGI deployment.
- Environment-based configuration.
- Health and readiness endpoints.
- Secure secrets management.

**Phase 8 – Advanced Features**
- Redis-based caching.
- API versioning.
- Request and response transformations.
- Service discovery.
- WebSocket support.
- TLS configuration.

---

## 13. Project Objective

The objective of this project is to build a practical API Gateway while understanding the HTTP request lifecycle, reverse proxy architecture, authentication, authorization, traffic management, load balancing, asynchronous communication, and backend reliability.

The project is being developed incrementally, with an emphasis on understanding the implementation and the architectural decisions behind each feature.