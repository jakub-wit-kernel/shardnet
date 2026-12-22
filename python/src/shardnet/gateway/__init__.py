# SPDX-License-Identifier: Apache-2.0
"""HTTP reverse proxy and API gateway built on :mod:`shardnet.http`.

Requests are matched against an ordered route table, checked against
access lists, rate limits and concurrency limits, and streamed to an
endpoint of the route's upstream pool, picked by a load-balancing
policy that skips endpoints failing active health checks, ejected by
passive outlier detection, or behind an open circuit breaker.
"""
