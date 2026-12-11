#!/usr/bin/env python3
"""Fire a large campaign at notification-api in chunks and report progress.

Simulates "marketing wants to send N push notifications instantly" by POSTing
a campaign in batches of --chunk-size user IDs to notification-api's
POST /api/campaigns endpoint. Each user ID becomes one NotificationRequestedEvent
published to the notification-requests Kafka topic. Watch consumer lag on that
topic (and rate limiting / DLQ growth) in Kafka UI at http://localhost:8090
while this runs.

Usage:
    python3 scripts/load_test.py --total-users 10000
    python3 scripts/load_test.py --total-users 100000 --chunk-size 1000
"""

import argparse
import json
import time
import urllib.error
import urllib.request
import uuid


def send_chunk(base_url: str, campaign_id: str, title: str, body: str, user_ids: list[str]) -> dict:
    payload = json.dumps({
        "campaignId": campaign_id,
        "title": title,
        "body": body,
        "userIds": user_ids,
    }).encode("utf-8")

    request = urllib.request.Request(
        f"{base_url}/api/campaigns",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request) as response:
        return json.loads(response.read().decode("utf-8"))


def send_chunk_with_retry(base_url: str, campaign_id: str, title: str, body: str,
                          user_ids: list[str], max_retries: int) -> dict:
    """POST a chunk, re-sending the same userIds on 503 (some events weren't acked by Kafka).

    Safe to repeat: notification IDs are derived from campaignId + userId, so events that
    already made it are dropped as duplicates by notification-worker.
    """
    backoff = 1.0
    for attempt in range(max_retries + 1):
        try:
            return send_chunk(base_url, campaign_id, title, body, user_ids)
        except urllib.error.HTTPError as e:
            if e.code != 503 or attempt == max_retries:
                raise
            try:
                failed = json.loads(e.read().decode("utf-8")).get("failedCount")
            except (ValueError, AttributeError):
                failed = "?"
            print(f"  chunk not fully published (failedCount={failed}), "
                  f"retrying in {backoff:.0f}s ({attempt + 1}/{max_retries})")
            time.sleep(backoff)
            backoff *= 2
    raise AssertionError("unreachable")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", default="http://localhost:8080", help="notification-api base URL")
    parser.add_argument("--campaign-id", default=None, help="campaign ID (default: random UUID)")
    parser.add_argument("--total-users", type=int, default=10000, help="total fake users to notify")
    parser.add_argument("--chunk-size", type=int, default=500, help="userIds per POST /api/campaigns request")
    parser.add_argument("--title", default="Black Friday Sale", help="notification title")
    parser.add_argument("--body", default="50% off everything today only!", help="notification body")
    parser.add_argument("--max-retries", type=int, default=3,
                        help="re-send a chunk this many times when the API answers 503 (not all events acked)")
    args = parser.parse_args()

    campaign_id = args.campaign_id or f"load-test-{uuid.uuid4()}"

    print(f"Campaign: {campaign_id}")
    print(f"Target:   {args.total_users} users in chunks of {args.chunk_size}")
    print(f"API:      {args.base_url}/api/campaigns")
    print()

    sent = 0
    start = time.monotonic()
    user_counter = 0

    while sent < args.total_users:
        chunk_size = min(args.chunk_size, args.total_users - sent)
        user_ids = [f"load-test-user-{user_counter + i}" for i in range(chunk_size)]
        user_counter += chunk_size

        try:
            response = send_chunk_with_retry(args.base_url, campaign_id, args.title, args.body,
                                             user_ids, args.max_retries)
        except urllib.error.URLError as e:
            print(f"Request failed after {sent} users sent: {e}")
            raise SystemExit(1)

        sent += chunk_size
        elapsed = time.monotonic() - start
        print(f"[{elapsed:6.1f}s] sent {sent}/{args.total_users} "
              f"(chunk publishedCount: {response.get('publishedCount')}/{response.get('notificationCount')})")

    elapsed = time.monotonic() - start
    print()
    print(f"Done. Published {sent} notification requests for campaign '{campaign_id}' in {elapsed:.1f}s.")
    print(f"Watch consumer lag on 'notification-requests' at http://localhost:8090")
    print(f"Check delivery stats later at: GET http://localhost:8083/api/campaigns/{campaign_id}/stats")


if __name__ == "__main__":
    main()
