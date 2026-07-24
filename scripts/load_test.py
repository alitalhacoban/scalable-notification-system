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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", default="http://localhost:8080", help="notification-api base URL")
    parser.add_argument("--campaign-id", default=None, help="campaign ID (default: random UUID)")
    parser.add_argument("--total-users", type=int, default=10000, help="total fake users to notify")
    parser.add_argument("--chunk-size", type=int, default=500, help="userIds per POST /api/campaigns request")
    parser.add_argument("--title", default="Black Friday Sale", help="notification title")
    parser.add_argument("--body", default="50% off everything today only!", help="notification body")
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
            response = send_chunk(args.base_url, campaign_id, args.title, args.body, user_ids)
        except urllib.error.URLError as e:
            print(f"Request failed after {sent} users sent: {e}")
            raise SystemExit(1)

        sent += chunk_size
        elapsed = time.monotonic() - start
        print(f"[{elapsed:6.1f}s] sent {sent}/{args.total_users} "
              f"(campaign notificationCount so far: {response.get('notificationCount')})")

    elapsed = time.monotonic() - start
    print()
    print(f"Done. Published {sent} notification requests for campaign '{campaign_id}' in {elapsed:.1f}s.")
    print(f"Watch consumer lag on 'notification-requests' at http://localhost:8090")
    print(f"Check delivery stats later at: GET http://localhost:8083/api/campaigns/{campaign_id}/stats")


if __name__ == "__main__":
    main()
