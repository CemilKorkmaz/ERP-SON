"""Move retained gateway dead-letter rows back to the durable outbound queue."""
import argparse
from gateway.core import StoreAndForward

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--sqlite", default="gateway-data/gateway.sqlite3", help="Existing gateway SQLite file (not overwritten)")
    parser.add_argument("--limit", type=int, default=100)
    args = parser.parse_args()
    store = StoreAndForward(args.sqlite)
    try:
        print(f"Requeued {store.requeue_errors(max(1, args.limit))} retained error-queue message(s).")
    finally:
        store.close()
