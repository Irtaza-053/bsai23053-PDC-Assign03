"""
main_runner.py  —  PDC Assignment 3
Runs both algorithms under both scenarios, captures all console output
to execution_logs.txt, and prints a final comparison table.
"""

import sys
import io
import time
import importlib

# ── Tee: write to both console and a file ────────────────────────────────────
class Tee:
    def __init__(self, *streams):
        self.streams = streams
    def write(self, data):
        for s in self.streams:
            s.write(data)
    def flush(self):
        for s in self.streams:
            s.flush()

LOG_FILE = "execution_logs.txt"

def main():
    log_fh = open(LOG_FILE, "w", encoding="utf-8")
    tee    = Tee(sys.__stdout__, log_fh)
    sys.stdout = tee

    all_results = []

    # ── Bully Algorithm ───────────────────────────────────────────────────────
    print("=" * 60)
    print("  BULLY ALGORITHM")
    print("=" * 60)
    import bully_algorithm as bully
    all_results.append(
        bully.run_bully(initiator=9, scenario_label="Best-Case (Initiator = Node 9)")
    )
    time.sleep(0.3)
    all_results.append(
        bully.run_bully(initiator=1, scenario_label="Worst-Case (Initiator = Node 1)")
    )

    # ── Ring Algorithm ────────────────────────────────────────────────────────
    print("=" * 60)
    print("  RING ALGORITHM")
    print("=" * 60)
    import ring_algorithm as ring
    all_results.append(
        ring.run_ring(initiator=9, scenario_label="Best-Case (Initiator = Node 9)")
    )
    time.sleep(0.3)
    all_results.append(
        ring.run_ring(initiator=1, scenario_label="Worst-Case (Initiator = Node 1)")
    )

    # ── Combined Comparison Table ─────────────────────────────────────────────
    print("\n" + "=" * 65)
    print("  FINAL COMPARISON TABLE")
    print("=" * 65)
    print(f"{'Algorithm':<10} {'Scenario':<35} {'Msgs':>6} {'Hops':>5} {'ms':>8}")
    print("-" * 65)
    for r in all_results:
        print(
            f"{r['algorithm']:<10} {r['scenario']:<35} "
            f"{r['messages']:>6} {r['hops']:>5} {r['time_ms']:>8}"
        )
    print("=" * 65)
    print(f"\nExecution log saved to: {LOG_FILE}")

    sys.stdout = sys.__stdout__
    log_fh.close()


if __name__ == "__main__":
    main()
