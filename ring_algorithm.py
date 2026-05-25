"""
Ring Algorithm - Distributed Leader Election
PDC Assignment 3

Nodes are arranged in a logical ring (1 → 2 → 3 → … → 9 → 1).
Election messages travel around the ring accumulating the highest
seen ID.  Once the initiating node receives its own ID back it knows
it has won, then sends a COORDINATOR message around the ring.

A 50 ms simulated latency is injected on every message send.
No shared memory / global variables are used for decisions.
"""

import threading
import time
import queue
import logging

# ── Logging Setup ────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(message)s",
    datefmt="%H:%M:%S.%f"[:-3],
)
log = logging.getLogger(__name__)

# ── Constants ─────────────────────────────────────────────────────────────────
SIMULATED_LATENCY = 0.05   # 50 ms per hop
N_NODES           = 10
FAILED_NODE       = 10     # the leader that "crashed"

# ── Global Metrics ────────────────────────────────────────────────────────────
message_count = 0
hop_rounds    = 0
metrics_lock  = threading.Lock()

def inc_messages(n=1):
    global message_count
    with metrics_lock:
        message_count += n

def inc_hops(n=1):
    global hop_rounds
    with metrics_lock:
        hop_rounds += n

# ── Global Queue Registry ─────────────────────────────────────────────────────
node_queues: dict[int, queue.Queue] = {}

# ── Message Sending Helper ────────────────────────────────────────────────────
def send_message(sender: int, receiver: int, msg_type: str, payload=None):
    """
    Deliver a message with 50 ms simulated network latency.
    Skips messages to the failed node (unreachable).
    Returns True if delivered, False if skipped.
    """
    if receiver == FAILED_NODE:
        return False

    time.sleep(SIMULATED_LATENCY)
    inc_messages()
    inc_hops()                            # every send in ring = 1 sequential hop

    msg = {"type": msg_type, "sender": sender, "payload": payload}
    node_queues[receiver].put(msg)
    log.info(f"  [MSG] Node {sender} → Node {receiver} : {msg_type}  payload={payload}")
    return True


# ── Ring Node Thread ──────────────────────────────────────────────────────────
class RingNode(threading.Thread):
    """
    Implements the Ring Algorithm.

    The logical ring order follows ascending node IDs (1→2→…→9→1),
    skipping the failed node by jumping to the next alive node.
    """

    def __init__(self, node_id: int, ring_order: list[int]):
        super().__init__(daemon=True, name=f"Node-{node_id}")
        self.id         = node_id
        self.ring_order = ring_order          # ordered list of alive nodes
        self.inbox      = node_queues[node_id]
        self.leader     = None
        self.in_election = False
        self.done       = threading.Event()

    def _next_node(self) -> int:
        """Return the next node ID in the ring after self."""
        idx = self.ring_order.index(self.id)
        return self.ring_order[(idx + 1) % len(self.ring_order)]

    # ── Election Initiation ───────────────────────────────────────────────────
    def start_election(self):
        """
        Send an ELECTION message to the next node carrying [self.id].
        """
        log.info(f"[ELECT] Node {self.id} initiates ring election")
        self.in_election = True
        nxt = self._next_node()
        send_message(self.id, nxt, "ELECTION", payload=[self.id])

    # ── Main Message Loop ─────────────────────────────────────────────────────
    def run(self):
        while True:
            try:
                msg = self.inbox.get(timeout=5.0)
            except queue.Empty:
                break

            mtype   = msg["type"]
            payload = msg["payload"]

            if mtype == "ELECTION":
                candidates: list = payload  # accumulated list of node IDs

                if self.id in candidates:
                    # The message has gone full circle back to the initiator.
                    # The highest ID in the list is the new leader.
                    new_leader = max(candidates)
                    log.info(
                        f"[WIN]  Node {self.id} sees its own ID back. "
                        f"Leader = Node {new_leader}"
                    )
                    self.leader = new_leader
                    # Start COORDINATOR phase
                    nxt = self._next_node()
                    send_message(self.id, nxt, "COORDINATOR", payload=new_leader)
                else:
                    # Add self, forward to next
                    updated = candidates + [self.id]
                    nxt     = self._next_node()
                    log.info(
                        f"[FWD]  Node {self.id} forwards ELECTION {updated} → Node {nxt}"
                    )
                    send_message(self.id, nxt, "ELECTION", payload=updated)

            elif mtype == "COORDINATOR":
                new_leader = payload

                if self.leader == new_leader:
                    # We already set this; the COORDINATOR message has gone
                    # full circle — stop forwarding.
                    log.info(
                        f"[DONE] Node {self.id}: COORDINATOR lapped ring. Election complete."
                    )
                    self.done.set()
                else:
                    self.leader = new_leader
                    log.info(
                        f"[ACK]  Node {self.id} acknowledges new leader: Node {new_leader}"
                    )
                    nxt = self._next_node()
                    send_message(self.id, nxt, "COORDINATOR", payload=new_leader)
                    self.done.set()


# ── Runner ────────────────────────────────────────────────────────────────────
def run_ring(initiator: int, scenario_label: str):
    global message_count, hop_rounds
    message_count = 0
    hop_rounds    = 0

    # Build alive node list and ring order
    alive      = sorted(set(range(1, N_NODES + 1)) - {FAILED_NODE})
    ring_order = alive   # 1,2,...,9  (circular)

    # Re-create inbox queues
    for nid in alive:
        node_queues[nid] = queue.Queue()

    # Create and start node threads
    nodes = {}
    for nid in alive:
        n = RingNode(nid, ring_order)
        nodes[nid] = n
        n.start()

    print(f"\n{'='*60}")
    print(f" Ring Algorithm — {scenario_label}")
    print(f" Initiator: Node {initiator} | Failed leader: Node {FAILED_NODE}")
    print(f"{'='*60}")

    start_time = time.time()

    # Kick off election from the chosen initiator
    nodes[initiator].start_election()

    # Wait for all nodes to learn the new leader
    for n in nodes.values():
        n.done.wait(timeout=15)

    elapsed = time.time() - start_time

    # Read leader from any node that finished
    new_leader = next(
        (n.leader for n in nodes.values() if n.leader is not None), "?"
    )

    print(f"\n── Results ──────────────────────────────────────────────")
    print(f"  New Leader     : Node {new_leader}")
    print(f"  Total Messages : {message_count}")
    print(f"  Total Hops     : {hop_rounds}")
    print(f"  Elapsed Time   : {elapsed:.3f}s  ({elapsed*1000:.0f} ms)")
    print(f"{'='*60}\n")

    return {
        "algorithm": "Ring",
        "scenario":  scenario_label,
        "leader":    new_leader,
        "messages":  message_count,
        "hops":      hop_rounds,
        "time_ms":   round(elapsed * 1000),
    }


# ── Entry Point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    results = []

    # Best-case: Node 9 initiates
    results.append(run_ring(initiator=9, scenario_label="Best-Case (Initiator = Node 9)"))
    time.sleep(0.5)

    # Worst-case: Node 1 initiates
    results.append(run_ring(initiator=1, scenario_label="Worst-Case (Initiator = Node 1)"))

    print("\n── Summary Table ────────────────────────────────────────")
    print(f"{'Scenario':<35} {'Messages':>10} {'Hops':>6} {'Time (ms)':>10}")
    print("-" * 65)
    for r in results:
        print(f"{r['scenario']:<35} {r['messages']:>10} {r['hops']:>6} {r['time_ms']:>10}")
    print()
