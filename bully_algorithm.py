"""
Bully Algorithm - Distributed Leader Election
PDC Assignment 3

Each node runs as a separate thread.
Communication is via thread-safe queues (no shared state).
A 50ms simulated latency is injected on every message send.
"""

import threading
import time
import queue
import logging
from collections import defaultdict

# ── Logging Setup ────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(message)s",
    datefmt="%H:%M:%S.%f"[:-3],
)
log = logging.getLogger(__name__)

# ── Constants ─────────────────────────────────────────────────────────────────
SIMULATED_LATENCY = 0.05   # 50 ms per hop
TIMEOUT           = 0.5    # wait this long for an OK before declaring victory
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


# ── Message Queue Registry ────────────────────────────────────────────────────
# Each node has its own inbox queue; no shared state is used for decisions.
node_queues: dict[int, queue.Queue] = {}


# ── Message Sending Helper ────────────────────────────────────────────────────
def send_message(sender: int, receiver: int, msg_type: str, payload=None):
    """
    Deliver a message to receiver's queue after injecting 50 ms latency.
    Silently drops messages to the failed node.
    """
    if receiver == FAILED_NODE:
        return  # simulate unreachable node

    time.sleep(SIMULATED_LATENCY)          # network delay
    inc_messages()

    msg = {"type": msg_type, "sender": sender, "payload": payload}
    node_queues[receiver].put(msg)
    log.info(f"  [MSG] Node {sender} → Node {receiver} : {msg_type}")


# ── Node Thread ───────────────────────────────────────────────────────────────
class BullyNode(threading.Thread):
    """
    Implements the Bully Algorithm.

    States:
      - IDLE        : normal operation
      - ELECTION    : election in progress (waiting for OK)
      - LEADER      : this node is the leader
    """

    def __init__(self, node_id: int, alive_nodes: set[int]):
        super().__init__(daemon=True, name=f"Node-{node_id}")
        self.id          = node_id
        self.alive_nodes = alive_nodes          # shared set (read-only after init)
        self.inbox       = node_queues[node_id]
        self.state       = "IDLE"
        self.leader      = None
        self.got_ok      = False
        self.election_done = threading.Event()

    # ── Election Logic ────────────────────────────────────────────────────────
    def start_election(self, hop_depth: int = 1):
        """
        Broadcast ELECTION to every alive node with a higher ID.
        If no one responds within TIMEOUT, declare self as leader.
        """
        log.info(f"[ELECT] Node {self.id} starts election (hop {hop_depth})")
        self.state   = "ELECTION"
        self.got_ok  = False

        higher = [n for n in self.alive_nodes if n > self.id]

        if not higher:
            # No higher node → this node wins
            self._become_leader(hop_depth)
            return

        # Send ELECTION to all higher-ID nodes (counts as 1 round)
        inc_hops()
        t_list = []
        for n in higher:
            t = threading.Thread(
                target=send_message,
                args=(self.id, n, "ELECTION"),
                daemon=True
            )
            t.start()
            t_list.append(t)
        for t in t_list:
            t.join()

        # Wait for an OK reply
        deadline = time.time() + TIMEOUT
        while time.time() < deadline:
            try:
                msg = self.inbox.get(timeout=deadline - time.time())
                if msg["type"] == "OK":
                    self.got_ok = True
                    log.info(f"[OK]    Node {self.id} received OK from Node {msg['sender']}")
                    break
                else:
                    # Re-queue non-OK messages for main loop
                    self.inbox.put(msg)
            except queue.Empty:
                break

        if not self.got_ok:
            # No response → we are the highest alive node
            self._become_leader(hop_depth + 1)

    def _become_leader(self, hop_depth: int):
        self.state  = "LEADER"
        self.leader = self.id
        log.info(f"[WIN]   Node {self.id} declares itself LEADER")

        # Broadcast COORDINATOR to all other alive nodes (1 more round)
        inc_hops()
        t_list = []
        for n in self.alive_nodes:
            if n != self.id:
                t = threading.Thread(
                    target=send_message,
                    args=(self.id, n, "COORDINATOR", self.id),
                    daemon=True
                )
                t.start()
                t_list.append(t)
        for t in t_list:
            t.join()

        self.election_done.set()

    # ── Main Message Loop ─────────────────────────────────────────────────────
    def run(self):
        while True:
            try:
                msg = self.inbox.get(timeout=2.0)
            except queue.Empty:
                break   # no more messages; thread exits

            mtype  = msg["type"]
            sender = msg["sender"]

            if mtype == "ELECTION":
                # Reply OK immediately, then start own election
                inc_hops()
                send_message(self.id, sender, "OK")
                if self.state != "ELECTION" and self.state != "LEADER":
                    threading.Thread(
                        target=self.start_election,
                        args=(1,),
                        daemon=True
                    ).start()

            elif mtype == "COORDINATOR":
                self.leader = msg["payload"]
                self.state  = "IDLE"
                log.info(f"[ACK]   Node {self.id} acknowledges new leader: Node {self.leader}")
                self.election_done.set()


# ── Runner ────────────────────────────────────────────────────────────────────
def run_bully(initiator: int, scenario_label: str):
    global message_count, hop_rounds
    message_count = 0
    hop_rounds    = 0

    # Re-create all queues
    for nid in range(1, N_NODES + 1):
        node_queues[nid] = queue.Queue()

    # Alive nodes (leader has failed)
    alive = set(range(1, N_NODES + 1)) - {FAILED_NODE}

    # Create and start all node threads
    nodes = {}
    for nid in alive:
        n = BullyNode(nid, alive)
        nodes[nid] = n
        n.start()

    print(f"\n{'='*60}")
    print(f" Bully Algorithm — {scenario_label}")
    print(f" Initiator: Node {initiator} | Failed leader: Node {FAILED_NODE}")
    print(f"{'='*60}")

    start_time = time.time()

    # Trigger election from the chosen initiator
    initiator_node = nodes[initiator]
    initiator_node.start_election(hop_depth=1)

    # Wait for all nodes to finish
    for n in nodes.values():
        n.election_done.wait(timeout=10)

    elapsed = time.time() - start_time

    print(f"\n── Results ──────────────────────────────────────────────")
    print(f"  New Leader     : Node {nodes[initiator].leader}")
    print(f"  Total Messages : {message_count}")
    print(f"  Total Hops     : {hop_rounds}")
    print(f"  Elapsed Time   : {elapsed:.3f}s  ({elapsed*1000:.0f} ms)")
    print(f"{'='*60}\n")

    return {
        "algorithm": "Bully",
        "scenario":  scenario_label,
        "leader":    nodes[initiator].leader,
        "messages":  message_count,
        "hops":      hop_rounds,
        "time_ms":   round(elapsed * 1000),
    }


# ── Entry Point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    results = []

    # Best-case: Node 9 initiates (highest surviving node)
    results.append(run_bully(initiator=9, scenario_label="Best-Case (Initiator = Node 9)"))
    time.sleep(0.5)

    # Worst-case: Node 1 initiates (lowest node)
    results.append(run_bully(initiator=1, scenario_label="Worst-Case (Initiator = Node 1)"))

    print("\n── Summary Table ────────────────────────────────────────")
    print(f"{'Scenario':<35} {'Messages':>10} {'Hops':>6} {'Time (ms)':>10}")
    print("-" * 65)
    for r in results:
        print(f"{r['scenario']:<35} {r['messages']:>10} {r['hops']:>6} {r['time_ms']:>10}")
    print()
