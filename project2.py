import threading
import random
import time
from queue import Queue

# ------------------------------------------------------
# Raft Constants
# ------------------------------------------------------
ELECTION_TIMEOUT_RANGE = (1.0, 2.0)     # randomized
HEARTBEAT_INTERVAL = 0.4


# ------------------------------------------------------
# RPC Message Types
# ------------------------------------------------------
class RequestVote:
    def __init__(self, term, candidate_id):
        self.term = term
        self.candidate_id = candidate_id


class RequestVoteResponse:
    def __init__(self, term, vote_granted):
        self.term = term
        self.vote_granted = vote_granted


class AppendEntries:
    def __init__(self, term, leader_id):
        self.term = term
        self.leader_id = leader_id


class AppendEntriesResponse:
    def __init__(self, term, success):
        self.term = term
        self.success = success


# ------------------------------------------------------
# Raft Node
# ------------------------------------------------------
class RaftNode(threading.Thread):
    def __init__(self, node_id, cluster):
        super().__init__()
        self.node_id = node_id
        self.cluster = cluster

        self.current_term = 0
        self.voted_for = None
        self.state = "Follower"
        self.log = []

        self.message_queue = Queue()
        self.running = True

        self.last_heartbeat = time.time()

    # ------------------------------------------------------
    # Utility Logging
    # ------------------------------------------------------
    def log_event(self, msg):
        print(f"[Node {self.node_id} | Term {self.current_term} | {self.state}] {msg}")

    # ------------------------------------------------------
    # RPC Send
    # ------------------------------------------------------
    def send(self, target_id, msg):
        self.cluster[target_id].message_queue.put(msg)

    def broadcast(self, msg):
        for i in self.cluster:
            if i != self.node_id:
                self.send(i, msg)

    # ------------------------------------------------------
    # Election Start
    # ------------------------------------------------------
    def start_election(self):
        self.state = "Candidate"
        self.current_term += 1
        self.voted_for = self.node_id
        self.votes = 1

        self.log_event("Starting election")

        # Send RequestVote RPC
        rv = RequestVote(self.current_term, self.node_id)
        self.broadcast(rv)

    # ------------------------------------------------------
    # Handle Messages
    # ------------------------------------------------------
    def handle_message(self, msg):
        if isinstance(msg, RequestVote):
            self.handle_request_vote(msg)

        elif isinstance(msg, RequestVoteResponse):
            self.handle_vote_response(msg)

        elif isinstance(msg, AppendEntries):
            self.handle_append_entries(msg)

        elif isinstance(msg, AppendEntriesResponse):
            pass  # For simplicity not needed here

    # ------------------------------------------------------
    # Handle RequestVote
    # ------------------------------------------------------
    def handle_request_vote(self, msg):
        if msg.term > self.current_term:
            self.current_term = msg.term
            self.state = "Follower"
            self.voted_for = None

        vote_granted = False
        if msg.term == self.current_term and (self.voted_for is None):
            vote_granted = True
            self.voted_for = msg.candidate_id
            self.log_event(f"Voting for Node {msg.candidate_id}")

        self.send(msg.candidate_id, RequestVoteResponse(self.current_term, vote_granted))

    # ------------------------------------------------------
    # Handle Vote Response
    # ------------------------------------------------------
    def handle_vote_response(self, msg):
        if self.state != "Candidate":
            return

        if msg.term > self.current_term:
            self.state = "Follower"
            self.current_term = msg.term
            self.voted_for = None
            return

        if msg.vote_granted:
            self.votes += 1
            self.log_event(f"Received vote ({self.votes})")

            if self.votes > len(self.cluster) // 2:
                self.state = "Leader"
                self.log_event("Elected LEADER")
                self.start_heartbeat_loop()

    # ------------------------------------------------------
    # Handle AppendEntries (heartbeat)
    # ------------------------------------------------------
    def handle_append_entries(self, msg):
        if msg.term >= self.current_term:
            self.state = "Follower"
            self.current_term = msg.term
            self.last_heartbeat = time.time()
        self.send(msg.leader_id, AppendEntriesResponse(self.current_term, True))

    # ------------------------------------------------------
    # Leader: Heartbeat
    # ------------------------------------------------------
    def start_heartbeat_loop(self):
        def hb_loop():
            while self.state == "Leader" and self.running:
                self.broadcast(AppendEntries(self.current_term, self.node_id))
                self.log_event("Heartbeat sent")
                time.sleep(HEARTBEAT_INTERVAL)

        threading.Thread(target=hb_loop, daemon=True).start()

    # ------------------------------------------------------
    # Main Thread Loop
    # ------------------------------------------------------
    def run(self):
        while self.running:
            timeout = random.uniform(*ELECTION_TIMEOUT_RANGE)

            try:
                msg = self.message_queue.get(timeout=timeout)
                self.handle_message(msg)

            except:
                # Election timeout
                if self.state != "Leader":
                    self.start_election()

    # ------------------------------------------------------
    # Stop Node
    # ------------------------------------------------------
    def stop(self):
        self.running = False


# ------------------------------------------------------
# Simulate Cluster
# ------------------------------------------------------
def run_simulation(num_nodes=5, fail_node=True):
    cluster = {}
    for i in range(num_nodes):
        cluster[i] = RaftNode(i, cluster)

    # Start nodes
    for n in cluster.values():
        n.start()

    # Allow normal election & heartbeats
    time.sleep(8)

    # Simulate failure
    if fail_node:
        failing = random.choice(list(cluster.keys()))
        cluster[failing].log_event("Simulating FAILURE")
        cluster[failing].stop()

        time.sleep(5)
        print("\n--- Cluster should now elect a NEW leader ---\n")
        time.sleep(5)

    # Stop all nodes
    for n in cluster.values():
        n.stop()


# ------------------------------------------------------
# Run Simulation
# ------------------------------------------------------
if __name__ == "__main__":
    run_simulation()
