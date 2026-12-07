import asyncio
from dataclasses import dataclass, field
from datetime import datetime
import fcntl
import json
from pathlib import Path
import random
import sys
from time import monotonic

NODES = range(1, 6)
PREPARE_QUORUM = 2
VOTE_QUORUM = 3
ACCEPT_QUORUM = 4
VOTE_TIMEOUT = 21.0
SYNC_BATCH = 100
RUNTIME = Path(".paxos")
PAXOS_MESSAGES = {
    "PREPARE", "PROMISE", "VOTE_REQUEST", "VOTE_REPLY", "ACCEPT", "ACCEPTED", "DECIDE",
}

# one attempt to reach consensus using a particular ballot
@dataclass
class Attempt:
    slot: int
    ballot: int
    epoch: int # helps invalidate old attempts when a node is paused
    expected_reply: str = ""
    op: list | None = None
    replies: dict = field(default_factory=dict)

# safely writes info to a file (writes to temp file first)
def atomic_write(path: Path, contents: str) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(contents, encoding="utf-8")
    temporary.replace(path)

# converts a Python dictionary into bytes that can be sent over a TCP socket
def encode(message: dict) -> bytes:
    return (json.dumps(message, separators=(",", ":")) + "\n").encode("utf-8")

# formats an operation for the message log
def format_operation(op) -> str:
    action, song = op
    return f"{action.lower()} {song}"

# determine whether a student likes, dislikes, or is indifferent to a song
# used by receive() and propose_song()
def preference(student: int, song: int) -> str | None:
    digit = str(song)[student - 1]
    if digit in "12":
        return "ADD"
    if digit in "34":
        return "DELETE"
    return None


class Student:
    def __init__(self, student: int, config: dict, message_log):
        self.id = student # which student this is from 1-5
        self.config = config # cluster configuration: ports, delays, token
        self.message_log = message_log
        self.state_path = RUNTIME / f"state_{student}.json"
        self.decisions = [] # ordered list of applied decisions
        self.playlist = set() # set of songs currently in playlist
        self.promised = 0 # highest ballot promised for current slot
        self.accepted = None # previously accepted operation and its ballot
        self.buffered = {} # learned decisions that cannot yet be applied
        self.highest_seen = {} # highest ballot observed for each slot
        self.paused = False # whether peer communication is disabled
        self.epoch = 0 # generation number used to invalidate interrupted work
        self.stopping = asyncio.Event()
        self.outgoing = set() # pending outgoing network tasks
        self.proposal = None # currently running proposal task
        self.attempt = None # current ballot attempt
        self.delay_min = config["delay_min"]
        self.delay_max = config["delay_max"]
        self.round_trip = 2 * self.delay_max + max(0.3, self.delay_max / 2)
        self.recovery_delay = max(self.round_trip + 0.5, 3 * self.delay_max + 1)
        self.recover_at = float("inf") # time at which recovery can begin
        # if student has run before, it saves its saved state and reconstructs playlist
        if self.state_path.exists():
            saved = json.loads(self.state_path.read_text(encoding="utf-8"))
            self.promised = saved["promised"]
            self.accepted = saved["accepted"]
            self.decisions = saved["decisions"]
            for decision in self.decisions:
                self.apply(decision["op"])
        self.write_outputs()

    # choosing the next slot
    @property
    def slot(self) -> int:
        return len(self.decisions)

    # records send and receive msgs
    def record(self, direction: str, endpoint, message: dict) -> None:
        kind = message.get("type")
        if kind in PAXOS_MESSAGES and direction in ("SEND", "RECV"):
            label = "VOTE REQUEST" if kind == "VOTE_REQUEST" else kind
            arrow = "-->" if direction == "SEND" else "<--"
            fields = f"ballot_num={message['ballot']}   log_index={message['slot']}"
            if kind == "PROMISE":
                accepted = message["accepted"]
                accept_num = accepted["ballot"] if accepted else None
                accept_op = format_operation(accepted["op"]) if accepted else None
                fields += f"   accept_num={accept_num}   accept_op={accept_op}"
            if "op" in message:
                fields += f"   O={format_operation(message['op'])}"
            if kind == "VOTE_REPLY":
                vote = "YES" if message["yes"] else "NO"
                fields += f"       vote={vote}"
            print(f"{self.id} {arrow} {endpoint}: {label:<15}{fields}",
                  file=self.message_log, flush=True)
            return

        timestamp = datetime.now().astimezone().isoformat(timespec="milliseconds")
        print(timestamp, direction, endpoint, json.dumps(message, sort_keys=True),
              file=sys.stderr, flush=True)

    # persists important Paxos state to disk
    def save(self) -> None:
        state = {
            "decisions": self.decisions,
            "promised": self.promised,
            "accepted": self.accepted,
        }
        atomic_write(self.state_path, json.dumps(state) + "\n")

    # generates output files
    def write_outputs(self):
        playlist = [f"{song}\n" for song in sorted(self.playlist, reverse=False)]
        atomic_write(Path(f"playlist_{self.id}.txt"), "".join(playlist))
        changes = []
        for index, decision in enumerate(self.decisions):
            action, song = decision["op"]
            changes.append(f"{index} {action} {song}\n")
        atomic_write(Path(f"changes_{self.id}.log"), "".join(changes))

    # checks whether operation is legal given the current playlist
    def valid(self, op):
        action, song = op
        if action == "ADD":
            return song not in self.playlist
        return action == "DELETE" and song in self.playlist

    # modifies playlist
    def apply(self, op):
        action, song = op
        if not self.valid(op):
            raise RuntimeError(f"invalid committed operation {op}")
        if action == "ADD":
            self.playlist.add(song)
        else:
            self.playlist.remove(song)

    # learns decisions, buffers out-of-order decisions, and applies them in the correct order
    def learn(self, start, entries):
        for index, decision in enumerate(entries, start):
            if index < self.slot:
                previous = self.decisions[index]
            else:
                previous = self.buffered.get(index)
            if previous and previous["op"] != decision["op"]:
                raise RuntimeError(f"conflicting decisions at slot {index}")
            if index >= self.slot:
                self.buffered[index] = decision
        if self.slot not in self.buffered:
            return
        # ensures change log never contains gaps
        while self.slot in self.buffered:
            decision = self.buffered.pop(self.slot)
            self.apply(decision["op"])
            self.highest_seen.pop(self.slot, None)
            self.decisions.append(decision)
        self.promised = 0
        self.accepted = None
        self.recover_at = float("inf")
        self.save()
        self.write_outputs()

    # sends msg to a specific student
    def send(self, recipient: int, kind: str, **fields) -> None:
        if self.paused:
            return
        message = {"type": kind, "from": self.id, **fields}
        if recipient == self.id: # self-messages no delay
            self.record("SEND", recipient, message)
            self.receive(message)
            return
        # msgs to other students
        task = asyncio.create_task(self.deliver(recipient, message)) # network delay
        self.outgoing.add(task)
        task.add_done_callback(self.outgoing.discard)

    # sends same msg to all 5 students including itself
    def broadcast(self, kind: str, **fields) -> None:
        for student in NODES:
            self.send(student, kind, **fields)

    # wait for random network delay, open TCP conn, convert msg to bytes and send, wait for local writer buffer to drain, record outgoing msg, close conn
    async def deliver(self, recipient: int, message: dict) -> None:
        writer = None
        try:
            # await lets other tasks execute during the delay
            await asyncio.sleep(random.uniform(self.delay_min, self.delay_max)) # network delay
            async with asyncio.timeout(2):
                _, writer = await asyncio.open_connection( # after sleeping, opens TCP connection and sends msg. "await" allows other tasks to execute while this task is waiting
                    "127.0.0.1", self.config["base_port"] + recipient - 1
                )
                writer.write(encode({**message, "token": self.config["token"]}))
                await writer.drain()
                self.record("SEND", recipient, message)
        except (OSError, TimeoutError) as error:
            self.record("UNDELIVERED", recipient, {**message, "error": str(error)})
        finally:
            if writer is not None:
                writer.close()

    # state synchronization to ensure that temporarily disconnected nodes eventually have same playlist as everyone else
    # asks all other students for any decisions this node is missing
    def sync(self) -> None:
        for student in NODES:
            if student != self.id:
                self.send(student, "SYNC_REQUEST", start=self.slot) # sends sync request to every other node

    # receiving nodes of SYNC_REQUEST executes: then the node receives the reply and calls learn() to apply the missing decisions
    def send_suffix(self, student: int, start: int) -> None:
        entries = self.decisions[start:start + SYNC_BATCH]
        if entries:
            self.send(student, "SYNC_REPLY", start=start, entries=entries)

    # schedules a future time when the node can attempt to recover an accepted but undecided operation
    def schedule_recovery(self) -> None:
        stagger = max(0.2, 2 * self.delay_max)
        self.recover_at = monotonic() + self.recovery_delay + random.uniform(0, stagger)

    # what a node does when it receives a msg
    def receive(self, message: dict) -> None:
        sender = message["from"]
        self.record("RECV", sender, message)
        kind = message["type"]
        if kind == "SYNC_REQUEST":
            self.send_suffix(sender, message["start"])
            return
        if kind == "SYNC_REPLY":
            self.learn(message["start"], message["entries"])
            return

        index = message["slot"]
        ballot = message["ballot"]

        # receiving DECIDE
        if kind == "DECIDE":
            self.learn(index, [{"ballot": ballot, "op": message["op"]}])
            return
        if index < self.slot:
            if kind == "PREPARE":
                self.send_suffix(sender, index)
            return
        self.highest_seen[index] = max(ballot, self.highest_seen.get(index, 0))
        if kind == "VOTE_REQUEST":
            op = message["op"]
            my_preference = preference(self.id, op[1])
            # indifferent
            yes = my_preference is None or my_preference == op[0]
            self.send(sender, "VOTE_REPLY", slot=index, ballot=ballot, op=op, yes=yes)
        if index > self.slot:
            if kind in {"PREPARE", "VOTE_REQUEST", "ACCEPT"}:
                self.send(sender, "SYNC_REQUEST", start=self.slot)
            return
        
        # receiving PREPARE: if incoming ballot is higher, the node updates its promise and includes any prev. accepted value in its reply
        if kind == "PREPARE" and ballot > self.promised:
            self.promised = ballot
            self.save()
            if self.accepted:
                self.schedule_recovery()
            self.send(sender, "PROMISE", slot=index, ballot=ballot,
                      accepted=self.accepted)

        # receiving ACCEPT
        elif kind == "ACCEPT" and ballot >= self.promised:
            op = message["op"]
            if not self.valid(op):
                return
            if self.accepted and self.accepted["ballot"] == ballot and self.accepted["op"] != op:
                raise RuntimeError(f"conflicting accepts at slot {index}, ballot {ballot}")
            self.promised = ballot
            self.accepted = {"ballot": ballot, "op": op}
            self.save()
            self.schedule_recovery()
            self.send(sender, "ACCEPTED", slot=index, ballot=ballot, op=op)
        elif kind in ("PROMISE", "VOTE_REPLY", "ACCEPTED"):
            self.receive_reply(message)

    # filters incoming replies and stores matching ones
    def receive_reply(self, message):
        attempt = self.attempt
        if attempt is None or not self.attempt_is_active(attempt):
            return
        # checks to not count votes or acceptances from an old attempt
        if message["slot"] != attempt.slot or message["ballot"] != attempt.ballot:
            return
        if message["type"] != attempt.expected_reply:
            return
        if message["type"] != "PROMISE" and message["op"] != attempt.op:
            return
        # stores incoming replies in a dictionary: node id: message
        attempt.replies[message["from"]] = message

    # checks whether a particular Paxos attempt is still valid
    def attempt_is_active(self, attempt):
        return self.slot == attempt.slot and not self.paused and self.epoch == attempt.epoch

    # waits until enough replies arrived, quorum has been reached, or a timeout occurred
    async def wait_for_replies(self, attempt, quorum, timeout):
        deadline = monotonic() + timeout
        replies = attempt.replies
        while self.attempt_is_active(attempt):
            if attempt.expected_reply == "VOTE_REPLY":
                # preference voting
                yes = sum(1 for reply in replies.values() if reply["yes"])
                no = len(replies) - yes
                if yes >= quorum:
                    return "yes"
                if no >= quorum:
                    return "no"
            # cheks whether PREPARE or ACCEPT quorum has been reached
            elif len(replies) >= quorum and self.id in replies:
                return "quorum"
            if monotonic() >= deadline:
                return "timeout"
            await asyncio.sleep(0.05) # waits 0.05 sec before checking again
        return "interrupted"

    # clears previous replies, sets expected reply type, broadcasts request
    def start_phase(self, attempt, request, reply, op=None):
        attempt.expected_reply = reply
        attempt.op = op
        attempt.replies.clear()
        fields = {"slot": attempt.slot, "ballot": attempt.ballot}
        if op is not None:
            fields["op"] = op
        self.broadcast(request, **fields)

    # what the proposer does (worker of run_proposal)
    async def run_attempt(self, index, ballot, requested):
        # create an attempt
        attempt = Attempt(index, ballot, self.epoch)
        self.attempt = attempt
        # prepare
        self.start_phase(attempt, "PREPARE", "PROMISE")
        # wait for 2 promise replies
        result = await self.wait_for_replies(attempt, PREPARE_QUORUM, self.round_trip)
        if result != "quorum": # if prepare fails, retry
            return "retry"

        # highest accepted ballot selection
        highest_accepted = None
        for promise in attempt.replies.values():
            entry = promise["accepted"]
            # if any promise contains an accepted operation, choose operation with highest accepted ballot
            if entry and (highest_accepted is None or entry["ballot"] > highest_accepted["ballot"]):
                highest_accepted = entry
        # choose the operation
        if highest_accepted: # if prev accepted operation, skip preference voting
            op = highest_accepted["op"]
        elif requested is None:
            return "nothing to recover"
        else:
            op = requested
            self.start_phase(attempt, "VOTE_REQUEST", "VOTE_REPLY", op) # broadcast vote request
            result = await self.wait_for_replies(attempt, VOTE_QUORUM, VOTE_TIMEOUT) # wait for 3 yes votes
            # if 3 no votes or timeout, abort
            if result == "no":
                return "vote rejected"
            if result == "timeout":
                return "vote timed out"
            if result == "interrupted":
                return "retry"
        # accept
        self.start_phase(attempt, "ACCEPT", "ACCEPTED", op) # broadcast accept
        result = await self.wait_for_replies(attempt, ACCEPT_QUORUM, self.round_trip) # wait for 4 accepted replies
        if result != "quorum": # if accept quorum fails, retry
            return "retry"
        # decide
        self.broadcast("DECIDE", slot=index, ballot=ballot, op=op) # broadcast decide
        return "decided"

    # schedules the async task, starts proposal
    def begin(self, requested):
        self.proposal = asyncio.create_task(self.run_proposal(self.slot, requested))

    # manages an entire proposal, including ballot generation and retries. (manager of run_attempt)
    async def run_proposal(self, index, requested):
        result = "slot filled"
        try:
            while self.slot == index: # if another operation wins and the node learns the decision, self.slot increases so the loop stops
                if self.paused:
                    await asyncio.sleep(0.1)
                    continue

                # generates a unique ballot number higher than any ballot observed for current slot
                seen = max(self.promised, self.highest_seen.get(index, 0))
                round_number = seen // len(NODES) + 1
                ballot = round_number * len(NODES) + self.id

                result = await self.run_attempt(index, ballot, requested)
                self.attempt = None
                if result != "retry":
                    break
                if self.slot == index and not self.paused:
                    await asyncio.sleep(random.uniform(0.2, max(0.3, 2 * self.delay_max)))
            if self.slot > index:
                winner = self.decisions[index]["op"]
                if requested is None or winner == requested:
                    result = "decided"
                else:
                    result = "another operation won"
            self.record("EVENT", "proposal", {"slot": index, "op": requested, "result": result})
        finally:
            self.attempt = None
            self.proposal = None #  node is available to initiate another proposal now

    # handles commands sent by the user through the other file
    def control(self, message: dict) -> dict:
        command = message["command"]
        if command == "propose_song":
            return self.propose_song(message.get("song"), message.get("op"))
        if command == "status":
            return {"ok": True, "student": self.id, "paused": self.paused, "next_slot": self.slot}
        if command == "stop":
            return {"ok": True, "message": f"student {self.id} stopping"}
        if command == "pause":
            if not self.paused:
                self.paused = True # marks the node as offline for the protocol
                self.epoch += 1 # invalidates attempts from before the pause
                for task in self.outgoing:
                    task.cancel() # cancels pending outgoing msgs
            return {"ok": True, "message": f"student {self.id} paused"} # confirms pause command
        if command == "resume":
            if self.paused:
                self.paused = False
                if self.accepted:
                    self.schedule_recovery()
                self.sync()
            return {"ok": True, "message": f"student {self.id} online"}
        return {"ok": False, "message": "unknown command"}

    # checks 5 conditions before starting Paxos
    def propose_song(self, song, action):
        # is the node paused?
        if self.paused:
            return {"ok": False, "message": f"student {self.id} is paused"}
        # is song valid 5 digit integer?
        if type(song) is not int or not 10000 <= song <= 99999 or action not in ("ADD", "DELETE"):
            return {"ok": False, "message": "expected ADD or DELETE and a five-digit song"}
        # does student's preference match the action? like=add, dislike=delete
        if preference(self.id, song) != action:
            return {"ok": False, "message": f"student {self.id} cannot propose {action} {song} by preference"}
        op = [action, song]
        # is operation valid for the playlist?
        if not self.valid(op):
            return {"ok": False, "message": f"{action} {song} is invalid for student {self.id}'s playlist"}
        # is another local proposal in progress?
        if self.proposal is not None:
            return {"ok": False, "message": f"student {self.id} already has a proposal in progress"}
        self.begin(op)
        return {"ok": True, "message": f"student {self.id} started {action} {song} at slot {self.slot}"}

    # handles incoming TCP connections
    async def handle_socket(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        epoch = self.epoch
        try:
            async with asyncio.timeout(2):
                raw = await reader.readline() # reads one complete msg
            message = json.loads(raw) # turn back into Python dict
            if message.pop("token", None) != self.config["token"]: # check that msgs belong to current cluster config
                return
            if message["type"] == "CONTROL":
                self.record("RECV", "control", message)
                response = self.control(message)
                writer.write(encode(response))
                await writer.drain()
                self.record("SEND", "control", response)
                if message["command"] == "stop":
                    self.stopping.set()
            elif not self.paused and epoch == self.epoch and message["from"] in NODES:
                self.receive(message)
        except (OSError, TimeoutError, ValueError, KeyError, AttributeError, TypeError):
            pass
        finally:
            writer.close()

    # runs continuously in the background and periodically request synchronization
    # periodically checks whether node has an accepted operation that hasn't been decided yet
    async def maintenance(self) -> None:
        next_sync = monotonic() + random.uniform(0.1, 1)
        sync_interval = max(0.5, self.delay_max)
        while True:
            now = monotonic()
            if not self.paused:
                if now >= next_sync:
                    self.sync()
                    next_sync = now + random.uniform(sync_interval, 1.3 * sync_interval)
                # automatic recovery
                if self.accepted and self.proposal is None and now >= self.recover_at:
                    self.schedule_recovery()
                    self.begin(None) # node starts a proposal without requesting a new song
            await asyncio.sleep(0.1)

    # starts TCP server and keeps it running
    async def run(self) -> None:
        if self.accepted:
            self.schedule_recovery()
        server = await asyncio.start_server(self.handle_socket, "127.0.0.1", self.config["base_port"] + self.id - 1)
        async with server:
            maintenance = asyncio.create_task(self.maintenance())
            try:
                await self.stopping.wait()
            finally:
                maintenance.cancel()


def main(student: int) -> None:
    config = json.loads((RUNTIME / "cluster.json").read_text(encoding="utf-8"))
    with (RUNTIME / f"node_{student}.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with Path(f"messages_{student}.log").open("a", encoding="utf-8") as message_log:
            asyncio.run(Student(student, config, message_log).run())


if __name__ == "__main__":
    main(int(sys.argv[1]))
