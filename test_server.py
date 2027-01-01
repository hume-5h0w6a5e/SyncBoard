#!/usr/bin/env python3
"""
Automated test for server.py (no GUI needed).

1) Start the server with a short heartbeat so the test is quick:
       python server.py --port 5000 --ping-interval 1 --ping-timeout 3
2) In another terminal:
       python test_server.py 127.0.0.1 5000
"""
import queue
import socket
import sys
import threading
import time

HOST = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 5000
results = []


def check(label, cond):
    results.append(cond)
    print(("PASS  " if cond else "FAIL  ") + label)


class TC:
    """Test client. A background thread reads the socket; it answers PING with
    PONG automatically unless auto_pong=False (used to simulate a dead client)."""

    def __init__(self, auto_pong=True):
        self.s = socket.create_connection((HOST, PORT), timeout=3)
        self.s.settimeout(None)
        self.q = queue.Queue()
        self.auto_pong = auto_pong
        self.send_lock = threading.Lock()
        threading.Thread(target=self._reader, daemon=True).start()

    def _reader(self):
        buf = b""
        while True:
            try:
                d = self.s.recv(4096)
            except OSError:
                d = b""
            if not d:
                self.q.put("<closed>")
                return
            buf += d
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                line = line.decode()
                if line == "PING" and self.auto_pong:
                    self.send("PONG")
                    continue
                self.q.put(line)

    def send(self, line):
        with self.send_lock:
            self.s.sendall((line + "\n").encode())

    def readline(self, timeout=1.5):
        try:
            return self.q.get(timeout=timeout)
        except queue.Empty:
            return None

    def drain(self, timeout=0.6):
        out = []
        while True:
            l = self.readline(timeout)
            if l is None:
                return out
            out.append(l)
            if l == "<closed>":
                return out

    def join(self, name):
        self.send(f"JOIN|{name}")
        return self.drain()


# ---- 1. join + sync of an empty board
A = TC()
r = A.join("Rafi")
check("JOIN gets WELCOME", any(l.startswith("WELCOME|") for l in r))
check("empty SYNC_START|0 ... SYNC_END", "SYNC_START|0" in r and "SYNC_END" in r)
check("USERS|Rafi sent", "USERS|Rafi" in r)

B = TC()
r = B.join("Tania")
check("second user joins", any(l.startswith("WELCOME|") for l in r))
check("first user gets updated USERS list", "USERS|Rafi,Tania" in A.drain())

# ---- 2. draw is relayed (with name), not echoed to sender
A.send("DRAW|r-1|10|20|30|40|#ff0000|3")
check("DRAW relayed with sender name",
      "DRAW|Rafi|r-1|10|20|30|40|#ff0000|3" in B.drain())
check("sender does not get its own DRAW echoed",
      not any(l.startswith("DRAW|") for l in A.drain()))
A.send("SHAPE|r-2|rect|1|2|50|60|blue|2")
check("SHAPE relayed", "SHAPE|Rafi|r-2|rect|1|2|50|60|blue|2" in B.drain())
B.send("ERASE|t-1|5|5|9|9|10")
check("ERASE relayed", "ERASE|Tania|t-1|5|5|9|9|10" in A.drain())

# ---- 3. late join gets the full history
C = TC()
r = C.join("Sonia")
check("late joiner: SYNC_START|3", "SYNC_START|3" in r)
check("late joiner receives history lines",
      "DRAW|Rafi|r-1|10|20|30|40|#ff0000|3" in r and "ERASE|Tania|t-1|5|5|9|9|10" in r)
A.drain(); B.drain()

# ---- 4. validation / errors
D = TC()
check("duplicate username (case-insensitive) rejected",
      any(l.startswith("ERROR|") for l in D.join("rafi")))
E = TC()
E.send("DRAW|r-9|1|2|3|4|red|2")
check("command before JOIN rejected", any(l.startswith("ERROR|") for l in E.drain()))

B.send("DRAW|abc")
B.send("HELLO|world")
B.send("DRAW|t-2|x|y|3|4|red|2")
errs = [l for l in B.drain() if l.startswith("ERROR|")]
check("3 malformed messages -> 3 ERRORs, no crash", len(errs) == 3)
B.send("DRAW|t-3|1|1|2|2|green|2")
check("server still works after malformed input",
      "DRAW|Tania|t-3|1|1|2|2|green|2" in A.drain())

# ---- 5. TCP framing: two messages in one packet, one message in two packets
A.s.sendall(b"DRAW|r-4|1|1|2|2|red|1\nDRAW|r-5|3|3|4|4|red|1\n")
got = B.drain()
check("two messages in one TCP packet both parsed",
      "DRAW|Rafi|r-4|1|1|2|2|red|1" in got and "DRAW|Rafi|r-5|3|3|4|4|red|1" in got)
S = TC(auto_pong=False)      # no background PONG that could land mid-message
S.join("Splitter")
B.drain()
S.s.sendall(b"DRAW|s-1|7|7|8")
time.sleep(0.3)
S.s.sendall(b"|8|red|1\n")
check("one message split across packets is reassembled",
      "DRAW|Splitter|s-1|7|7|8|8|red|1" in B.drain())
S.send("LEAVE")
C.drain()

# ---- 6. undo / clear
A.send("UNDO|r-1")
check("UNDO relayed", "UNDO|Rafi|r-1" in B.drain())
B.send("UNDO|r-2")      # r-2 belongs to Rafi, Tania must not be able to remove it
check("cannot undo another user's stroke",
      any(l.startswith("ERROR|") for l in B.drain()))
A.drain()
F = TC()
check("history updated after UNDO (late join)",
      not any("r-1" in l for l in F.join("Late1")))
A.send("CLEAR")
check("CLEAR relayed", "CLEAR|Rafi" in B.drain())
G = TC()
check("history empty after CLEAR", "SYNC_START|0" in G.join("Late2"))

# ---- 7. heartbeat: PING arrives; silent client is dropped; PONG keeps alive
for t in (A, B, C, F, G):
    t.drain(0.1)
H = TC(auto_pong=False)
H.join("Silent")
t0 = time.time()
got_ping, closed = False, False
while time.time() - t0 < 8:
    l = H.readline(1.0)
    if l == "PING":
        got_ping = True            # deliberately never answer
    if l == "<closed>":
        closed = True
        break
check("server sends PING", got_ping)
check("silent client disconnected by PING timeout", closed)
users_lines = [l for l in A.drain(1.0) if l.startswith("USERS|")]
check("others get a USERS update without the dead client",
      bool(users_lines) and "Silent" not in users_lines[-1])

I = TC()
I.join("Alive")
t0 = time.time()
alive = True
while time.time() - t0 < 6:
    l = I.readline(1.0)
    if l == "PING":
        I.send("PONG")
    if l == "<closed>":
        alive = False
        break
check("client answering PONG stays connected", alive)

# ---- 8. graceful leave
I.send("LEAVE")
time.sleep(0.5)
last = [l for l in A.drain(1.0) if l.startswith("USERS|")]
check("LEAVE removes the user", bool(last) and "Alive" not in last[-1])

print(f"\n{sum(results)}/{len(results)} checks passed")
sys.exit(0 if all(results) else 1)
