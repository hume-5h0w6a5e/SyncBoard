#!/usr/bin/env python3
"""
LAN Collaborative Whiteboard - SERVER   (CSE-3111)

Run:    python server.py --port 5000
Options: --host 0.0.0.0  --ping-interval 5  --ping-timeout 15

Only the standard library is used: socket + threading.
"""
import argparse
import re
import socket
import threading
import time

MAX_BUFFER = 4096      # longest allowed unfinished line (bytes)
JOIN_TIMEOUT = 10      # seconds a new connection has to send JOIN


# ======================================================================
# Logging (same format on every line: [HH:MM:SS] [SERVER] message)
# ======================================================================
_print_lock = threading.Lock()


def log(msg):
    with _print_lock:
        print(f"[{time.strftime('%H:%M:%S')}] [SERVER] {msg}", flush=True)


# ======================================================================
# Protocol validation
# ======================================================================
NAME_RE = re.compile(r"^[^|,\s\x00-\x1f]{1,20}$")
SID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,40}$")
COLOR_RE = re.compile(r"^#[0-9a-fA-F]{6}$|^[A-Za-z]{3,20}$")
INT_RE = re.compile(r"^-?[0-9]{1,6}$")
SHAPES = {"line", "rect", "circle"}


def _ints(values):
    return all(INT_RE.match(v) for v in values)


def _width_ok(w):
    return bool(INT_RE.match(w)) and 1 <= int(w) <= 100


def validate(parts):
    """parts = line.split('|'). True only if the command is well-formed."""
    cmd, n = parts[0], len(parts)
    if cmd == "JOIN":
        return n == 2 and bool(NAME_RE.match(parts[1]))
    if cmd == "DRAW":    # DRAW|sid|x1|y1|x2|y2|color|width
        return (n == 8 and bool(SID_RE.match(parts[1])) and _ints(parts[2:6])
                and bool(COLOR_RE.match(parts[6])) and _width_ok(parts[7]))
    if cmd == "SHAPE":   # SHAPE|sid|type|x1|y1|x2|y2|color|width
        return (n == 9 and bool(SID_RE.match(parts[1])) and parts[2] in SHAPES
                and _ints(parts[3:7]) and bool(COLOR_RE.match(parts[7]))
                and _width_ok(parts[8]))
    if cmd == "ERASE":   # ERASE|sid|x1|y1|x2|y2|width
        return (n == 7 and bool(SID_RE.match(parts[1]))
                and _ints(parts[2:6]) and _width_ok(parts[6]))
    if cmd == "UNDO":    # UNDO|sid
        return n == 2 and bool(SID_RE.match(parts[1]))
    if cmd in ("CLEAR", "LEAVE", "PONG"):
        return n == 1
    return False


# ======================================================================
# One connected client
# ======================================================================
class Client:
    def __init__(self, conn, addr):
        self.conn = conn
        self.ip, self.port = addr[0], addr[1]
        self.name = None            # set after a successful JOIN
        self.cid = None
        self.last_seen = time.time()
        self.send_lock = threading.Lock()   # many threads may send to this socket
        self.closed = False
        self.reason = "Connection closed"   # why we disconnected (for the log)
        self.logged_sid = None              # to avoid logging every segment

    def send(self, line):
        try:
            with self.send_lock:
                self.conn.sendall((line + "\n").encode("utf-8"))
            return True
        except OSError:
            return False

    def close(self):
        try:
            self.conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.conn.close()
        except OSError:
            pass


# ======================================================================
# Server
# ======================================================================
class Server:
    def __init__(self, host, port, ping_interval, ping_timeout):
        self.host, self.port = host, port
        self.ping_interval = ping_interval
        self.ping_timeout = ping_timeout
        self.lock = threading.RLock()   # protects clients + history
        self.clients = []               # joined clients only
        self.history = []               # list of (stroke_id, owner, relayed_line)
        self.next_id = 1

    # ---------------------------------------------------------- helpers
    def broadcast(self, line, exclude=None):
        """Send a line to every joined client except `exclude`. Returns count."""
        with self.lock:
            targets = [c for c in self.clients if c is not exclude]
            for c in targets:
                c.send(line)
        return len(targets)

    def broadcast_users(self):
        with self.lock:
            line = "USERS|" + ",".join(c.name for c in self.clients)
            self.broadcast(line)

    # ---------------------------------------------------------- accept loop
    def serve(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(16)
        log(f"Listening on {self.host}:{self.port}")
        log(f"Clients on the LAN should connect to {local_ip()}:{self.port}")
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()
        try:
            while True:
                conn, addr = srv.accept()
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                c = Client(conn, addr)
                log(f"Connection from {c.ip}:{c.port}")
                threading.Thread(target=self.client_thread, args=(c,),
                                 daemon=True).start()
        except KeyboardInterrupt:
            log("Shutting down")
        finally:
            srv.close()

    # ---------------------------------------------------------- per-client thread
    def client_thread(self, c):
        try:
            self.handle(c)
        except Exception as e:                      # never let one client kill the server
            log(f"Unexpected error with {c.name or c.ip}: {e!r}")
        finally:
            self.cleanup(c)

    def handle(self, c):
        buf = b""
        c.conn.settimeout(JOIN_TIMEOUT)             # must JOIN quickly
        while True:
            try:
                data = c.conn.recv(4096)
            except socket.timeout:
                if c.name is None:
                    log(f"{c.ip}:{c.port} sent no JOIN within {JOIN_TIMEOUT}s, closing")
                    return
                continue
            except OSError:
                return
            if not data:                            # peer closed the socket
                return
            buf += data
            while b"\n" in buf:                     # newline framing
                raw, buf = buf.split(b"\n", 1)
                line = raw.decode("utf-8", "replace").strip()
                if not line:
                    continue
                c.last_seen = time.time()
                if not self.process(c, line):
                    return
            if len(buf) > MAX_BUFFER:               # garbage without newline
                c.send("ERROR|line too long")
                log(f"{c.name or c.ip}: line too long, closing")
                return

    # ---------------------------------------------------------- command handling
    def process(self, c, line):
        """Handle one line. Return False if this client should be disconnected."""
        parts = line.split("|")
        cmd = parts[0]

        if c.name is None:                          # not joined yet
            if cmd != "JOIN":
                c.send("ERROR|send JOIN first")
                return False
            return self.do_join(c, parts)

        if cmd == "PONG":
            return True                             # last_seen already updated
        if cmd == "LEAVE":
            c.reason = "LEAVE"
            return False
        if cmd == "JOIN":
            c.send("ERROR|already joined")
            return True
        if not validate(parts):
            log(f"Malformed message from {c.name}: {line[:60]!r} (rejected)")
            c.send("ERROR|malformed or unknown command")
            return True

        if cmd in ("DRAW", "SHAPE", "ERASE"):
            self.do_draw(c, parts)
        elif cmd == "UNDO":
            self.do_undo(c, parts[1])
        elif cmd == "CLEAR":
            self.do_clear(c)
        return True

    def do_join(self, c, parts):
        if not validate(parts):
            c.send("ERROR|invalid username")
            log(f"{c.ip}: JOIN rejected (invalid username)")
            return False
        name = parts[1]
        with self.lock:
            if any(o.name.lower() == name.lower() for o in self.clients):
                c.send("ERROR|username already taken")
                log(f"{c.ip}: JOIN rejected (duplicate username {name})")
                return False
            c.name = name
            c.cid = self.next_id
            self.next_id += 1
            c.last_seen = time.time()
            c.conn.settimeout(None)                 # joined: blocking recv from now on
            self.clients.append(c)
            # Sync happens while holding the lock, so no draw command can be
            # missed or duplicated between the snapshot and the live stream.
            snapshot = [line for (_, _, line) in self.history]
            c.send(f"WELCOME|{c.cid}")
            c.send(f"SYNC_START|{len(snapshot)}")
            for line in snapshot:
                c.send(line)
            c.send("SYNC_END")
            users = len(self.clients)
        log(f"{name} joined from {c.ip}:{c.port} (users: {users})")
        log(f"Sent SYNC ({len(snapshot)} commands) to {name}")
        self.broadcast_users()
        return True

    def do_draw(self, c, parts):
        # DRAW|sid|...  ->  DRAW|username|sid|...   (sender name inserted)
        sid = parts[1]
        out = "|".join([parts[0], c.name] + parts[1:])
        with self.lock:
            self.history.append((sid, c.name, out))
            n = self.broadcast(out, exclude=c)
        if sid != c.logged_sid:                     # log once per stroke, not per segment
            c.logged_sid = sid
            log(f"{parts[0]} from {c.name} broadcast to {n} clients")

    def do_undo(self, c, sid):
        with self.lock:
            before = len(self.history)
            # a user can only undo their OWN strokes
            self.history = [h for h in self.history
                            if not (h[0] == sid and h[1] == c.name)]
            removed = before - len(self.history)
            n = self.broadcast(f"UNDO|{c.name}|{sid}", exclude=c) if removed else 0
        if removed:
            log(f"UNDO {sid} from {c.name} ({removed} commands removed, "
                f"broadcast to {n} clients)")
        else:
            c.send("ERROR|nothing to undo for that stroke id")
            log(f"UNDO {sid} from {c.name}: no matching stroke")

    def do_clear(self, c):
        with self.lock:
            self.history.clear()
            n = self.broadcast(f"CLEAR|{c.name}", exclude=c)
        log(f"CLEAR from {c.name} broadcast to {n} clients")

    # ---------------------------------------------------------- heartbeat
    def heartbeat_loop(self):
        while True:
            time.sleep(self.ping_interval)
            now = time.time()
            with self.lock:
                current = list(self.clients)
            for c in current:
                if now - c.last_seen > self.ping_timeout:
                    c.reason = "PING timeout"
                    c.close()      # recv() in its thread fails -> cleanup() runs
                else:
                    c.send("PING")

    # ---------------------------------------------------------- cleanup
    def cleanup(self, c):
        with self.lock:
            if c.closed:
                return
            c.closed = True
            was_joined = c in self.clients
            if was_joined:
                self.clients.remove(c)
            users = len(self.clients)
        c.close()
        if was_joined:
            log(f"{c.reason}: {c.name} disconnected (users: {users})")
            self.broadcast_users()


def local_ip():
    """Best-effort LAN IP of this machine (no packet is actually sent)."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("10.255.255.255", 1))
        return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        s.close()


def main():
    ap = argparse.ArgumentParser(description="LAN Collaborative Whiteboard server")
    ap.add_argument("--host", default="0.0.0.0", help="bind address (default 0.0.0.0)")
    ap.add_argument("--port", type=int, default=5000, help="TCP port (default 5000)")
    ap.add_argument("--ping-interval", type=float, default=5.0)
    ap.add_argument("--ping-timeout", type=float, default=15.0)
    a = ap.parse_args()
    Server(a.host, a.port, a.ping_interval, a.ping_timeout).serve()


if __name__ == "__main__":
    main()
