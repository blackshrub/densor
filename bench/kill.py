"""kill.py count PORT PIPE PID: 24 connections count up keys of their own until this program kills the server. Prints what
each of them was told last. kill.py look PORT FILE: prints how many changes were answered, how many of them the server does
not have any more, and how many connections that concerns."""
import os
import signal
import socket
import sys
import threading
import time

what, port = sys.argv[1], int(sys.argv[2])


def connect():
    return socket.create_connection(("127.0.0.1", port), 30)


def count(me, pipe, told):
    key = b"count:%02d" % me
    request = b"*2\r\n$4\r\nINCR\r\n$%d\r\n%s\r\n" % (len(key), key) * pipe
    try:
        with connect() as s:
            replies = s.makefile("rb")
            while True:
                s.sendall(request)
                for _ in range(pipe):
                    line = replies.readline()
                    if line[:1] != b":" or line[-1:] != b"\n":
                        return
                    told[me] = int(line[1:])
    except OSError:
        pass


def look(key):
    """The number under a key, once the server has loaded its data."""
    until, head = time.time() + 60, b""
    while True:
        try:
            with connect() as s:
                s.sendall(b"*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n" % (len(key), key))
                replies = s.makefile("rb")
                head = replies.readline()
                if head[:1] == b"$":
                    return 0 if head[1:2] == b"-" else int(replies.readline())
        except OSError:
            pass
        if time.time() > until:
            sys.exit(f"no number after 60 seconds, the last reply: {head}")
        time.sleep(0.1)


if what == "count":
    told = [0] * 24
    threads = [threading.Thread(target=count, args=(i, int(sys.argv[3]), told)) for i in range(len(told))]
    for t in threads:
        t.start()
    time.sleep(3)
    os.kill(int(sys.argv[4]), signal.SIGKILL)
    for t in threads:
        t.join()
    print(*told)
else:
    told = [int(x) for x in open(sys.argv[3]).read().split()]
    gone = [max(n - look(b"count:%02d" % i), 0) for i, n in enumerate(told)]
    print(sum(told), sum(gone), sum(g > 0 for g in gone), sep="\t")
