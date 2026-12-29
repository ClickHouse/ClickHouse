import queue
import select
import socket
import sys
import threading

from bottle import HTTPResponse, request, route, run

# TCP proxy in front of Keeper. It can delay one request until after its connection to the server is lost.
# Arguments: port for the control requests, port of the proxy, Keeper host.
control_port = int(sys.argv[1])
proxy_port = int(sys.argv[2])
keeper_host = sys.argv[3]

# The proxy delays the next request that contains these bytes.
marker = None
release = threading.Event()
answers = queue.Queue()


# A request or an answer: 4 bytes with the length, then the body.
def read_message(source):
    length = source.recv(4, socket.MSG_WAITALL)
    return length + source.recv(int.from_bytes(length, "big"), socket.MSG_WAITALL)


def delay(message, keeper):
    release.wait()
    keeper.sendall(message)
    # A request and its answer have the same xid after the length. Keeper gives no answer if the old session has expired.
    answer = read_message(keeper)
    while answer and answer[4:8] != message[4:8]:
        answer = read_message(keeper)
    answers.put(bool(answer))


def forward(client):
    global marker
    with client, socket.create_connection((keeper_host, 2181)) as keeper:
        while True:
            for source in select.select([client, keeper], [], [])[0]:
                message = read_message(source)
                if not message:
                    return
                if source is client and marker and marker in message:
                    marker = None
                    client.close()
                    delay(message, keeper)
                    return
                (keeper if source is client else client).sendall(message)


def accept():
    with socket.create_server(("0.0.0.0", proxy_port)) as server:
        while True:
            client, _ = server.accept()
            threading.Thread(target=forward, args=(client,), daemon=True).start()


@route("/")
def ping():
    return "OK"


@route("/delay", method="POST")
def set_marker():
    global marker
    release.clear()
    marker = request.body.read()


# Sends the delayed request to Keeper and waits for the answer.
@route("/release", method="POST")
def send_delayed():
    release.set()
    try:
        answered = answers.get(timeout=30)
    except queue.Empty:
        return HTTPResponse(status=500, body="No request was delayed")
    return HTTPResponse(status=200 if answered else 500)


threading.Thread(target=accept, daemon=True).start()
run(host="0.0.0.0", port=control_port)
