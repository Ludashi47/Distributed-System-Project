import json
import struct

# Message type constants
MSG_HELLO = "HELLO"
MSG_DISCOVERY_REQUEST = "DISCOVERY_REQUEST"
MSG_DISCOVERY_RESPONSE = "DISCOVERY_RESPONSE"
# Related to Bully Algorithm
MSG_LEADER_ELECTION = "LEADER_ELECTION"
MSG_ELECTION_ACK = "ELECTION_ACK"
MSG_LEADER_ANNOUNCE = "LEADER_ANNOUNCE"
MSG_HEARTBEAT = "HEARTBEAT"
ELECTION = "election"
ELECTION_OK = "election_ok"
COORDINATOR = "coordinator"

# Assistance Functions.  Handle TCP sticky packet problem, ensure sent JSON messages do not stick together
def send_json(socket, message_dict):
    # Serialize dictionary to JSON and send with 4-byte length header
    json_bytes = json.dumps(message_dict).encode('utf-8')
    # !I indicates Network Order, Unsigned Int 4 bytes
    header = struct.pack('!I', len(json_bytes))
    socket.sendall(header + json_bytes)

def recv_json(socket):
    # Read the 4-byte length header
    header = socket.recv(4)
    if not header: return None
    msg_len = struct.unpack('!I', header)[0]

    # Read the JSON message based on the length
    data = b''
    while len(data) < msg_len:
        chunk = socket.recv(min(msg_len - len(data), 4096))
        if not chunk: break
        data += chunk

    if len(data) != msg_len:
        return None

    return json.loads(data.decode('utf-8')) 