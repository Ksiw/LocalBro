import time
from stress_fanout import connect, packet, field, exact

def publish(addr, qos, duration):
    pending = {}
    sent = acked = retries = breaks = 0
    end = time.monotonic()+duration
    def frame(pid):
        return packet(48+2*qos, field(b'a/f')+pid+pending[pid])
    while time.monotonic()<end:
        try:
            with connect(addr, 'retry-publisher') as sock:
                sock.settimeout(3)
                retries += len(pending)
                # Clean session: replay outstanding application IDs as fresh PUBLISH.
                sock.sendall(b''.join(frame(pid) for pid in pending))
                while (time.monotonic()<end or pending) and time.monotonic()<end+3:
                    out = bytearray()
                    while len(pending)<64 and time.monotonic()<end:
                        sent += 1
                        pid = ((sent-1)%65535+1).to_bytes(2,'big')
                        assert pid not in pending
                        pending[pid] = sent.to_bytes(7,'big')
                        out.extend(frame(pid))
                    if not pending:
                        break
                    sock.sendall(out)
                    data = exact(sock, 4*len(pending))
                    for i,pid in enumerate(pending):
                        assert data[i*4:i*4+4] == packet(64 if qos==1 else 80,pid)
                    if qos==2:
                        sock.sendall(b''.join(packet(98,pid) for pid in pending))
                        assert exact(sock,4*len(pending))==b''.join(packet(112,pid) for pid in pending)
                    acked += len(pending)
                    pending.clear()
        except (OSError,EOFError):
            breaks += 1
            time.sleep(.02)
    return dict(pub_msgs=sent,pub_acks=acked,replayed=retries,disconnects=breaks,pending=len(pending))

if __name__ == '__main__':
    import sys, json
    _, host, port, qos, seconds = sys.argv
    print(json.dumps(publish((host,int(port)),int(qos),int(seconds))))
