"""Isolated MQTT 3.1.1 Will storm. Run from experiments/reactor."""
import os, re, resource, socket, subprocess, time, struct, threading
from pathlib import Path
from stress_fanout import connect, probe, check_memory, rss, report, expect, packet, field

def topic(i):
    return f'w/{i%10}/{i:05}'.encode()

def drain(s, ids, qos, retained):
    stream = s.makefile('rb')
    pending = set(ids)
    pids = set()
    try:
        while pending:
            header = stream.read(2)
            assert header == bytes([48+qos*2+retained,18+2*bool(qos)]), header
            data = stream.read(header[1])
            i = int.from_bytes(data[-7:], 'big')
            assert data[:11] == field(topic(i))
            pending.remove(i)
            if qos:
                pid = data[11:13]
                assert pid != bytes(2) and pid not in pids
                pids.add(pid)
        if qos:
            s.sendall(b''.join(packet(64 if qos == 1 else 80, pid) for pid in pids))
        if qos == 2:
            for _ in range(len(pids)):
                frame = stream.read(4)
                assert frame[:2] == b'\x62\x02'
                pids.remove(frame[2:])
                s.sendall(packet(112, frame[2:]))
        s.sendall(b'\xc0\0')
        assert stream.read(2) == b'\xd0\0'
    finally:
        stream.close()

def run(n, q, keep, workers):
    assert resource.getrlimit(resource.RLIMIT_NOFILE)[0] > n+64
    with socket.socket() as tmp:
        tmp.bind(('127.0.0.1',0))
        addr=tmp.getsockname()
    path=Path(f'profiles/will-storm/{n}-{q}-{keep}-{workers}.log')
    peers=[]
    with path.open('w') as log:
        broker=subprocess.Popen(['target/release/localbro-reactor-experiment',f'{addr[0]}:{addr[1]}',str(workers)],
            stderr=log,env=dict(os.environ, LOCALBRO_EXPERIMENTAL_QOS2_INBOUND='1'))
        try:
            time.sleep(.15)
            assert broker.poll() is None
            with connect(addr,'live',b'w/#') as sub:
                for i in range(n):
                    if i%500 == 0:
                        check_memory(broker)
                    c=socket.create_connection(addr,10)
                    peers.append(c)
                    c.setsockopt(socket.SOL_SOCKET,socket.SO_LINGER,struct.pack('ii',1,0))
                    body=b'\0\4MQTT\4'+bytes([6+8*q+32*keep,0,0])+field(str(i).encode())
                    c.sendall(packet(16,body+field(topic(i))+field(i.to_bytes(7,'big'))))
                    if (i+1)%256==0 or i+1==n:
                        for peer in peers[i//256*256:]:
                            expect(peer,b'\x20\2\0\0')
                before=rss(broker)
                start=time.monotonic()
                gate=threading.Barrier(9)
                def close_all(part):
                    gate.wait()
                    for c in part:
                        c.close()
                threads=[threading.Thread(target=close_all,args=(peers[k::8],)) for k in range(8)]
                for t in threads:
                    t.start()
                gate.wait()
                latency=probe(addr)
                for t in threads:
                    t.join()
                drain(sub,range(n),q,0)
                elapsed=time.monotonic()-start
            if keep:
                for k in range(10):
                    with connect(addr,f'late{k}',f'w/{k}/+'.encode()) as late:
                        drain(late,range(k,n,10),q,1)
            else:
                with connect(addr,'late',b'w/#') as late:
                    drain(late,[],q,1)
            recovered=probe(addr)
            high=int(Path(f'/proc/{broker.pid}/status').read_text().split('VmHWM:')[1].split()[0])
        finally:
            for c in peers:
                c.close()
            broker.terminate()
            broker.wait(timeout=15)
    stats={k:int(v) for k,v in re.findall(r'(\w+)=(\d+)',path.read_text())}
    assert stats['deferred']==stats['requeued'] and not stats['channel_drops'],stats
    report(n=n,q=q,retained=keep,workers=workers,seconds=round(elapsed,3),probe_ms=latency,
           recovered_ms=recovered,peak_kib=high,ready_kib=before,deferred=stats['deferred'],
           requeued=stats['requeued'],drops=stats['channel_drops'])

if __name__=='__main__':
    Path('profiles/will-storm').mkdir(parents=True,exist_ok=True)
    for n in (1000,5000,10000):
        for q in range(3):
            for keep in (0,1):
                run(n,q,keep,8)
    for q in range(3):
        run(1000,q,1,1)
