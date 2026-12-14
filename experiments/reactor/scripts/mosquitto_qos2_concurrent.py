import os, re, subprocess, threading, time
from pathlib import Path
BIN=str(Path(__file__).resolve().parents[1] / 'target/release/localbro-reactor-experiment')
env=dict(os.environ,LOCALBRO_EXPERIMENTAL_QOS2_INBOUND='1')
broker=subprocess.Popen([BIN,'127.0.0.1:0','4'],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE,text=True)
subs=[]
try:
 line=broker.stderr.readline()
 match=re.search(r'on 127\.0\.0\.1:(\d+),',line)
 assert match,line
 PORT=match.group(1)
 for qos in (0,1,2):
  subs.append(subprocess.Popen(['mosquitto_sub','-h','127.0.0.1','-p',PORT,'-V','mqttv311','-q',str(qos),'-t','parallel/sequence','-C','3000','-W','30'],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True))
 time.sleep(.5)
 outputs=[None]*3
 threads=[threading.Thread(target=lambda n,p: outputs.__setitem__(n,p.communicate(timeout=30)),args=(n,p)) for n,p in enumerate(subs)]
 for t in threads: t.start()
 errors=[]
 def producer(n):
  data=''.join(f'{n}-{i:05d}\n' for i in range(1000))
  p=subprocess.run(['mosquitto_pub','-h','127.0.0.1','-p',PORT,'-V','mqttv311','-q','2','-t','parallel/sequence','-l'],input=data,capture_output=True,text=True,timeout=30)
  if p.returncode: errors.append((n,p.stderr))
 ps=[threading.Thread(target=producer,args=(n,)) for n in range(3)]
 for t in ps: t.start()
 for t in ps: t.join()
 for t in threads: t.join()
 assert not errors,errors
 expected={f'{n}-{i:05d}' for n in range(3) for i in range(1000)}
 for qos,p,result in zip((0,1,2),subs,outputs):
  assert p.returncode==0,(qos,p.returncode,result)
  lines=result[0].splitlines(); assert len(lines)==3000 and set(lines)==expected,(qos,len(lines),len(set(lines)))
  for n in range(3): assert [v for v in lines if v.startswith(f'{n}-')] == [f'{n}-{i:05d}' for i in range(1000)],qos
  print(f'parallel 3 publishers, subscriber qos {qos}: 3000/3000, no duplicates, per-publisher order intact',flush=True)
finally:
 for p in subs:
  if p.poll() is None: p.kill();p.wait()
 broker.terminate();broker.wait(timeout=5)
