import os, re, subprocess, time
from pathlib import Path
BIN=str(Path(__file__).resolve().parents[1] / 'target/release/localbro-reactor-experiment')
PORT=None
env=dict(os.environ, LOCALBRO_EXPERIMENTAL_QOS2_INBOUND='1')
broker=None
children=[]
def start():
 global broker, PORT
 broker=subprocess.Popen([BIN,'127.0.0.1:0','3'],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE,text=True)
 line=broker.stderr.readline().strip()
 match=re.search(r'on 127\.0\.0\.1:(\d+),',line)
 assert match,line
 PORT=match.group(1)

def stop():
 global broker
 if broker is not None and broker.poll() is None: broker.terminate(); broker.wait(timeout=5)

def cli(name,*args):
 return [name,'-h','127.0.0.1','-p',PORT,'-V','mqttv311',*map(str,args)]

def subscriber(topic,qos,count=1,persistent=None,wait=5):
 args=['-q',qos,'-t',topic,'-C',count,'-W',wait]
 if persistent: args += ['-c','-i',persistent]
 p=subprocess.Popen(cli('mosquitto_sub',*args),stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
 children.append(p); return p

def publish(topic,qos,*,message=None,stdin=None,retain=False,empty=False):
 args=['-q',qos,'-t',topic]
 if retain: args+=['-r']
 if empty: args+=['-n']
 elif stdin is not None: args+=['-l']
 else: args+=['-m',message]
 p=subprocess.run(cli('mosquitto_pub',*args),input=stdin,capture_output=True,text=True,timeout=30)
 assert p.returncode==0,(p.stdout,p.stderr)

def output(p,timeout=10):
 out,err=p.communicate(timeout=timeout)
 assert p.returncode==0,(p.returncode,out[:500],err)
 return out.splitlines()

try:
 start()
 subs=[subscriber('external/mixed',q) for q in (0,1,2)]
 time.sleep(.5)
 publish('external/mixed',2,message='mixed-qos')
 for q,p in zip((0,1,2),subs): assert output(p)==['mixed-qos'],q
 print('mixed subscribers q0/q1/q2: PASS',flush=True)
 publish('external/retained',2,message='retained-value',retain=True)
 p=subprocess.run(cli('mosquitto_sub','-q',2,'-t','external/retained','-C',1,'-W',3),capture_output=True,text=True,timeout=5)
 assert p.returncode==0 and p.stdout.strip()=='retained-value',(p.stdout,p.stderr)
 publish('external/retained',2,retain=True,empty=True)
 p=subprocess.run(cli('mosquitto_sub','-q',2,'-t','external/retained','-C',1,'-W',1),capture_output=True,text=True,timeout=5)
 assert p.stdout=='' and p.returncode!=0,(p.returncode,p.stdout,p.stderr)
 print('retained store and clear: PASS',flush=True)

 p=subscriber('external/offline',2,count=1,persistent='mosquitto-persistent')
 time.sleep(.5); p.kill();p.wait()
 publish('external/offline',2,message='offline-message')
 p=subscriber('external/offline',2,count=1,persistent='mosquitto-persistent')
 assert output(p)==['offline-message']
 print('kill/reconnect persistent subscriber: PASS',flush=True)

 for trial in range(1,4):
  count=10000
  expected=[f'{trial}-{i:06d}' for i in range(count)]
  sub=subscriber('external/sequence',2,count=count,wait=30)
  time.sleep(.5)
  publish('external/sequence',2,stdin='\n'.join(expected)+'\n')
  got=output(sub,timeout=35)
  assert got==expected,(trial,len(got),got[:3],got[-3:])
  print(f'sequence trial {trial}: {len(got)}/{count}, order and duplicates checked: PASS',flush=True)

 p=subscriber('external/restart',2,count=1,persistent='mosquitto-restart')
 time.sleep(.5); p.kill();p.wait()
 publish('external/restart',2,message='before-restart')
 stop(); start()
 p=subprocess.run(cli('mosquitto_sub','-q',2,'-t','external/restart','-C',1,'-W',1,'-c','-i','mosquitto-restart'),capture_output=True,text=True,timeout=5)
 assert p.stdout=='' and p.returncode!=0,(p.returncode,p.stdout,p.stderr)
 print('restart without persistence: old session is not restored: PASS',flush=True)
finally:
 for p in children:
  if p.poll() is None: p.kill();p.wait()
 stop()
