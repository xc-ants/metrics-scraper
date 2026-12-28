#!/usr/bin/env python3
"""Read-only check. Uses the current kubectl context and never prints the token."""
import json,subprocess,base64,urllib.request,re,datetime as dt,collections
ctx=subprocess.check_output(['kubectl','config','current-context']).decode().strip()
print('context',ctx)
k=['kubectl','--context',ctx,'-n','kube-ops']
def get(kind,name):
 return json.loads(subprocess.check_output(k+['get',kind,name,'-o','json','--request-timeout=10s']))
for name in ['metrics-scraper','kubeagent']:
 c=get('deploy',name)['spec']['template']['spec']['containers'][0]
 print(c['image'],[(v['name'],v.get('value')) for v in c.get('env',[]) if v['name'] in ['AGENT_TUNNEL_STATS_ONLY','AGENT_METRICS_DISABLE']])
token=base64.b64decode(get('secret','metrics-scraper-access')['data']['token']).decode().strip()
proc=subprocess.Popen(k+['port-forward','--address','127.0.0.1','svc/metrics-scraper',':8000'],stdout=subprocess.PIPE,universal_newlines=True)
try:
 line=proc.stdout.readline()
 m=re.search(r':(\d+) ->',line)
 if not m:raise SystemExit('Port forward unavailable')
 def call(route,body=None):
  req=urllib.request.Request('http://127.0.0.1:'+m[1]+'/api/v2/'+route,data=json.dumps(body).encode() if body else None,headers={'Authorization':'Bearer '+token,'Content-Type':'application/json'})
  return json.load(urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req,timeout=20))
 d=call('diagnostics')
 print('pressure',d.get('pressure'),'storage',d.get('storage'))
 for key in ['aggregate','maintenance','resources/Pod/','metrics/Pod/']:
  v=d['jobs'].get(key,{})
  print(key,v.get('State'),v.get('DurationMS'),'ms',v.get('LastError',''))
 print('recent timeouts',collections.Counter(e['Job'].split('/')[0] for e in call('events') if e.get('Reason')=='deadline_exceeded'))
 r=call('resources?kind=Cluster')['items'][0]
 end=dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
 for minutes,step in [(15,60),(360,300)]:
  q=dict(id='cluster',resource=r,metrics=['pods.count'],start=(end-dt.timedelta(minutes=minutes)).isoformat(),end=end.isoformat(),stepSeconds=step,reducer='last')
  points=call('query/batch',{'queries':[q]})['results'][0]['series'][0]['points']
  print(minutes,'min coverage',sum(p.get('value') is not None and p['quality'] in ['ok','partial'] for p in points),'/',len(points))
finally:
 proc.terminate()
 proc.wait(timeout=5)
