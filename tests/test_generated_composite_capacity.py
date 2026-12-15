"""Full generated module + real Uvicorn/child HTTP/PHP; SQL uses isolated fixtures."""
import asyncio,contextlib,hashlib,importlib.util,json,os,pathlib,runpy,socket,subprocess,sys,tempfile,threading,unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock,Mock,patch
from urllib.request import urlopen
import test_capacity_lifecycle as contracts
ROOT=pathlib.Path(__file__).resolve().parents[1]

def serve(source,directory,node):
 import http.server,uvicorn,httpx,common,cache_helper,dotenv,service_init
 os.environ['NO_PROXY']='127.0.0.1,127.0.0.2,localhost'
 directory=pathlib.Path(directory);legacy=directory/'legacy';legacy.mkdir(exist_ok=True)
 c=contracts.common(directory);c.service_capacity_legacy_path=lambda model:str(legacy/('brain_python_service_%d.json'%model))
 c.service_admission_inodes=lambda model,limit,**kw:c._actual_service_admission_inodes(model,limit,directory=directory,legacy_directory=legacy,create=kw.get('create',False))
 class Child(http.server.BaseHTTPRequestHandler):
  def do_GET(self):
   mid=86 if self.path.startswith('/86/')else 95
   payload=['x']if mid==86 else ['y']
   if '/values' in self.path:payload={'x':2.0}if mid==86 else{'y':4.0}
   body=json.dumps({'status':'ok','payLoad':payload}).encode();self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
  def log_message(self,*args):pass
 child=http.server.ThreadingHTTPServer(('127.0.0.1',0),Child);threading.Thread(target=child.serve_forever,daemon=True).start()
 urls=[(mid,'http://127.0.0.1:%d/%d'%(child.server_port,mid))for mid in [86,95]]
 class Engine:
  def __init__(self,id):self.id=id;self.url=SimpleNamespace(host='127.0.0.2');self.dispose=AsyncMock()
  @contextlib.asynccontextmanager
  async def connect(self):yield self
  async def execute(self,query,params=None):
   sql=str(query);assert sql.startswith(('SELECT ','DESCRIBE ')),sql
   rows=[]
   if 'id, url'in sql:rows=urls
   elif 'DESCRIBE'in sql:rows=[('type',)]
   elif 'id, static'in sql:rows=[(86,True),(95,True)]
   elif 'SELECT version'in sql:rows=[(1,)]
   return SimpleNamespace(scalar_one=lambda:self.id,fetchall=lambda:rows,fetchone=lambda:rows[0]if rows else None)
 engines=[Engine(node),Engine(1),Engine(1),Engine(1)]
 async def cached(**kw):return {'status':'ok','payLoad':await kw['compute_fn']()}
 original_run=uvicorn.run
 def run(app,**kw):
  assert kw['workers']==1
  server=uvicorn.Server(uvicorn.Config(app,host='127.0.0.2'if node==1 else'127.0.0.1',port=kw['port'],workers=1,log_level='critical',access_log=False))
  def stop():sys.stdin.readline();server.should_exit=True
  threading.Thread(target=stop,daemon=True).start();server.run()
 def schedule(*args,**kw):
  task=c.schedule_service_capacity(*args,**kw)
  def ready(done):
   if not done.cancelled()and done.exception()is None:
    print(json.dumps({'pid':os.getpid(),'path':done.result()}),flush=True)
  task.add_done_callback(ready);return task
 changes={name:getattr(c,name)for name in ['stop_service_capacity','service_capacity_ready','service_capacity_identity']};changes['schedule_service_capacity']=schedule
 with patch.multiple(common,**changes),patch.object(common,'build_engines',return_value=tuple(engines[:3])),patch.object(common,'build_cache_engine',return_value=engines[3]),patch.object(common,'resolve_workers',new=AsyncMock(return_value=1 if node==1 else 10)),patch.object(common,'log',new=Mock()),patch.object(common,'send_error_trace',new=Mock()),patch.object(cache_helper,'ensure_cache_table',new=AsyncMock()),patch.object(cache_helper,'cached_values',new=cached),patch.object(dotenv,'load_dotenv',new=Mock()),patch.object(service_init,'ROOT',directory/'init'),patch.object(uvicorn,'run',new=run):
  sys.path.insert(0,str(pathlib.Path(source).parent))
  # Block every non-local connection and every DB connection in this fixture.
  def audit(event,args):
   if event=='socket.connect':
    addr=args[1]
    if isinstance(addr,tuple)and(addr[0]not in ['127.0.0.1','127.0.0.2','::1']or addr[1]==3306):raise AssertionError('production transport forbidden')
  sys.addaudithook(audit)
  runpy.run_path(source,run_name='__main__')
 child.shutdown();child.server_close()
 for engine in engines:assert engine.dispose.await_count>=1

if len(sys.argv)>1 and sys.argv[1]=='--generated-worker':
 serve(sys.argv[2],sys.argv[3],int(sys.argv[4]));sys.exit(0)

class GeneratedCapacityTests(unittest.TestCase):
 setUp=contracts.CapacityLifecycleTests.setUp
 php=contracts.CapacityLifecycleTests.php
 def test_generated_module_two_roles_without_source_edits(self):
  server=pathlib.Path(os.environ['BRAIN_SERVER_TEST_ROOT']);base=self.lab;processes=[];snapshots=[];probe=self.probe.read_text()
  with socket.socket()as reserve:
   reserve.bind(('127.0.0.1',0));port=reserve.getsockname()[1]
  try:
   for node in [1,2]:
    own=base/('node%d'%node);own.mkdir();folder=base/('source%d'%node)/'9104';folder.parent.mkdir()
    subprocess.check_call([sys.executable,str(server/'centos/complex_service_template.py'),'--template',str(ROOT/'Complex_service/server.py'),'--id','9104','--a','86','--b','95','--port',str(port),'--backend-a','microservice','--backend-b','microservice','--output',str(folder)])
    digest=hashlib.sha256((folder/'server.py').read_bytes()).hexdigest();snapshots.append((folder,digest))
    p=subprocess.Popen([sys.executable,__file__,'--generated-worker',str(folder/'server.py'),str(own),str(node)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True);processes.append((p,own))
    import select
    self.assertTrue(select.select([p.stdout],[],[],15)[0]);line=p.stdout.readline()
    if not line:self.fail('generated startup failed: '+p.stderr.read())
    info=json.loads(line);ip='127.0.0.2'if node==1 else'127.0.0.1'
    # urllib must not route loopback aliases through an environment proxy.
    from urllib.request import build_opener,ProxyHandler
    request=build_opener(ProxyHandler({})).open
    meta=json.load(request('http://%s:%d/'%(ip,port),timeout=5))['metadata']
    self.assertEqual(meta['service_id'],9104);self.assertEqual(meta['pid'],info['pid']);self.assertTrue(meta['capacity_ready']);self.assertEqual(meta['model_compute_concurrency'],1 if node==1 else 10)
    self.assertFalse(pathlib.Path('/proc/%d/task/%d/children'%(info['pid'],info['pid'])).read_text().strip())
    self.lab=own;self.probe=own/'probe.php';self.probe.write_text(probe.replace(str(base),str(own)));self.env={**self.env,'BRAIN_FIXTURE_LOCKS':str(own)}
    self.assertEqual(self.php(model=9104,port=port),'admitted')
    weights=json.load(request('http://%s:%d/weights'%(ip,port),timeout=5));self.assertEqual(weights['payLoad'],['86_x','95_y'])
    from urllib.parse import urlencode
    params=json.dumps({'86':{'k':0.5},'95':{'k':0.5}})
    value=json.load(request('http://%s:%d/values?'%(ip,port)+urlencode({'pair':4,'day':0,'date':'2025-01-15 10:00:00','params':params}),timeout=5));self.assertEqual(value['payLoad'],{'86_x':1.0,'95_y':2.0})
    self.assertEqual(hashlib.sha256((folder/'server.py').read_bytes()).hexdigest(),digest)
   self.assertEqual(snapshots[0][1],snapshots[1][1])
  finally:
   for p,own in reversed(processes):
    if p.poll()is None:p.communicate('\n',timeout=10)
    self.assertEqual(p.returncode,0)
    self.assertFalse((own/'brain_python_service_9104.json').exists())
   self.lab=base
 def test_generated_worker_override_rejected_before_publication(self):
  server=pathlib.Path(os.environ['BRAIN_SERVER_TEST_ROOT'])
  with tempfile.TemporaryDirectory()as d:
   folder=pathlib.Path(d)/'9104'
   subprocess.check_call([sys.executable,str(server/'centos/complex_service_template.py'),'--template',str(ROOT/'Complex_service/server.py'),'--id','9104','--a','86','--b','95','--port',str(self.port),'--backend-a','microservice','--backend-b','microservice','--output',str(folder)])
   for setting in ['WORKERS','WEB_CONCURRENCY']:
    with self.subTest(setting=setting):
     own=pathlib.Path(d)/setting;own.mkdir()
     env={**os.environ,'WORKERS':'0','WEB_CONCURRENCY':'0',setting:'2'}
     p=subprocess.run([sys.executable,__file__,'--generated-worker',str(folder/'server.py'),str(own),'2'],capture_output=True,text=True,env=env,timeout=10)
     self.assertNotEqual(p.returncode,0);self.assertIn('COMPOSITE_SERVICE_SINGLE_PROCESS_REQUIRED',p.stderr)
     self.assertFalse((own/'brain_python_service_9104.json').exists())

if __name__=='__main__':unittest.main(verbosity=2)
