"""Linux cross-repository capacity contract, real flock/PID/HTTP fixture processes.

BRAIN_SERVER_TEST_ROOT must name the tested Server checkout. No production
transport, database, model fitting or data directories are used. The 200-case
matrix tests service admission contracts, not 200 full model/database startups.
"""
import ast
import asyncio
import concurrent.futures
import contextlib
import fcntl
import hashlib
import importlib.util
import json
import logging
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
MODELS = (28,31,33,34,35,42,44,46,47,49,50,53,56,58,60,62,63,66,68,69,70,72,73,74,75,76,77,78,79,80,81,82,83,85,86,87,89,91,92,93,94,95,96,97,98,99,100,101,102,103)


class FixtureOS:
    def __getattr__(self,name):
        return (lambda key,default=None: 'prod' if key=='MODE' else os.getenv(key,default)) if name=='getenv' else getattr(os,name)


def common(directory):
    source = (ROOT/'shared/common.py').read_text(encoding='utf-8')
    source = source.replace("'/var/lib/brain-model-lifecycle'", repr(str(directory))).replace("'/tmp'",repr(str(directory)))
    tree = ast.parse(source)
    module = types.ModuleType('capacity_actual_common')
    module.__dict__.update(os=FixtureOS(), json=json, hashlib=hashlib, Path=Path, asyncio=asyncio, logging=logging)
    names = {'service_capacity_legacy_path','publish_service_capacity_alias','publish_service_capacity_payload','service_admission_inodes','service_capacity_path','service_capacity_identity','write_service_capacity','remove_service_capacity',
             'service_port_listening','schedule_service_capacity','stop_service_capacity','service_capacity_ready'}
    exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef)) and n.name in names],type_ignores=[]),str(ROOT/'shared/common.py'),'exec'),module.__dict__)
    # Remap both admission pathname prefixes into this isolated fixture.
    # Distinct-inode and mount-namespace tests retain the unwrapped function.
    module._actual_service_admission_inodes=module.service_admission_inodes
    def aliases(model,limit,*,directory=None,legacy_directory=None,create=False):
        root=str(directory) if directory is not None else str(Path(module.service_capacity_path(model)).parent)
        return module._actual_service_admission_inodes(model,limit,directory=root,legacy_directory=root,create=create)
    module.service_admission_inodes=aliases
    return module


def maintenance(module):
    # Only the existing helpers are imported; no service/bootstrap side effects.
    with patch.dict(sys.modules, common=module):
        spec=importlib.util.spec_from_file_location('capacity_actual_maintenance',ROOT/'shared/service_maintenance.py')
        result=importlib.util.module_from_spec(spec);spec.loader.exec_module(result)
    return result


def worker(directory, model, port=0):
    from fastapi import FastAPI
    import uvicorn
    c=common(Path(directory))
    if not port:
        with socket.socket() as reserve:
            reserve.bind(('127.0.0.1',0));port=reserve.getsockname()[1]
    kwargs={} if model in (28,31,33,34) else {'values_request_timeout':120 if model==80 else 900 if model==102 else 300}
    task=None
    @contextlib.asynccontextmanager
    async def lifespan(app):
        nonlocal task
        # Data preparation precedes yield; our listener does not exist yet.
        app.state.fixture_data_ready=True
        task=c.schedule_service_capacity(model,port,2,http_inflight_limit=2,**kwargs)
        def published(result):
            if not result.cancelled() and result.exception() is None:
                print(json.dumps({'pid':os.getpid(),'port':port,'birth':c.service_capacity_identity(model,port)['pid_start_ticks'],'path':result.result()}),flush=True)
        task.add_done_callback(published)
        try:yield
        finally:await c.stop_service_capacity(task,model)
    app=FastAPI(lifespan=lifespan)
    @app.get('/')
    async def root():
        return {'status':'ok','service_id':model,'metadata':{'pid':os.getpid(),'fixture_data_ready':app.state.fixture_data_ready,'capacity_ready':c.service_capacity_ready(task)}}
    @app.get('/values')
    async def values():
        return {'status':'ok','payLoad':{'pid':os.getpid(),'generation':c.service_capacity_identity(model,port)['generation'],'fixture':True}}
    server=uvicorn.Server(uvicorn.Config(app,host='127.0.0.1',port=port,log_level='critical',access_log=False))
    def stop():
        sys.stdin.readline();server.should_exit=True
    threading.Thread(target=stop,daemon=True).start()
    server.run()


if len(sys.argv)>1 and sys.argv[1]=='--capacity-worker':
    worker(sys.argv[2],int(sys.argv[3]),int(sys.argv[4]) if len(sys.argv)>4 else 0);sys.exit(0)


class CapacityLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(prefix='brain-capacity-lab-')
        self.addCleanup(self.tmp.cleanup);self.lab=Path(self.tmp.name)
        self.locks=self.lab
        self.socket=socket.socket();self.socket.bind(('127.0.0.1',0));self.socket.listen()
        self.addCleanup(self.socket.close);self.port=self.socket.getsockname()[1]
        self.c=common(self.lab);self.M=maintenance(self.c).ModelMaintenance
        server=Path(os.environ['BRAIN_SERVER_TEST_ROOT']).resolve()
        core=server/'public_html/engine/core'
        source=(core/'neuronet_python.php').read_text(encoding='utf-8')
        source=source[source.index('public static function service_capacity('):source.index('//------------------------------------------------------------------------------',source.index('public function service_json_request('))]
        source=source.replace("'/tmp/brain_",repr(str(self.lab))[:-1]+"/brain_")
        source=source.replace("'/var/lib/brain-model-lifecycle/brain_",repr(str(self.lab))[:-1]+"/brain_")
        source=source.replace('__DIR__',repr(str(core)))
        self.probe=self.lab/'probe.php'
        self.probe.write_text('''<?php
class BrainSyncRoleBootstrap {static function active(){return true;}static function modelLifecycleDirectory(){return getenv('BRAIN_FIXTURE_LOCKS');}}
class engine {static function log($x){}}
class BrainDependencySample {static function record(...$args){}}
require_once '''+repr(str(core/'BrainServiceAdmissionTimeout.php'))+''';
class Probe {public $neuronetId;'''+source+'''}
$p=new Probe();$p->neuronetId=(int)$argv[1];
do {$l=null;
try {if(($argv[3]??'')==='request'){$answer=$p->service_json_request($argv[2]);echo json_encode($answer['payLoad'])."\\n";}else{$policy=null;Probe::service_capacity($p->neuronetId,$argv[2],$policy);$l=$p->service_admission_acquire($argv[2],1);echo "admitted\\n";fflush(STDOUT);if(($argv[3]??'')==='hold')fgets(STDIN);}}
catch(BrainServiceAdmissionTimeout $e){echo "waiting\\n";}
catch(Throwable $e){echo $e->getMessage()."\\n";}
finally {$p->service_admission_release($l);}
fflush(STDOUT);if(($argv[3]??'')!=='loop')break;
} while(trim((string)fgets(STDIN))==='next');
''',encoding='utf-8')
        self.env={**os.environ,'BRAIN_FIXTURE_LOCKS':str(self.locks)}

    def publish(self,model=80,port=None):
        port=self.port if port is None else port
        path=self.c.write_service_capacity(model,port,2)
        return Path(path),json.loads(Path(path).read_text())

    def php(self,model=80,port=None,hold=False,user=None):
        port=self.port if port is None else port
        identity={} if user is None else dict(user=user,group=user,extra_groups=[])
        p=subprocess.Popen(['php',str(self.probe),str(model),f'http://127.0.0.1:{port}/values','hold' if hold else ''],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=self.env,**identity)
        if hold:
            self.assertEqual(p.stdout.readline().strip(),'admitted');return p
        stdout,stderr=p.communicate(timeout=5)
        self.assertEqual(p.returncode,0,stderr);self.assertEqual(stderr,'')
        return stdout.strip()

    @contextlib.contextmanager
    def live(self,directory,model,port=0):
        p=subprocess.Popen([sys.executable,str(Path(__file__).resolve()),'--capacity-worker',str(directory),str(model),str(port)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        try:
            line=p.stdout.readline();self.assertTrue(line, p.stderr.read() if p.poll() is not None else 'worker did not announce readiness')
            yield p,json.loads(line)
        finally:
            if p.poll() is None:p.communicate('\n',timeout=5)
            self.assertEqual(p.returncode,0)

    def test_alias_preserves_existing_mode_inode_and_flock_and_refuses_drift(self):
        legacy=self.lab/'legacy';shared=self.lab/'shared';legacy.mkdir();shared.mkdir()
        path=legacy/'brain_py_admission_80_0.lock';path.write_text('original');path.chmod(0o600)
        fd=os.open(path,os.O_RDONLY);fcntl.flock(fd,fcntl.LOCK_EX)
        try:
            original=os.fstat(fd)
            actual=self.c._actual_service_admission_inodes
            actual(80,1,directory=shared,legacy_directory=legacy,create=True)
            alias=shared/path.name
            self.assertEqual((alias.stat().st_dev,alias.stat().st_ino),(original.st_dev,original.st_ino))
            self.assertEqual(alias.stat().st_mode&0o777,0o600)
            other=os.open(alias,os.O_RDONLY)
            try:
                with self.assertRaises(BlockingIOError):fcntl.flock(other,fcntl.LOCK_EX|fcntl.LOCK_NB)
            finally:os.close(other)
            alias.unlink();alias.write_text('unrelated')
            with self.assertRaises(ValueError):actual(80,1,directory=shared,legacy_directory=legacy,create=True)
            self.assertEqual(alias.read_text(),'unrelated');self.assertEqual(path.read_text(),'original')
            self.assertEqual(os.fstat(fd).st_ino,original.st_ino)
        finally:os.close(fd)

    def test_alias_failure_never_publishes_ready_or_repairs_foreign_paths(self):
        with patch.object(self.c,'service_admission_inodes',side_effect=ValueError('drift')):
            with self.assertRaises(ValueError):self.c.write_service_capacity(80,self.port,2)
        self.assertFalse((self.lab/'brain_python_service_80.json').exists())
        legacy=self.lab/'legacy';shared=self.lab/'shared';legacy.mkdir();shared.mkdir()
        path=legacy/'brain_py_admission_80_0.lock';path.touch();alias=shared/path.name
        actual=self.c._actual_service_admission_inodes
        with self.assertRaises(FileNotFoundError):actual(80,1,directory=shared,legacy_directory=legacy)
        self.assertFalse(alias.exists())
        alias.symlink_to(path)
        with self.assertRaises(ValueError):actual(80,1,directory=shared,legacy_directory=legacy,create=True)
        self.assertTrue(alias.is_symlink())

    def test_missing_file_is_controlled_wait_without_fail_open(self):
        self.assertEqual(self.php(),'waiting')
        self.assertFalse(list(self.lab.glob('brain_py_admission*')))

    def test_existing_admission_slots_make_long_php_owner_yield_before_model_ex(self):
        self.publish()
        prefix=self.probe.read_text().split('$p=new Probe();',1)[0]
        cli=self.lab/'scheduler.php'
        cli.write_text(prefix+'''$url=$argv[1];$p=new Probe();$p->neuronetId=80;
$outer=Probe::service_lifecycle_acquire(80,$url);echo "ready\\n";fflush(STDOUT);
$end=microtime(true)+5;
try {while(microtime(true)<$end){$lease=null;
try {$lease=$p->service_admission_acquire($url,1);}
catch(BrainServiceAdmissionTimeout $e){echo "deferred\\n";break;}
finally {$p->service_admission_release($lease);}
usleep(1000);}}
finally {BrainModelLifecycleLock::release($outer);}
''')
        p=subprocess.Popen(['php',str(cli),f'http://127.0.0.1:{self.port}/values'],env=self.env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        self.assertEqual(p.stdout.readline().strip(),'ready')
        try:
            with self.M(80,'drain-existing-slots',str(self.locks),http_inflight_limit=2,
                        admission_directory=str(self.lab),drain_timeout=2):
                stdout,stderr=p.communicate(timeout=2)
                self.assertEqual(p.returncode,0,stderr);self.assertEqual(stderr,'')
                self.assertIn('deferred',stdout)
                self.assertEqual(self.php(),'waiting')
        finally:
            if p.poll() is None:p.communicate(timeout=6)

    def test_admission_drain_waits_for_actual_php_http_lease(self):
        self.publish();p=self.php(hold=True)
        entered=threading.Event();release=threading.Event()
        def controller():
            with self.M(80,'drain-http',str(self.locks),http_inflight_limit=2,
                        admission_directory=str(self.lab),drain_timeout=2):
                entered.set();self.assertTrue(release.wait(2))
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            task=pool.submit(controller)
            self.assertFalse(entered.wait(.05),'controller crossed a live HTTP lease')
            p.communicate('\n',timeout=2);self.assertEqual(p.returncode,0)
            self.assertTrue(entered.wait(2));release.set();task.result(2)

    def test_failed_partial_admission_drain_releases_only_own_handles(self):
        path,_=self.publish();before=path.read_bytes()
        held=(self.lab/'brain_py_admission_80_1.lock').open('w+')
        fcntl.flock(held,fcntl.LOCK_EX)
        try:
            with self.assertRaises(TimeoutError):
                with self.M(80,'partial-timeout',str(self.locks),http_inflight_limit=2,
                            admission_directory=str(self.lab),drain_timeout=.03):pass
            self.assertEqual((self.locks/'80.lock').read_text(),'')
            self.assertEqual(path.read_bytes(),before)
            with (self.lab/'brain_py_admission_80_0.lock').open('r') as free:
                fcntl.flock(free,fcntl.LOCK_EX|fcntl.LOCK_NB)
            with (self.lab/'brain_py_admission_80_1.lock').open('r') as foreign:
                with self.assertRaises(BlockingIOError):fcntl.flock(foreign,fcntl.LOCK_EX|fcntl.LOCK_NB)
        finally:held.close()
        self.assertEqual(self.php(),'admitted')

    def test_admission_barrier_rejects_symlink_and_invalid_drain_policy(self):
        self.publish();target=self.lab/'foreign';target.write_text('unchanged')
        slot=self.lab/'brain_py_admission_80_0.lock'
        self.assertTrue(slot.is_file() and not slot.is_symlink());slot.unlink()
        slot.symlink_to(target)
        with self.assertRaises(OSError):
            with self.M(80,'bad-slot',str(self.locks),http_inflight_limit=2,
                        admission_directory=str(self.lab),drain_timeout=.1):pass
        self.assertEqual(target.read_text(),'unchanged')
        for limit,budget in [(0,1),(True,1),(2,None),(2,float('inf')),(2,-1)]:
            with self.assertRaises(ValueError):
                self.M(80,'bad-policy',str(self.locks),http_inflight_limit=limit,drain_timeout=budget)

    def test_competing_controller_timeout_preserves_other_models_and_model5(self):
        path,data=self.publish();self.publish(model=102)
        foreign=(self.locks/'5.lock').open('w+');foreign.write('protected');foreign.flush()
        fcntl.flock(foreign,fcntl.LOCK_SH)
        try:
            with self.M(80,'first-controller',str(self.locks),http_inflight_limit=2,
                        admission_directory=str(self.lab),drain_timeout=1) as first:
                self.assertEqual(self.php(102),'admitted')
                with self.assertRaises(TimeoutError):
                    with self.M(80,'competing-controller',str(self.locks),http_inflight_limit=2,
                                admission_directory=str(self.lab),drain_timeout=.03):pass
                self.assertEqual(self.php(),'waiting')
                first.verified_open(path,pid=os.getpid(),birth=data['pid_start_ticks'],port=self.port,readiness=lambda:True)
            self.assertEqual(self.php(),'admitted')
            self.assertEqual((self.locks/'5.lock').read_text(),'protected')
            with (self.locks/'5.lock').open('r') as other:
                with self.assertRaises(BlockingIOError):fcntl.flock(other,fcntl.LOCK_EX|fcntl.LOCK_NB)
        finally:foreign.close()

    def test_controller_crash_before_model_ex_releases_slots_without_stopping_service(self):
        path,_=self.publish();before=path.read_bytes()
        zero=self.lab/'brain_py_admission_80_0.lock';zero.touch()
        held=(self.lab/'brain_py_admission_80_1.lock').open('w+');fcntl.flock(held,fcntl.LOCK_EX)
        script='''from pathlib import Path
from test_capacity_lifecycle import common,maintenance
import sys
directory=Path(sys.argv[1]);M=maintenance(common(directory)).ModelMaintenance
with M(80,'crash-before-model-ex',str(directory),http_inflight_limit=2,admission_directory=str(directory),drain_timeout=5):pass
'''
        child=subprocess.Popen([sys.executable,'-c',script,str(self.lab)],env=self.env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        try:
            end=time.monotonic()+2
            while True:
                with zero.open('r') as probe:
                    try:fcntl.flock(probe,fcntl.LOCK_EX|fcntl.LOCK_NB)
                    except BlockingIOError:break
                self.assertIsNone(child.poll(),'fixture controller unexpectedly exited')
                self.assertLess(time.monotonic(),end);time.sleep(.01)
            # Fault injection targets only this newly created isolated child.
            child.terminate();child.communicate(timeout=2)
            self.assertEqual(child.returncode,-15)
            self.assertEqual((self.locks/'80.lock').read_text(),'')
            self.assertEqual(path.read_bytes(),before)
            with zero.open('r') as free:fcntl.flock(free,fcntl.LOCK_EX|fcntl.LOCK_NB)
            self.assertEqual(self.php(),'admitted')
            with (self.lab/'brain_py_admission_80_1.lock').open('r') as other:
                with self.assertRaises(BlockingIOError):fcntl.flock(other,fcntl.LOCK_EX|fcntl.LOCK_NB)
        finally:
            held.close()
            if child.poll() is None:child.communicate(timeout=6)

    def test_initial_rolling_bridge_preserves_legacy_then_forbids_downgrade(self):
        path,data=self.publish()
        legacy={k:v for k,v in data.items() if k not in
            ('schema_version','readiness','generation','pid_start_ticks','boot_id')}
        path.write_text(json.dumps(legacy))
        self.assertEqual(self.php(),'admitted')
        # A partial new schema must never enter the legacy branch.
        path.write_text(json.dumps({**legacy,'generation':data['generation']}))
        self.assertEqual(self.php(),'PYTHON_SERVICE_CAPACITY_METADATA_UNAVAILABLE')
        path.write_text(json.dumps(legacy))
        with self.M(80,'initial-conversion',str(self.locks)) as operation:
            self.assertEqual(self.php(),'waiting')
            # Python, not the controller, publishes its new incarnation.
            path,data=self.publish()
            operation.verified_open(path,pid=os.getpid(),birth=data['pid_start_ticks'],port=self.port,readiness=lambda:True)
        self.assertEqual(self.php(),'admitted')
        path.write_text(json.dumps(legacy))
        self.assertEqual(self.php(),'PYTHON_SERVICE_CAPACITY_METADATA_UNAVAILABLE')
        path.write_text(json.dumps(data))
        self.assertEqual(self.php(),'admitted')

    def test_initial_bridge_never_accepts_missing_dead_or_invalid_legacy(self):
        path,data=self.publish()
        legacy={k:v for k,v in data.items() if k not in
            ('schema_version','readiness','generation','pid_start_ticks','boot_id')}
        for update in ({'pid':2147483647},{'port':1},{'http_inflight_limit':0},
                       {'service_id':89},{'pid':str(os.getpid())},{'schema_version':1}):
            path.write_text(json.dumps({**legacy,**update}))
            self.assertEqual(self.php(),'PYTHON_SERVICE_CAPACITY_METADATA_UNAVAILABLE')
        path.unlink()
        self.assertEqual(self.php(),'waiting')

    def test_explicit_code_rollback_requires_new_incarnation_readiness_proof(self):
        path,data=self.publish()
        with self.M(80,'convert',str(self.locks)) as operation:
            operation.verified_open(path,pid=os.getpid(),birth=data['pid_start_ticks'],port=self.port,readiness=lambda:True)
        legacy={k:v for k,v in data.items() if k not in
            ('schema_version','readiness','generation','pid_start_ticks','boot_id')}
        path.write_text(json.dumps(legacy))
        self.assertEqual(self.php(),'PYTHON_SERVICE_CAPACITY_METADATA_UNAVAILABLE')
        with self.M(80,'rollback-code',str(self.locks)) as operation:
            with self.assertRaises(ValueError):
                operation.verified_open(path,pid=os.getpid(),birth=data['pid_start_ticks'],port=self.port,readiness=lambda:True)
            with self.assertRaises(ValueError):
                operation.verified_open(path,pid=os.getpid(),birth=data['pid_start_ticks'],port=self.port,readiness=lambda:False,legacy_rollback=True)
            self.assertEqual(self.php(),'waiting')
            operation.verified_open(path,pid=os.getpid(),birth=data['pid_start_ticks'],port=self.port,readiness=lambda:True,legacy_rollback=True)
        self.assertEqual(self.php(),'admitted')
        path.write_text(json.dumps({**legacy,'pid':os.getppid()}))
        self.assertEqual(self.php(),'PYTHON_SERVICE_CAPACITY_METADATA_UNAVAILABLE')

    def test_long_lived_php_observes_metadata_removal_and_republication(self):
        path,_=self.publish()
        p=subprocess.Popen(['php',str(self.probe),'80',f'http://127.0.0.1:{self.port}/values','loop'],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,env=self.env)
        try:
            self.assertEqual(p.stdout.readline().strip(),'admitted')
            path.unlink();p.stdin.write('next\n');p.stdin.flush()
            self.assertEqual(p.stdout.readline().strip(),'waiting')
            self.publish();p.stdin.write('next\n');p.stdin.flush()
            self.assertEqual(p.stdout.readline().strip(),'admitted')
        finally:
            _,err=p.communicate('\n',timeout=5);self.assertEqual((p.returncode,err),(0,''))

    def test_removal_between_stat_and_read_is_controlled_wait(self):
        self.publish()
        self.probe.write_text(self.probe.read_text().replace('$raw = @file_get_contents($path);','unlink($path); $raw = @file_get_contents($path);'))
        self.assertEqual(self.php(),'waiting')

    def test_php_request_retains_lease_and_restart_never_stops_before_drain(self):
        self.publish();held=self.php(hold=True)
        try:
            with self.assertRaises(BlockingIOError):
                with self.M(80,'drain',str(self.locks)):self.fail('active lease was bypassed')
        finally:held.communicate('\n',timeout=5)
        with self.M(80,'drain',str(self.locks)):
            self.assertEqual(self.php(),'waiting')
            (self.lab/'brain_python_service_80.json').unlink()
            self.assertEqual(self.php(),'waiting')
        # A dead controller or failed start must not silently reopen admission.
        self.assertEqual(self.php(),'waiting')
        self.publish()
        self.assertEqual(self.php(),'waiting')
        with self.M(80,'drain',str(self.locks)) as lease:
            path,d=self.publish();lease.verified_open(path,pid=d['pid'],birth=d['pid_start_ticks'],port=d['port'],readiness=lambda:True)
        self.assertEqual(self.php(),'admitted')

    def test_bad_json_and_old_incarnations_never_open_maintenance(self):
        path,d=self.publish()
        cases=['{','null',json.dumps({**d,'pid':2147483647}),json.dumps({**d,'pid_start_ticks':'1'}),json.dumps({**d,'generation':'b'*64}),json.dumps({**d,'port':1}),json.dumps({**d,'schema_version':1}),json.dumps({**d,'readiness':'starting'})]
        for raw in cases:
            with self.subTest(raw=raw[:90]):
                with self.M(80,'bad-data',str(self.locks)) as lease:
                    path.write_text(raw)
                    with self.assertRaises((ValueError,TypeError,AttributeError,FileNotFoundError)):
                        lease.verified_open(path,pid=d['pid'],birth=d['pid_start_ticks'],port=d['port'],readiness=lambda:True)
                    self.assertEqual(self.php(),'waiting')
                self.assertEqual(self.php(),'waiting')
        with self.assertRaises(ValueError):
            with self.M(80,'foreign-operation',str(self.locks)):pass

    def test_invalid_metadata_outside_maintenance_is_visible_and_leases_are_released(self):
        path,d=self.publish()
        for raw in ['{',json.dumps({**d,'pid_start_ticks':'1'}),json.dumps({**d,'generation':'0'*64})]:
            path.write_text(raw);self.assertEqual(self.php(),'PYTHON_SERVICE_CAPACITY_METADATA_UNAVAILABLE')
        with self.M(80,'proof',str(self.locks)):pass

    def test_failed_data_readiness_keeps_closed(self):
        path,d=self.publish()
        with self.assertRaises(ValueError):
            with self.M(80,'startup-failed',str(self.locks)) as lease:
                lease.verified_open(path,pid=d['pid'],birth=d['pid_start_ticks'],port=d['port'],readiness=lambda:False)
        self.assertEqual(self.php(),'waiting')

    def test_replacement_cannot_inherit_an_old_verified_open_generation(self):
        with self.live(self.lab,80) as (old,first):
            path=self.lab/'brain_python_service_80.json'
            with self.M(80,'first-open',str(self.locks)) as lease:
                lease.verified_open(path,pid=first['pid'],birth=first['birth'],port=first['port'],readiness=lambda:True)
            self.assertEqual(self.php(port=first['port']),'admitted')
            old.communicate('\n',timeout=5)
            with self.live(self.lab,80,first['port']) as (new,second):
                self.assertNotEqual(first['pid'],second['pid'])
                self.assertEqual(self.php(port=second['port']),'waiting')
                with self.M(80,'replacement-proof',str(self.locks)) as lease:
                    lease.verified_open(path,pid=second['pid'],birth=second['birth'],port=second['port'],readiness=lambda:True)
                self.assertEqual(self.php(port=second['port']),'admitted')

    def test_actual_lifespans_never_publish_capacity_after_failed_preload(self):
        async def failed():raise RuntimeError('fixture initial load failed')
        def unexpected(*a,**kw):raise AssertionError('failed preload published capacity')
        for relative in ['shared/brain_framework.py','28/server.py','31/server.py','33/server.py','34/server.py']:
            with self.subTest(source=relative):
                tree=ast.parse((ROOT/relative).read_text(encoding='utf-8'))
                node=next(n for n in ast.walk(tree) if isinstance(n,ast.AsyncFunctionDef) and n.name=='lifespan')
                namespace=dict(asynccontextmanager=contextlib.asynccontextmanager,FastAPI=object,
                    s=types.SimpleNamespace(NODE_NAME='fixture'),NODE_NAME='fixture',log=lambda *a,**kw:None,
                    _preload=failed,preload_all_data=failed,_write_capacity_file=unexpected,schedule_service_capacity=unexpected)
                exec(compile(ast.Module(body=[node],type_ignores=[]),relative,'exec'),namespace)
                async def start():
                    async with namespace['lifespan'](None):self.fail('failed preload reached readiness')
                with self.assertRaisesRegex(RuntimeError,'fixture initial load failed'):asyncio.run(start())

    def test_old_worker_and_foreign_temporary_inode_are_not_removed(self):
        path,d=self.publish()
        path.write_text(json.dumps({**d,'pid':d['pid']+1}))
        self.c.remove_service_capacity(str(path));self.assertTrue(path.exists())
        tmp=Path(str(path)+f'.{os.getpid()}.tmp');tmp.symlink_to(path)
        before=path.read_bytes()
        with self.assertRaises(FileExistsError):self.c.write_service_capacity(80,38942,2)
        self.assertTrue(tmp.is_symlink());self.assertEqual(path.read_bytes(),before)

    def test_publisher_readback_failure_preserves_previous_complete_file(self):
        path,d=self.publish();before=path.read_bytes()
        with patch.object(self.c.json,'load',return_value={}):
            with self.assertRaises(ValueError):self.c.write_service_capacity(80,38942,2)
        self.assertEqual(path.read_bytes(),before)

    def test_listener_must_belong_to_current_process(self):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
            self.assertFalse(self.c.service_port_listening(port));sock.listen()
            self.assertTrue(self.c.service_port_listening(port))

    def test_async_publication_waits_for_listener_and_cancel_cleans(self):
        async def run():
            task=self.c.schedule_service_capacity(80,38942,2)
            await asyncio.sleep(.06);self.assertFalse(task.done())
            self.assertFalse((self.lab/'brain_python_service_80.json').exists())
            await self.c.stop_service_capacity(task,80)
            with socket.socket() as sock:
                sock.bind(('127.0.0.1',0));sock.listen();port=sock.getsockname()[1]
                task=self.c.schedule_service_capacity(80,port,2)
                path=await asyncio.wait_for(task,1)
                self.assertEqual(json.loads(Path(path).read_text())['readiness'],'ready')
                await self.c.stop_service_capacity(task,80);self.assertFalse(Path(path).exists())
        asyncio.run(run())

    def test_parallel_models_do_not_touch_model5_lease_or_metadata(self):
        import fcntl
        path=self.locks/'5.lock';path.write_text('protected-model5')
        with path.open() as held:
            fcntl.flock(held,fcntl.LOCK_SH)
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                def close(model):
                    with self.M(model,f'parallel-{model}',str(self.locks)):
                        self.assertEqual(self.php(model),'waiting')
                list(pool.map(close,[80,94,102]))
            self.assertEqual(path.read_text(),'protected-model5')
        self.assertFalse((self.lab/'brain_python_service_5.json').exists())

    def test_publication_failure_is_logged_not_ready_and_does_not_break_cleanup(self):
        async def run():
            with patch.object(self.c,'write_service_capacity',side_effect=OSError('fixture write failed')):
                with self.assertLogs(level='ERROR') as logs:
                    task=self.c.schedule_service_capacity(80,self.port,2)
                    await asyncio.gather(task,return_exceptions=True);await asyncio.sleep(0)
                self.assertIn('CAPACITY_PUBLISH_FAILED',logs.output[0])
                self.assertFalse(self.c.service_capacity_ready(task))
                self.assertEqual(self.php(),'waiting')
                await self.c.stop_service_capacity(task,80)
        asyncio.run(run())

    def test_self_consistent_stale_birth_is_controlled_wait_and_never_admitted(self):
        path,d=self.publish();d['pid_start_ticks']='1'
        d['generation']=hashlib.sha256(f"{d['boot_id']}:80:{d['pid']}:1:{d['port']}".encode()).hexdigest()
        path.write_text(json.dumps(d));self.assertEqual(self.php(),'waiting')

    def test_interrupted_partial_write_never_replaces_public_json(self):
        path,_=self.publish();before=path.read_bytes()
        program='''import importlib.util,sys,time,json
from pathlib import Path
spec=importlib.util.spec_from_file_location('fixture',sys.argv[1]);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
c=m.common(Path(sys.argv[2]))
def partial(data,handle,**kw):
 handle.write('{"service_id":');handle.flush();print('partial',flush=True);time.sleep(30)
c.json.dump=partial
c.write_service_capacity(80,int(sys.argv[3]),2)
'''
        with self.M(80,'interrupted-write',str(self.locks)):
            child=subprocess.Popen([sys.executable,'-c',program,str(Path(__file__).resolve()),str(self.lab),str(self.port)],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            try:
                self.assertEqual(child.stdout.readline().strip(),'partial')
                self.assertEqual(path.read_bytes(),before)
                self.assertEqual(self.php(),'waiting')
            finally:child.kill();child.communicate(timeout=5)
            self.assertEqual(path.read_bytes(),before)
        self.assertEqual(self.php(),'waiting')

    def test_one_failed_start_leaves_other_49_models_available(self):
        with contextlib.ExitStack() as stack:
            workers={model:stack.enter_context(self.live(self.lab,model)) for model in MODELS}
            old,d=workers[80]
            with self.M(80,'failed-model80-start',str(self.locks)):
                old.communicate('\n',timeout=5);self.assertEqual(old.returncode,0)
                # A nonzero child is a failed launch, never a successful restart.
                failed=subprocess.run([sys.executable,'-c','raise SystemExit(17)'])
                self.assertEqual(failed.returncode,17);self.assertEqual(self.php(80,d['port']),'waiting')
            def other(model):
                p,d=workers[model];self.assertIsNone(p.poll())
                self.assertEqual(self.php(model,d['port']),'admitted')
                from urllib.request import urlopen
                with urlopen(f"http://127.0.0.1:{d['port']}/",timeout=3) as response:
                    result=json.load(response)
                self.assertEqual(result['metadata']['pid'],p.pid)
                self.assertTrue(result['metadata']['capacity_ready'])
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(other,[m for m in MODELS if m!=80]))

    def test_http_user_can_share_root_owned_lifecycle_and_admission_inodes(self):
        import shutil
        self.lab.chmod(0o755);self.locks.chmod(0o755)
        path,_=self.publish();path.chmod(0o444)
        (self.locks/'80.lock').write_text('');(self.locks/'80.lock').chmod(0o444)
        for slot in (0,1):
            p=self.lab/f'brain_py_admission_80_{slot}.lock';p.touch();p.chmod(0o444)
        original=Path(os.environ['BRAIN_SERVER_TEST_ROOT']).resolve()/'public_html/engine/core'
        public=self.lab/'core';public.mkdir(mode=0o755);public.chmod(0o755)
        for name in ('BrainModelLifecycleLock.php','BrainServiceAdmissionTimeout.php'):
            shutil.copyfile(original/name,public/name)
            (public/name).chmod(0o644)
        self.probe.write_text(self.probe.read_text().replace(str(original),str(public)))
        self.probe.chmod(0o644)
        self.assertEqual(self.php(user=65534),'admitted')

    def test_all_200_node_service_contracts_and_child_restart_windows(self):
        # Separate namespace/process incarnations for every node/model. Fixture
        # workers serve real loopback HTTP; actual model fitting is out of scope.
        def node(node_id):
            records=[]
            lab=self.lab/f'node{node_id}';lab.mkdir();locks=lab
            probe=lab/'probe.php';probe.write_text(self.probe.read_text().replace(str(self.lab)+'/brain_',str(lab)+'/brain_'))
            env={**self.env,'BRAIN_FIXTURE_LOCKS':str(locks)}
            def php(model,port,request=False):
                r=subprocess.run(['php',str(probe),str(model),f'http://127.0.0.1:{port}/values','request' if request else ''],capture_output=True,text=True,timeout=5,env=env)
                self.assertEqual((r.returncode,r.stderr),(0,''));return r.stdout.strip()
            for model in MODELS:
                with self.live(lab,model) as (old,first):
                    self.assertEqual(php(model,first['port']),'admitted')
                    http_limit=json.loads(Path(first['path']).read_text())['http_inflight_limit']
                    with self.M(model,f'node{node_id}-model{model}',str(locks),http_inflight_limit=http_limit,
                                admission_directory=str(lab),drain_timeout=2) as lease:
                        self.assertEqual(php(model,first['port']),'waiting')
                        old.communicate('\n',timeout=5);self.assertEqual(old.returncode,0)
                        self.assertFalse(Path(first['path']).exists())
                        self.assertEqual(php(model,first['port']),'waiting')
                        with self.live(lab,model,first['port']) as (new,second):
                            self.assertNotEqual(first['pid'],second['pid'])
                            self.assertEqual(php(model,first['port']),'waiting')
                            from urllib.request import urlopen
                            def ready():
                                with urlopen(f"http://127.0.0.1:{second['port']}/",timeout=2) as r:d=json.load(r)
                                return d['service_id']==model and d['metadata']['pid']==new.pid and d['metadata']['fixture_data_ready'] is True
                            lease.verified_open(second['path'],pid=new.pid,birth=second['birth'],port=second['port'],readiness=ready)
                            # Leave only the owned EX barrier, never a new service
                            # until the previous process has actually exited.
                            lease.__exit__(None,None,None)
                            self.assertEqual(php(model,second['port']),'admitted')
                            response=json.loads(php(model,second['port'],request=True))
                            self.assertEqual(response['pid'],new.pid)
                            self.assertEqual(response['generation'],json.loads(Path(second['path']).read_text())['generation'])
                            records.append(dict(node=node_id,model=model,old_pid=old.pid,new_pid=new.pid,
                                old_birth=first['birth'],new_birth=second['birth'],
                                generation=json.loads(Path(second['path']).read_text())['generation'],
                                existing_php_admission_slots=http_limit,
                                sequence=['admission_close_drained','old_exit','gap_wait','new_started','api_ready_capacity_published','admission_open'],
                                old_exited_before_new=True,closed_during_gap=True,api_data_ready=True,new_php_admitted=True))
            return records
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            groups=list(pool.map(node,range(1,5)))
            self.assertEqual([len(x) for x in groups],[50]*4)
        if os.environ.get('BRAIN_CAPACITY_MATRIX_REPORT'):
            Path(os.environ['BRAIN_CAPACITY_MATRIX_REPORT']).write_text(json.dumps({'fixture':'real Uvicorn/PID/HTTP + actual PHP admission; no Brain model fitting','nodes':groups},indent=2))


if __name__=='__main__':unittest.main()
