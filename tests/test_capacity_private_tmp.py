"""Real private mount namespace + UID48 PHP; no Brain data or services."""
import ast,asyncio,contextlib,hashlib,json,logging,os,pathlib,shutil,socket,subprocess,sys,tempfile,types,unittest
from unittest.mock import patch
from test_capacity_lifecycle import common,maintenance
class CapacityPrivateTmpTests(unittest.TestCase):
 def test_actual_php_private_tmp_reads_only_shared_ready_generation(self):
  self.assertEqual(os.geteuid(),0,'isolated mount/UID test requires root, never skip')
  self.assertTrue(shutil.which('unshare'))
  with tempfile.TemporaryDirectory(prefix='brain-capacity-ns-',dir='/var/lib')as directory:
   lab=pathlib.Path(directory);lab.chmod(0o755);shared=lab/'shared';shared.mkdir(mode=0o711);shared.chmod(0o711)
   private=lab/'private-tmp';private.mkdir(mode=0o1777);private.chmod(0o1777)
   model=980181;legacy=pathlib.Path('/tmp/brain_python_service_980181.json');self.assertFalse(legacy.exists(),'foreign fixture exists')
   for slot in range(2):self.assertFalse(pathlib.Path(f'/tmp/brain_py_admission_{model}_{slot}.lock').exists(),'foreign fixture slot exists')
   lock=shared/f'{model}.lock';lock.touch(mode=0o644);lock.chmod(0o644)
   actual=common(shared)
   original_inodes=actual._actual_service_admission_inodes
   def host_inodes(model,limit,**kwargs):
    kwargs['directory']=str(shared);kwargs['legacy_directory']='/tmp'
    return original_inodes(model,limit,**kwargs)
   actual.service_admission_inodes=host_inodes
   actual.service_capacity_legacy_path=lambda value:f'/tmp/brain_python_service_{int(value)}.json'
   M=maintenance(actual).ModelMaintenance
   # Here both resolver branches map to the shared fixture; publish the exact
   # new producer ABI, then retain a legacy location for the no-downgrade check.
   with socket.socket()as listener:
    listener.bind(('127.0.0.1',0));listener.listen();port=listener.getsockname()[1]
    path=pathlib.Path(actual.write_service_capacity(model,port,2));data=json.loads(path.read_text())
    self.assertEqual((path.stat().st_dev,path.stat().st_ino),(legacy.stat().st_dev,legacy.stat().st_ino))
    old_data=dict(data);old_data.pop('admission_contract',None)
    def probe_source(root,label):
     original_core=pathlib.Path(root)/'public_html/engine/core';source=(original_core/'neuronet_python.php').read_text()
     core=lab/(label+'-core');core.mkdir(mode=0o755);core.chmod(0o755)
     for dependency in ['BrainServiceAdmissionTimeout.php','BrainModelLifecycleLock.php']:
      shutil.copyfile(original_core/dependency,core/dependency);(core/dependency).chmod(0o644)
     source=source[source.index('public static function service_capacity('):source.index('public function service_json_request(')]
     source=source.replace("'/var/lib/brain-model-lifecycle/brain_",repr(str(shared))[:-1]+"/brain_")
     source=source.replace('__DIR__',repr(str(core)))
     file=lab/(label+'.php')
     file.write_text('''<?php
class BrainSyncRoleBootstrap {static function active(){return true;}static function modelLifecycleDirectory(){return '''+repr(str(shared))+''';}}
require_once '''+repr(str(core/'BrainServiceAdmissionTimeout.php'))+''';
class Probe {public $neuronetId; protected static $id=980181;'''+source+'''}
try {$p=new Probe();$p->neuronetId=(int)$argv[1];$l=$p->service_admission_acquire('http://localhost:'.$argv[2].'/values',1);echo 'admitted';$p->service_admission_release($l);}
catch(BrainServiceAdmissionTimeout $e){echo 'waiting';}
catch(Throwable $e){echo $e->getMessage();}
''');file.chmod(0o644);return file
    new=probe_source(os.environ['BRAIN_SERVER_TEST_ROOT'],'new')
    old=probe_source(os.environ['BRAIN_SERVER_PREVIOUS_TEST_ROOT'],'old')
    client=lab/'client.py';client.write_text('''import subprocess,sys,json
subprocess.run(['mount','--bind',sys.argv[1],'/tmp'],check=True,capture_output=True)
p=subprocess.run(['php',sys.argv[2],sys.argv[3],sys.argv[4]],user=48,group=48,extra_groups=[48],capture_output=True,text=True,timeout=10)
print(json.dumps({'rc':p.returncode,'out':p.stdout,'err':p.stderr}))
''')
    def request(file,private_tmp=True,override=None):
     if private_tmp:cmd=['unshare','--mount','--propagation','private','--',sys.executable,str(client),str(private),str(file),str(model),str(port)]
     else:cmd=['php',str(file),str(model),str(port)]
     env=dict(os.environ)
     if override is not None:env[f'BRAIN_SERVICE_{model}_HTTP_INFLIGHT']=str(override)
     out=subprocess.run(cmd,capture_output=True,text=True,timeout=20,env=env)
     self.assertEqual(out.returncode,0,out.stderr)
     if not private_tmp:return out.stdout
     r=json.loads(out.stdout);self.assertEqual(r['rc'],0,r['err']);self.assertEqual(r['err'],'');return r['out']
    try:
     self.assertEqual(request(old),'waiting','previous code must reproduce PrivateTmp failure')
     self.assertEqual(request(old,False),'admitted','old global CLI receiver must remain compatible')
     self.assertEqual(request(new),'admitted')
     self.assertEqual(request(new,override=3),'PYTHON_SERVICE_ADMISSION_POLICY_MISMATCH')
     import fcntl
     held=[]
     try:
      for slot in range(2):
       name=pathlib.Path(f'/tmp/brain_py_admission_{model}_{slot}.lock')
       fd=os.open(str(name),os.O_RDWR|os.O_NOFOLLOW);fcntl.flock(fd,fcntl.LOCK_EX);held.append(fd)
      self.assertEqual(request(new,False),'waiting','same-namespace capacity must be exhausted')
      self.assertEqual(request(new),'waiting','PrivateTmp must share the same exhausted slot inodes')
     finally:
      for fd in held:os.close(fd)
     with M(model,'private-tmp-proof',str(shared))as barrier:
      barrier.verified_open(path,pid=os.getpid(),birth=data['pid_start_ticks'],port=port,readiness=lambda:True)
     self.assertEqual(request(new),'admitted')
     path.unlink()
     self.assertEqual(request(new),'waiting')
     self.assertEqual(request(new,False),'waiting','converted model must not use leftover global /tmp metadata')
     path.write_text('{');path.chmod(0o644)
     self.assertEqual(request(new),'PYTHON_SERVICE_CAPACITY_METADATA_UNAVAILABLE')
     path.unlink()  # Only this fixture's intentionally corrupted metadata.
     oldtmp=legacy.with_suffix('.fixture');oldtmp.write_text(json.dumps(old_data));oldtmp.chmod(0o644);os.replace(oldtmp,legacy)
     with M(model,'verified-schema2-rollback',str(shared))as barrier:
      with self.assertRaises(ValueError):
       barrier.verified_open(legacy,pid=os.getpid(),birth=data['pid_start_ticks'],port=port,readiness=lambda:True)
      with self.assertRaises(ValueError):
       barrier.verified_open(legacy,pid=os.getpid(),birth=data['pid_start_ticks'],port=port,readiness=lambda:False,namespace_rollback=True)
      self.assertFalse(path.exists())
      barrier.verified_open(legacy,pid=os.getpid(),birth=data['pid_start_ticks'],port=port,readiness=lambda:True,namespace_rollback=True)
     self.assertEqual(request(new),'admitted')
     unversioned={k:v for k,v in old_data.items()if k not in ['schema_version','readiness','generation','pid_start_ticks','boot_id']}
     legacy.write_text(json.dumps(unversioned))
     with M(model,'verified-unversioned-rollback',str(shared))as barrier:
      before=path.read_bytes()
      with self.assertRaises(ValueError):
       barrier.verified_open(legacy,pid=os.getpid(),birth=data['pid_start_ticks'],port=port,readiness=lambda:True,legacy_rollback=True,namespace_rollback=True)
      self.assertEqual(path.read_bytes(),before)
      path.unlink()  # Exact preceding fixture-owned canonical generation.
      barrier.verified_open(legacy,pid=os.getpid(),birth=data['pid_start_ticks'],port=port,readiness=lambda:True,legacy_rollback=True,namespace_rollback=True)
     self.assertEqual(request(new),'admitted')
     self.assertEqual(request(new,override=3),'PYTHON_SERVICE_ADMISSION_POLICY_MISMATCH')
    finally:
     self.assertEqual(json.loads(legacy.read_text())['pid'],os.getpid());legacy.unlink()
     for slot in range(2):
      original=pathlib.Path(f'/tmp/brain_py_admission_{model}_{slot}.lock')
      alias=shared/original.name
      self.assertEqual((original.stat().st_dev,original.stat().st_ino),(alias.stat().st_dev,alias.stat().st_ino))
      original.unlink()
if __name__=='__main__':unittest.main()
