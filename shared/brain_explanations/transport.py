"""Bounded Ollama client sharing Brain's existing LLM admission lock.

No model download, service, HTTP listener or alternate queue. One worker task
per Framework process; the existing OS mutex serializes inference across models.
"""
from contextlib import contextmanager
import json
import os
import time
import urllib.request
from urllib.parse import urlparse
from .contracts import EvidenceError, canonical


class Busy(EvidenceError):pass


class GenerationFailed(EvidenceError):
    def __init__(self,reason,receipt):
        super().__init__(reason);self.receipt=receipt


@contextmanager
def admission(path='/run/lock/brain-llm-one.lock'):
    # Open an existing operator-managed lock only. Never chmod/create it.
    import fcntl
    with open(path,'rb') as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:raise Busy('LLM queue occupied')
        try:yield
        finally:fcntl.flock(lock,fcntl.LOCK_UN)


class Ollama:
    def __init__(self, url, *, model='gpt-oss:20b', timeout=75, max_response=1048576, lock_path='/run/lock/brain-llm-one.lock', expected_digest=None, num_ctx=8192, max_request_bytes=49152):
        parsed=urlparse(url)
        if parsed.scheme!='http' or parsed.path not in ('','/') or parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise EvidenceError('Ollama must be an operator-configured HTTP origin')
        if model!='gpt-oss:20b':raise EvidenceError('unapproved explanation model')
        self.url=url.rstrip('/')+'/api/chat';self.model=model;self.timeout=timeout;self.max_response=max_response;self.lock_path=lock_path
        self.origin=url.rstrip('/');self.expected_digest=expected_digest
        self._session_active=False
        if type(num_ctx) is not int or not 8192<=num_ctx<=32768:raise EvidenceError('invalid context budget')
        if type(max_request_bytes) is not int or not 49152<=max_request_bytes<=262144:raise EvidenceError('invalid request budget')
        self.num_ctx=num_ctx;self.max_request_bytes=max_request_bytes

    @contextmanager
    def session(self):
        # A draft and its verifier constitute one admitted explanation job.
        # The worker is serial; this flag is never shared across worker threads.
        with admission(self.lock_path):
            self._session_active=True
            try:yield
            finally:self._session_active=False

    def generate(self,request):
        if self._session_active:return self._generate(request)
        with admission(self.lock_path):return self._generate(request)

    def _generate(self,request):
        audit={}
        try:return self._generate_inner(request,audit)
        except Exception as exc:
            audit['error']=type(exc).__name__
            raise GenerationFailed(type(exc).__name__,audit) from exc

    def _generate_inner(self,request,audit):
        body={'model':self.model,'stream':True,'think':'low','format':request.get('format','json'),
              'options':{'num_ctx':self.num_ctx,'num_predict':1800,'temperature':0.15,'seed':17},
              'messages':[{'role':'system','content':request['system']},
                          {'role':'user','content':canonical(request['input']).decode()}]}
        encoded=canonical(body)
        audit['request']=body
        if len(encoded)>self.max_request_bytes:raise EvidenceError('LLM input budget')
        # No proxy inherited from the worker environment; no redirect/HTTP fallback.
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self,*args,**kwargs):return None
        opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
        def model_digest():
            with opener.open(self.origin+'/api/tags',timeout=5) as response:
                raw=response.read(131073)
            if len(raw)>131072:raise EvidenceError('model inventory budget')
            models=json.loads(raw).get('models',[])
            value=next((x.get('digest') for x in models if x.get('name')==self.model),None)
            if not isinstance(value,str) or len(value)!=64:raise EvidenceError('installed model digest unavailable')
            if self.expected_digest and value!=self.expected_digest:raise EvidenceError('installed model version changed')
            return value
        version=model_digest()
        audit['model_digest']=version
        start=time.perf_counter()
        req=urllib.request.Request(self.url,data=encoded,headers={'Content-Type':'application/json'})
        with opener.open(req,timeout=self.timeout) as response:
            total=0;content=[];thinking=[];events=[];first=None;visible=None;result={}
            audit['stream_events']=events
            while True:
                raw=response.readline(65537)
                if not raw:break
                total+=len(raw);elapsed=time.perf_counter()-start
                if total>self.max_response or len(raw)>65536:raise EvidenceError('LLM response budget')
                if elapsed>self.timeout:raise TimeoutError('LLM wall deadline')
                event=json.loads(raw);message=event.get('message',{})
                if message.get('content') or message.get('thinking'):
                    if first is None:first=elapsed
                if message.get('content'):
                    if visible is None:visible=elapsed
                    content.append(message['content'])
                if message.get('thinking'):thinking.append(message['thinking'])
                events.append(event)
                if event.get('done'):
                    result=event;break
        if result.get('done') is not True:raise EvidenceError('incomplete LLM response')
        result['message']={'role':'assistant','content':''.join(content),'thinking':''.join(thinking)}
        audit['response']=result
        if model_digest()!=version:raise EvidenceError('model changed during inference')
        plan=json.loads(result['message']['content'])
        metrics={k:result.get(k) for k in ('model','created_at','total_duration','load_duration','prompt_eval_count','prompt_eval_duration','eval_count','eval_duration','done_reason')}
        metrics['wall_seconds']=time.perf_counter()-start
        metrics.update(first_token_seconds=first,first_visible_token_seconds=visible,model_digest=version)
        return plan,{'request':body,'response':result,'stream_events':events,'metrics':metrics,'model_digest':version}
