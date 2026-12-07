"""OpenRouter adapter for the existing explanation worker (not news scoring)."""
from contextlib import nullcontext
import json
import os
import time
import urllib.request
import urllib.error
from urllib.parse import urlparse
from .contracts import EvidenceError, canonical
from .transport import GenerationFailed


class OpenRouter:
    purpose = 'analyst'

    def __init__(self, *, model='deepseek/deepseek-v4.1-flash-1017',
                 api_key_env='OPENROUTER_API_KEY', max_tokens=6000, timeout=120, reasoning_effort='low',
                 max_request_usd=0.10, prompt_price_per_million=0.60,
                 completion_price_per_million=2.40):
        if not isinstance(model, str) or not model or len(model) > 160:
            raise EvidenceError('invalid OpenRouter model')
        if type(max_tokens) is not int or not 256 <= max_tokens <= 8192:
            raise EvidenceError('invalid output budget')
        self.model=model;self.key_env=api_key_env;self.max_tokens=max_tokens;self.timeout=timeout
        if reasoning_effort not in ('low','high','max'):raise EvidenceError('invalid reasoning effort')
        self.reasoning_effort=reasoning_effort
        self.max_request_usd=float(max_request_usd)
        self.prompt_price=float(prompt_price_per_million)
        self.completion_price=float(completion_price_per_million)
        if not 0 < self.max_request_usd <= 0.50 or min(self.prompt_price,self.completion_price) <= 0:
            raise EvidenceError('invalid cost ceiling')

    def session(self):
        return nullcontext()  # Cloud requests do not acquire a local GPU.

    def generate(self, request):
        key=os.environ.get(self.key_env)
        if not key:raise EvidenceError('OpenRouter key unavailable')
        body={'model':self.model,'stream':False,'max_tokens':self.max_tokens,
              'reasoning':{'enabled':True,'effort':self.reasoning_effort},
              'provider':{'data_collection':'deny','zdr':True,'allow_fallbacks':False,
                          'require_parameters':True,'sort':'price',
                          'max_price':{'prompt':self.prompt_price,'completion':self.completion_price}},
              'response_format':{'type':'json_object'},
              'messages':[{'role':'system','content':request['system']},
                          {'role':'user','content':canonical(request['input']).decode()}]}
        # A conservative text-token bound: at most one token per UTF-8 byte,
        # with fixed extra room for message framing. Include reasoning in output.
        prompt_bound=sum(len(m['content'].encode()) for m in body['messages'])+4096
        ceiling=(prompt_bound*self.prompt_price+self.max_tokens*self.completion_price)/1_000_000
        if ceiling > self.max_request_usd:raise EvidenceError('request exceeds cost ceiling')
        audit={'request':body,'request_cost_ceiling_usd':ceiling,'version':request['version']}
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self,*args,**kwargs):return None
        # Use the explicitly configured Brain egress; never inherit unrelated proxies.
        proxy=os.environ.get('OPENROUTER_HTTPS_PROXY','').strip()
        if proxy:
            parsed=urlparse(proxy)
            if parsed.scheme not in ('http','https') or not parsed.hostname or parsed.username or parsed.password or parsed.path not in ('','/') or parsed.query or parsed.fragment:
                raise EvidenceError('invalid OpenRouter proxy origin')
        opener=urllib.request.build_opener(urllib.request.ProxyHandler({'https':proxy} if proxy else {}),NoRedirect())
        req=urllib.request.Request('https://openrouter.ai/api/v1/chat/completions',
             data=canonical(body),headers={'Authorization':'Bearer '+key,'Content-Type':'application/json'})
        start=time.perf_counter()
        try:
            with opener.open(req,timeout=self.timeout) as response:
                payload=response.read(1048577)
            if len(payload)>1048576:raise EvidenceError('response budget')
            data=json.loads(payload)
            audit['response']=data
            if data.get('error'):raise EvidenceError('provider error')
            choice=data['choices'][0]
            usage=data.get('usage',{})
            audit['metrics']={'wall_seconds':time.perf_counter()-start,'model':data.get('model'),
                              'provider':data.get('provider'),'generation_id':data.get('id'),
                              'usage':usage,'actual_cost_usd':usage.get('cost')}
            if choice.get('finish_reason')!='stop':raise EvidenceError('incomplete generation')
            result=json.loads(choice['message']['content'])
            return result,audit
        except Exception as exc:
            if isinstance(exc,urllib.error.HTTPError):
                audit['http_status']=exc.code
                # Never save request headers or credential-bearing exceptions.
                audit['error_body']=exc.read(4096).decode(errors='replace').replace(key,'[REDACTED]')
            audit['elapsed_seconds']=time.perf_counter()-start
            raise GenerationFailed(type(exc).__name__,audit) from None
