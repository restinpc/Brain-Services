"""Uses the actual shared Brain Framework, not a local replacement for NeuralNet."""
import os
import sys
from pathlib import Path
from dotenv import load_dotenv
load_dotenv()
# Set before numpy/numba imports. One model task per service worker.
for key in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','BLIS_NUM_THREADS','NUMBA_NUM_THREADS'):
    os.environ[key]=os.getenv('EML_NUM_THREADS','1')
sys.path.insert(0,str(Path(__file__).resolve().parent.parent/'shared'))
import model
model.FRAMEWORK_OPTIONS=model.tomllib.loads(Path(__file__).with_name('eml_init.toml').read_text(encoding='utf-8')).get('framework',{})
from brain_framework import build_app
app=build_app(model)

# Preserve Model102's wire formatting without BaseHTTPMiddleware's receive
# task groups. Request.is_disconnected can observe the real ASGI socket again.
from fastapi import Request
from fastapi.responses import JSONResponse
from starlette.datastructures import Headers
import json

def eml_details(data,path,q):
    if path=='/' and isinstance(data,dict) and data.get('status')=='ok':
        data.setdefault('metadata',{})['eml_mode']={
            'enabled':model.USE_EML_VALUES,'legacy_ml_enabled':False,
            'backend':model.SETTINGS.get('backend') if model.USE_EML_VALUES else None,
            'algorithm_version':model.MODEL_CACHE_VERSION,
            'availability':model.SETTINGS['availability'],
            'training_bars':model.SETTINGS.get('training_bars') if model.USE_EML_VALUES else None,
            'type':'0=raw; 1=sign (optional, identical for current MQL)',
            'var':'0=forward; 1=reverse','param':'0=positive K/M; 1=positive M; 2=all signed',
        }
    if path=='/values' and isinstance(data,dict) and data.get('status')=='ok' and isinstance(data.get('payLoad'),dict):
        values=data['payLoad']
        if not model.USE_EML_VALUES:
            data['details']=['EML: выключен. Исходные факторы MQL без обучения EML; var/param не влияют на результат.']
            return data
        direction='прямое' if q.get('var','0')=='0' else 'обратное'
        details=[f'EML: {direction} обучение; type={q.get("type","0")}; param={q.get("param") or "0"}.',
                 'Выходы отдельных нейронов M_i × (K_i x_i + Σ L_ij x_j); это входы Brain, не итоговый прогноз.']
        if values:
            top=sorted(values.items(),key=lambda kv:(-abs(float(kv[1])),kv[0]))[:10]
            details.extend(f'{k}: {float(v):+.8g}' for k,v in top)
            details.append(f'Сумма выходов EML: {sum(map(float,values.values())):+.8g}; NeuralNet обучается отдельно.')
        else: details.append('Нет ненулевых преобразованных факторов для данной даты.')
        data['details']=details
    return data


class _EMLDetailsMiddleware:
    def __init__(self,app):
        self.app=app

    async def __call__(self,scope,receive,send):
        if scope['type']!='http':
            return await self.app(scope,receive,send)
        request=Request(scope)
        path=request.url.path
        if path in ('/values','/compute_batch'):
            q=request.query_params
            try:
                if int(q.get('pair','1')) not in (1,3,4) or int(q.get('day','1')) not in (0,1):
                    raise ValueError('EML pair must be 1/3/4 and day 0/1')
                mode,direction,p=model.parse_params(q.get('type','0'),q.get('var','0'),q.get('param','0'))
                if mode not in model.CFG['cache']['types_range']:raise ValueError('EML type not enabled in config')
            except (ValueError,TypeError) as error:
                return await JSONResponse({'status':'error','error':str(error),'payLoad':{}})(scope,receive,send)
        if path not in ('/','/values'):
            return await self.app(scope,receive,send)
        pending=None
        parts=[]
        async def send_details(message):
            nonlocal pending
            if message['type']=='http.response.start':
                if 'application/json' in Headers(raw=message.get('headers',[])).get('content-type',''):
                    pending=message
                    return
            elif message['type']=='http.response.body' and pending is not None:
                parts.append(message.get('body',b''))
                if message.get('more_body',False):return
                body=b''.join(parts)
                try:data=json.loads(body)
                except (TypeError,ValueError):
                    await send(pending)
                    pending=None
                    return await send({'type':'http.response.body','body':body})
                headers={k:v for k,v in Headers(raw=pending.get('headers',[])).items()
                         if k.lower() not in ('content-length','content-type')}
                response=JSONResponse(eml_details(data,path,request.query_params),
                    status_code=pending['status'],headers=headers)
                pending=None
                return await response(scope,receive,send)
            await send(message)
        await self.app(scope,receive,send_details)

app.add_middleware(_EMLDetailsMiddleware)

if __name__=='__main__':
    import uvicorn
    uvicorn.run('server:app',host='0.0.0.0',port=int(os.getenv('PORT','8965')),reload=False)
