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

# Framework's generic standard-model narrative uses different type semantics.
# Keep wire contract exactly the same, replace only human-readable details.
from fastapi.responses import JSONResponse
import json
@app.middleware('http')
async def eml_details(request, call_next):
    path=request.url.path
    if path in ('/values','/compute_batch'):
        q=request.query_params
        try:
            if int(q.get('pair','1')) not in (1,3,4) or int(q.get('day','1')) not in (0,1):
                raise ValueError('EML pair must be 1/3/4 and day 0/1')
            mode,direction,p=model.parse_params(q.get('type','0'),q.get('var','0'),q.get('param','0'))
            if mode not in model.CFG['cache']['types_range']: raise ValueError('EML type not enabled in config')
        except (ValueError,TypeError) as e:
            return JSONResponse({'status':'error','error':str(e),'payLoad':{}})
    response=await call_next(request)
    if path not in ('/','/values') or 'application/json' not in response.headers.get('content-type',''):
        return response
    body=b''.join([part async for part in response.body_iterator])
    headers={k:v for k,v in response.headers.items() if k.lower() not in ('content-length','content-type')}
    try: data=json.loads(body)
    except (TypeError,ValueError):
        from starlette.responses import Response
        return Response(body,status_code=response.status_code,headers=headers,media_type=response.headers.get('content-type'))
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
        values=data['payLoad']; q=request.query_params
        if not model.USE_EML_VALUES:
            data['details']=['EML: выключен. Исходные факторы MQL без обучения EML; var/param не влияют на результат.']
            return JSONResponse(data,status_code=response.status_code,headers=headers)
        direction='прямое' if q.get('var','0')=='0' else 'обратное'
        details=[f'EML: {direction} обучение; type={q.get("type","0")}; param={q.get("param") or "0"}.',
                 'Выходы отдельных нейронов M_i × (K_i x_i + Σ L_ij x_j); это входы Brain, не итоговый прогноз.']
        if values:
            top=sorted(values.items(),key=lambda kv:(-abs(float(kv[1])),kv[0]))[:10]
            details.extend(f'{k}: {float(v):+.8g}' for k,v in top)
            details.append(f'Сумма выходов EML: {sum(map(float,values.values())):+.8g}; NeuralNet обучается отдельно.')
        else: details.append('Нет ненулевых преобразованных факторов для данной даты.')
        data['details']=details
    return JSONResponse(data,status_code=response.status_code,headers=headers)

if __name__=='__main__':
    import uvicorn
    uvicorn.run('server:app',host='0.0.0.0',port=int(os.getenv('PORT','8965')),reload=False)
