"""Universal post-decision pipeline, independent of the model/core language."""
from .contracts import EvidenceError, digest, number
from .narrative import build_claims, fallback, prompt, render_plan, PROMPT_VERSION


def retryable(error):
    from .transport import Busy
    from urllib.error import URLError,HTTPError
    seen=set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        if isinstance(error,HTTPError):return error.code==429 or error.code>=500
        if isinstance(error,(Busy,TimeoutError,ConnectionError,URLError)):return True
        error=error.__cause__
    return False


def prepare(evidence):
    claims=build_claims(evidence)
    return claims,prompt(evidence['signal'],claims)


def generate(evidence, transport=None, *, editorial=True):
    """Called exclusively by an off-path worker, never from /values or Details."""
    invalid_reason='no_final_direction'
    try:
        final=number(evidence['signal']['score'])
        from .narrative import heading
        heading(evidence['signal'])
    except (ValueError,TypeError,KeyError):final=0;invalid_reason='invalid_signal'
    if not final:
        return {'schema':'brain-analytical-comment-v1','signal':evidence.get('signal',{}),
                'evidence_sha256':digest(evidence),'evidence':evidence,'mode':'withheld','text':'',
                'validation':{'accepted':False,'reason':invalid_reason},'llm':None,'claims':[],
                'prompt_version':PROMPT_VERSION}
    preparation_error=None
    try:claims,request=prepare(evidence)
    except (ValueError,TypeError,KeyError,AttributeError) as exc:
        claims=[];request=None;preparation_error=type(exc).__name__
    result={'schema':'brain-analytical-comment-v1','signal':evidence['signal'],
            'evidence_sha256':digest(evidence),'prompt_version':PROMPT_VERSION,
            'evidence':evidence,'claims':claims,'mode':'deterministic',
            'text':fallback(evidence['signal'],claims),
            'validation':{'accepted':True,'reason':'verified_fallback'},'llm':None}
    if preparation_error:result['validation']['preparation_error']=preparation_error
    if transport is None:return result
    if getattr(transport,'purpose',None)=='analyst':
        from .analyst import generate as analyze
        try:return analyze(evidence,transport)
        except Exception as exc:
            result['validation']={'accepted':False,'reason':type(exc).__name__,'fallback_used':True}
            if hasattr(exc,'receipt'):result['llm']=exc.receipt
            return result
    if editorial:
        from .editorial import edit, VERSION
        try:
            text,receipt=edit(evidence,transport)
            result.update(text=text,mode='llm_hybrid_editor',llm=receipt,prompt_version=VERSION,
                          validation={'accepted':True,'reason':'scope_numeric_visibility_and_semantic_checks'})
        except Exception as exc:
            result['validation']={'accepted':False,'reason':type(exc).__name__,'fallback_used':True}
            result['retryable']=retryable(exc)
            if hasattr(exc,'receipt'):result['llm']=exc.receipt
        return result
    if not claims:return result
    try:
        plan,receipt=transport.generate(request)
        text=render_plan(evidence['signal'],claims,plan)
        result.update(text=text,mode='llm_grounded_plan',llm=receipt,
                      validation={'accepted':True,'reason':'all_rendered_claims_bound','plan':plan})
    except Exception as exc:
        # Diagnostics are internal. The public text never contains error messages.
        result['validation']={'accepted':False,'reason':type(exc).__name__,'fallback_used':True}
    return result
