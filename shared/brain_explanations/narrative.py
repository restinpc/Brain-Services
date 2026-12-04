"""Grounded discourse planning: no unverifiable free prose reaches the public.

The LLM chooses content/order/paragraphs/approved linguistic alternatives. Facts,
subjects, populations, roles, numbers and units stay bound to the evidence.
Unknown semantic descriptions yield a neutral calculated-signal notice.
"""
import json
import re
from .contracts import EvidenceError, digest, number, russian_text, utc

PROMPT_VERSION = 'brain-analyst-claims-v1'
CONNECTORS = {'': '', 'contrast': 'Однако ', 'addition': 'Дополнительно ', 'context': 'На этом фоне '}


def fmt(value):
    return ('%+.4f' % number(value)).rstrip('0').rstrip('.').replace('.', ',')


def heading(signal):
    instrument = signal.get('instrument','')
    if not re.fullmatch(r'[A-Z0-9]{2,12}/[A-Z0-9]{2,12}',instrument):
        raise EvidenceError('invalid instrument')
    score = number(signal['score'])
    if not score:
        return 'Мой расчётный сигнал по '+instrument+' — без выбранного направления.'
    return 'Мой расчётный сигнал — '+('покупка' if score>0 else 'продажа')+' '+instrument+'.'


def add_claim(claims, subject, role, variants, evidence_refs):
    key = digest([subject,role,variants,evidence_refs])
    claims.append({'id':key, 'subject_ref':subject, 'role':role,
                   'variants':variants, 'evidence_refs':evidence_refs})


def build_claims(evidence):
    signal = evidence['signal']; cutoff = min(utc(signal['decision_at']),utc(signal.get('evidence_cutoff',signal['decision_at'])))
    claims = []; components = evidence.get('components',[])
    if not evidence.get('trace_reconciled'):
        return claims
    for component in components:
        if component.get('lineage_status')!='verified':
            continue
        descriptions = []
        for feature in component.get('features',[]):
            label = russian_text(feature.get('description_ru'))
            # A provider may not pass LLM-generated text off as authoritative metadata.
            if not label or feature.get('semantic_status') not in ('source_owned','verified_catalog'):
                break
            descriptions.append(label.rstrip('.'))
        else:
            if not descriptions:
                continue
            subject = component['subject_ref']
            phrase = '; '.join(descriptions)
            support = number(component['contribution'])*number(signal['score'])>0
            if component.get('joint'):
                variants = [f'В моём расчёте {"в пользу выбранного направления" if support else "против выбранного направления"} действовало сочетание: {phrase}.',
                            f'Сочетание «{phrase}» {"поддержало расчётное направление" if support else "противостояло итоговому направлению"}.']
            else:
                variants = [f'В расчёте {"поддержала выбранное направление" if support else "действовала в противоположную сторону"} историческая ассоциация: {phrase}.',
                            f'Среди значимых оснований моего расчёта — {phrase}; эта ассоциация {"поддержала итоговый сигнал" if support else "действовала против итогового сигнала"}.']
            add_claim(claims,subject,'decision_support' if support else 'decision_opposition',variants,[component['evidence_ref']])
            for example in component.get('examples',[])[:2]:
                summary = russian_text(example.get('description_ru'))
                if summary and example.get('semantic_status') in ('source_owned','verified_catalog') and utc(example['available_at'])<=cutoff and utc(example['event_at'])<=cutoff:
                    # Individual examples NEVER become the population of a group count.
                    text = f'Один из исторических примеров этого сочетания публикаций: {summary.rstrip(".")}.'
                    add_claim(claims,subject,'illustration',[text],[example['source_ref']])
            for history in component.get('history',[]):
                exact = history.get('subject_ref')==subject and history.get('fidelity')=='exact_predicate'
                population = (component.get('population_ref') and history.get('subject_ref')==component['population_ref']
                              and history.get('fidelity')=='exact_source_predicate'
                              and history.get('role')=='retrospective_replay')
                if not (exact or population):
                    continue
                if utc(history['cutoff'])>cutoff or utc(history['latest_outcome_at'])>cutoff:
                    continue
                if history['role'] not in ('training_observations','retrospective_replay','heldout_validation'):
                    continue
                if history.get('objective')!='price_return':
                    continue  # Extremum training labels are not market-return win counts.
                if history['role']=='heldout_validation' and not history.get('holdout_certificate'):
                    continue
                n,up,down,flat = [int(history[k]) for k in ('n','up','down','flat')]
                if n<=0 or min(up,down,flat)<0 or n!=up+down+flat:
                    continue
                name = {'training_observations':'В сохранённых обучающих наблюдениях', 'retrospective_replay':'В отдельной ретроспективной проверке', 'heldout_validation':'На заранее отложенной истории'}[history['role']]
                hours = int(history['horizon_hours'])
                if hours not in (1,3,6,12,24):
                    continue
                population_name = 'сопоставимых групп исходных событий' if population else 'этого сочетания'
                text = f'{name} для {population_name} найдено {n} совпадений: через {hours} ч рост наблюдался в {up}, снижение — в {down}, отсутствие изменения — в {flat} случаях. Среднее изменение составило {fmt(history["mean_pct"])}%, медиана — {fmt(history["median_pct"])}%.'
                if history.get('unavailable_at_entry',0):
                    text += ' Это описание исторических совпадений, а не проверка возможности совершить сделки в те моменты.'
                if n<30:
                    text += ' Выборка невелика, поэтому я не считаю её достаточным подтверждением устойчивой закономерности.'
                add_claim(claims,subject,'historical_statistics',[text],[history['evidence_ref']])
    # Market context cannot produce an explanation when no actual model basis survived.
    if not any(c['role'].startswith('decision_') for c in claims):
        return []
    for item in evidence.get('market_context',[])[:2]:
        if item.get('kind')!='price_markout' or not item.get('available_at') or utc(item['available_at'])>cutoff or utc(item['end_at'])>cutoff:
            continue
        hours = int(item['hours'])
        if hours not in (1,3,6,12,24):
            continue
        text = f'За {hours} ч до сигнала цена {signal["instrument"]} изменилась на {fmt(item["change_pct"])}%. Это сопутствующий рыночный фон.'
        add_claim(claims,item['subject_ref'],'market_context',[text],[item['evidence_ref']])
    return claims


def fallback(signal, claims):
    chosen=[]; seen=set()
    # Preserve opposition, then historical data, examples and optional background.
    for role in ('decision_support','decision_opposition','illustration','historical_statistics','market_context'):
        candidates=[c for c in claims if c['role']==role]
        for c in candidates[:2 if role=='historical_statistics' else 1]:
            if c['id'] not in seen:
                chosen.append(c['variants'][0]); seen.add(c['id'])
    return heading(signal)+ ('\n\n'+'\n\n'.join(chosen) if chosen else '')


def prompt(signal, claims):
    return {'version':PROMPT_VERSION, 'system':
        'Ты — редактор аналитики алгоритмического трейдера. Решение уже принято. '
        'Составь естественный комментарий от первого лица, выбрав смысловые блоки и варианты формулировок. '
        'Данные модели важнее котировок. Сохрани значимое противоположное влияние и исторические реакции. '
        'Не переноси статистику между субъектами. Примеры не равны всей выборке. '
        'Верни только JSON {"paragraphs":[{"items":[{"claim_id":"...","variant":0,"connector":""}]}]}. '
        'Допустимые connector: пустая строка, contrast, addition, context. Не создавай новых утверждений.',
        'input':{'signal_heading':heading(signal),'claims':claims}}


def render_plan(signal, claims, plan):
    if not isinstance(plan,dict) or set(plan)!={'paragraphs'} or not isinstance(plan['paragraphs'],list) or not 1<=len(plan['paragraphs'])<=8:
        raise EvidenceError('invalid LLM discourse plan')
    known={c['id']:c for c in claims};used=set();roles=[];paragraphs=[]
    for p in plan['paragraphs']:
        if not isinstance(p,dict) or set(p)!={'items'} or not isinstance(p['items'],list) or not 1<=len(p['items'])<=4:
            raise EvidenceError('invalid paragraph')
        sentences=[]
        for item in p['items']:
            if not isinstance(item,dict) or set(item)!={'claim_id','variant','connector'}:
                raise EvidenceError('free prose not permitted')
            key=item['claim_id'];variant=item['variant'];connector=item['connector']
            if not isinstance(key,str) or not isinstance(connector,str) or key not in known or key in used or type(variant) is not int or not 0<=variant<len(known[key]['variants']) or connector not in CONNECTORS:
                raise EvidenceError('unsupported claim or variant')
            used.add(key);c=known[key];roles.append(c['role'])
            text=c['variants'][variant]
            if connector:
                text=CONNECTORS[connector]+text[0].lower()+text[1:]
            sentences.append(text)
        paragraphs.append(' '.join(sentences))
    if not roles or not roles[0].startswith('decision_'):
        raise EvidenceError('market context cannot lead the reasoning')
    if any(c['role']=='decision_opposition' for c in claims) and 'decision_opposition' not in roles:
        raise EvidenceError('opposition omitted')
    if any(c['role']=='historical_statistics' for c in claims) and 'historical_statistics' not in roles:
        raise EvidenceError('available history omitted')
    return heading(signal)+'\n\n'+'\n\n'.join(paragraphs)
