"""Read an already executed EML linear path without altering model arrays."""
from collections import defaultdict
from .contracts import EvidenceError,digest,number


def witness(state,document,max_edges=1000000):
    positions={k:i for i,k in enumerate(state.keys)};inputs=document['input'];outputs=document['output']
    rows=defaultdict(list);edges=0
    sparse=hasattr(state.W,'indptr')
    for code,value in inputs.items():
        if code not in positions:continue
        column=positions[code]
        if sparse:
            start,end=int(state.W.indptr[column]),int(state.W.indptr[column+1])
            entries=zip(state.W.indices[start:end],state.W.values[start:end])
        else:
            entries=((i,state.W[i,column]) for i in range(len(state.keys)) if state.W[i,column]!=0)
        for i,weight in entries:
            output=state.keys[int(i)]
            if output not in outputs:continue
            contribution=number(weight)*number(value)*number(state.M[int(i)])
            if not contribution:continue
            edges+=1
            if edges>max_edges:raise EvidenceError('EML witness edge budget')
            rows[output].append({'code':code,'input':number(value),'coefficient':number(weight)*number(state.M[int(i)]),
                                 'transformed_contribution':contribution})
    result={}
    for output,expected in outputs.items():
        contributors=rows.get(output,[]);observed=sum(r['transformed_contribution'] for r in contributors)
        valid=abs(observed-number(expected))<=max(1e-10,abs(number(expected))*1e-10)
        result[output]={'output':expected,'contributors':contributors,'reconciled':valid,
                        'stage':'eml_linear_combination','allocation':'belongs_to_whole_core_component'}
    return result
