"""Audit saved traces without importing the resource implementation."""
import argparse
from collections import Counter
import json
from pathlib import Path

def verify(path):
    data=json.loads(path.read_text())
    records=data['records']; ttl=data['ttl']; rounds=data['concurrency_rounds']
    assert len(records)==16+3*rounds
    per_case=Counter()
    for row in records:
        case,p=row['case'],row['policy']; per_case[case,p]+=1
        trace=row['trace']; final=row['final']
        assert [e['t'] for e in trace]==sorted(e['t'] for e in trace)
        admitted={}
        terminal={}
        live=None
        successes=[]
        for e in trace:
            kind=e['event']; op=e.get('op')
            if kind=='admit':
                assert op not in admitted
                assert live is None, ('overlapping registry generations',case,p)
                admitted[op]=e['t']; live=op
            elif kind=='terminal':
                assert op in admitted and op not in terminal
                terminal[op]=(e['t'],e['state'])
                if e['state']=='succeeded': successes.append(op)
                if p=='completion':
                    assert e['deadline']==e['t']+ttl
            elif kind=='expire':
                assert op==live
                if p=='completion':
                    assert op in terminal, ('pending expiry',case)
                    assert e['t']>=terminal[op][0]+ttl
                    assert e['deadline']==terminal[op][0]+ttl
                live=None
            elif kind=='retry':
                assert op==live
                if e['status']==409: assert op not in terminal
                if e['status']==201: assert terminal[op][1]=='succeeded'
                if e['status']==410: assert terminal[op][1]=='cancelled'
        assert sorted(successes)==final['effect_operations']
        assert len(successes)==final['effects']
        assert len(admitted)==final['admissions']
        if p=='completion':
            # Multiple effects are expected only if a new generation is
            # admitted after the first completed generation actually expires.
            if len(successes)>1:
                assert case in ('expiry-boundary','delayed-arrival')
                a,b=successes
                assert admitted[b]>=terminal[a][0]+ttl
            if case=='concurrent-retries':
                assert final['effects']==1 and final['admissions']==1
                assert Counter(e['status'] for e in trace if e['event']=='retry')=={409:8,201:8}
        if case=='concurrent-retries' and p!='completion':
            assert final['effects']==2 and final['admissions']==2
    assert all(per_case['concurrent-retries',p]==rounds for p in ('admission','response','completion'))
    print(f'PASS: audited {len(records)} traces; lifecycle deadlines, registry generations, terminal states and effect counts consistent.')
if __name__=='__main__':
    a=argparse.ArgumentParser(); a.add_argument('path',type=Path,nargs='?',default=Path('results/retention.json'))
    verify(a.parse_args().path)
