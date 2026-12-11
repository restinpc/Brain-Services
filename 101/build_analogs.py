"""Offline only: build bounded causal analogue index from verified V2 contexts.

Usage (no DB writes):
  MODEL100_CANONICAL_READER=... MODEL100_SCHEMA_FILE=... \
  python build_analogs.py --cutoffs cutoffs_utc.txt --out model100_analogs.jsonl.gz
cutoffs_utc.txt: sorted SQL cutoff timestamps from one version and mode.
"""
from __future__ import annotations
import argparse
from pathlib import Path
from model100_core import utc, ContractError
from model100_store import read_context
from model100_analogs import build_from_contexts, save_index


def checked_contexts(path:Path):
    last=None
    with Path(path).open(encoding='utf8') as inp:
        for line in inp:
            line=line.strip()
            if not line or line.startswith('#'):continue
            at=utc(line)
            if last is not None and at<=last:
                raise ContractError('CUTOFF_LIST_NOT_STRICTLY_INCREASING')
            yield read_context(at)
            last=at


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cutoffs',type=Path,required=True)
    parser.add_argument('--out',type=Path,required=True)
    args=parser.parse_args()
    idx=build_from_contexts(checked_contexts(args.cutoffs))
    print(save_index(idx,args.out))

if __name__=='__main__':main()
