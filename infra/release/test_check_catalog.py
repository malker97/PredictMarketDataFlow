import contextlib
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import check_catalog as check
from test_stop_for_release import RUN, MD_INV, VD, state

PRODUCER='a'*32
NOW=1_000_100


def fixture(root):
    synced={'sync_state':{'kind':'synced','last_verified_hash':'a'*40},'timestamp':'100','calculated_hash':'a'*40,'last_verified_hash':'a'*40,'recovery_incarnation':1,'recovery_revision':2}
    gate={'schema_version':1,'source':check.SOURCE,'producer_instance_id':PRODUCER,'published_at_ms':NOW-10,'state':'ready','writers_healthy':True,'global_invalidation_epoch':0,'raw_gap_epoch':0}
    catalog={'schema_version':2,'source':check.SOURCE,'published_at_ms':NOW-10,'markets':[{'condition_id':'condition','outcomes':[{'asset_id':'123','label':'yes'}]}]}
    raw={'run_id':PRODUCER,'base_path':str(root/'crypto-hourly.jsonl'),'index_path':str(root/'crypto-hourly.jsonl.index.jsonl'),'accepted_record_id':3,'persisted_record_id':3,'ingress_started_seq':4,'ingress_completed_seq':4,'gap_epoch':0,'writer_alive':True}
    evidence={'schema_version':1,'view_version':4,'asset_id':'123','condition_id':'condition','published_at_ms':NOW-10,'timestamp':'100','last_verified_hash':'a'*40,'producer_instance_id':PRODUCER,'global_invalidation_epoch':0,'recovery_token':{'incarnation':1,'revision':2},'ingress_fence':{'started_at_ms':NOW-11,'ingress_seq':4},
              'lineage':{'status':{'kind':'complete'},'lineage_truncated':False,'run_id':PRODUCER,'connection_generation':1,'root_causal_seq':3,'tail_causal_seq':5,'root_raw_record_id':1,'tail_raw_record_id':3,'max_raw_record_id':3,'raw_gap_epoch':0,'root_state':copy.deepcopy(synced),'tail_state':copy.deepcopy(synced)},
              'journal':{'run_id':PRODUCER,'path':str(root/'crypto-hourly.reference-journal-v1.jsonl'),'accepted_causal_seq':5,'persisted_causal_seq':5,'writer_alive':True,'raw':raw}}
    common={'schema_version':2,'view_version':4,'asset_id':'123','condition_id':'condition','published_at_ms':NOW-10,'timestamp':'100','last_verified_hash':'a'*40,'sync_state':'Synced'}
    top={**common,'best_bid':None,'best_ask':None};snapshot={**common,'bids':[],'asks':[],'verified_ws_hash_chain':[]}
    comparison={'outcome':{'asset_id':'123','verdict':'EXACT'},'view_reference_producer_instance_id':PRODUCER,'view_reference_root_causal_seq':3}
    return gate,catalog,[top,snapshot,evidence,f'7:4:{PRODUCER}'],comparison


def encoded(documents):
    return [json.dumps(value) if isinstance(value,dict) else value for value in documents]


# Verbatim materialized anchor from the real T1.4d target producer artifact:
# data/maintenance-20260922/T1.4d-native/pm-ws-book-proof-41878-1790101624895-0/fixture.json
# Kept inline so the ignored prototype tests remain portable to the isolated Linux test directory.
TARGET_ANCHOR = json.loads(r'''{
  "top": {
    "asset_id": "asset-yes",
    "best_ask": {
      "price": "0.7",
      "size": "9.5"
    },
    "best_bid": {
      "price": "0.4",
      "size": "15.5"
    },
    "condition_id": "condition-a",
    "dirty_for_ms": null,
    "last_verified_hash": "746f9fb04ab5aa1dc8bd75f5a939def90c23f29c",
    "published_at_ms": 1790101625050,
    "schema_version": 2,
    "spread": "0.3",
    "sync_reason": null,
    "sync_state": "Synced",
    "timestamp": "1790101623937",
    "view_version": 14
  },
  "snapshot": {
    "asks": [
      {
        "price": "0.7",
        "size": "9.5"
      },
      {
        "price": "0.8",
        "size": "30"
      }
    ],
    "asset_id": "asset-yes",
    "bids": [
      {
        "price": "0.4",
        "size": "15.5"
      },
      {
        "price": "0.1",
        "size": "20"
      }
    ],
    "condition_id": "condition-a",
    "last_verified_hash": "746f9fb04ab5aa1dc8bd75f5a939def90c23f29c",
    "published_at_ms": 1790101625050,
    "schema_version": 2,
    "sync_state": "Synced",
    "timestamp": "1790101623937",
    "verified_ws_hash_chain": [],
    "view_version": 14
  },
  "evidence": {
    "asset_id": "asset-yes",
    "condition_id": "condition-a",
    "global_invalidation_epoch": 3,
    "ingress_fence": {
      "ingress_seq": 2,
      "started_at_ms": 1790101625049
    },
    "journal": {
      "accepted_causal_seq": 17,
      "path": "/Users/zhengmao/Documents/polymarket/data/maintenance-20260922/T1.4d-native/pm-ws-book-proof-41878-1790101624895-0/test-source.reference-journal-v1.jsonl",
      "persisted_causal_seq": 17,
      "raw": {
        "accepted_record_id": 6,
        "base_path": "/Users/zhengmao/Documents/polymarket/data/maintenance-20260922/T1.4d-native/pm-ws-book-proof-41878-1790101624895-0/test-source.jsonl",
        "gap_epoch": 0,
        "index_path": "/Users/zhengmao/Documents/polymarket/data/maintenance-20260922/T1.4d-native/pm-ws-book-proof-41878-1790101624895-0/test-source.jsonl.index.jsonl",
        "ingress_completed_seq": 2,
        "ingress_started_seq": 2,
        "persisted_record_id": 6,
        "run_id": "test-marketdata-1",
        "writer_alive": true
      },
      "run_id": "test-marketdata-1",
      "writer_alive": true
    },
    "last_verified_hash": "746f9fb04ab5aa1dc8bd75f5a939def90c23f29c",
    "lineage": {
      "connection_generation": 3,
      "lineage_truncated": false,
      "max_raw_record_id": 6,
      "raw_gap_epoch": 0,
      "replay_dependency": {
        "min_raw_record_id": 1,
        "origin_causal_seq": 2
      },
      "root_causal_seq": 15,
      "root_input": {
        "causal_seq": 15,
        "kind": "journal_commit"
      },
      "root_raw_record_id": null,
      "root_state": {
        "calculated_hash": "90e3288a14c4d0a12ffaba32fbc3df4df1fa3e91",
        "last_verified_hash": "90e3288a14c4d0a12ffaba32fbc3df4df1fa3e91",
        "recovery_incarnation": 2,
        "recovery_revision": 6,
        "sync_state": {
          "kind": "synced",
          "last_verified_hash": "90e3288a14c4d0a12ffaba32fbc3df4df1fa3e91"
        },
        "timestamp": "1790101623935"
      },
      "run_id": "test-marketdata-1",
      "status": {
        "kind": "complete"
      },
      "tail_causal_seq": 17,
      "tail_raw_record_id": 6,
      "tail_state": {
        "calculated_hash": "746f9fb04ab5aa1dc8bd75f5a939def90c23f29c",
        "last_verified_hash": "746f9fb04ab5aa1dc8bd75f5a939def90c23f29c",
        "recovery_incarnation": 2,
        "recovery_revision": 6,
        "sync_state": {
          "kind": "synced",
          "last_verified_hash": "746f9fb04ab5aa1dc8bd75f5a939def90c23f29c"
        },
        "timestamp": "1790101623937"
      }
    },
    "producer_instance_id": "test-marketdata-1",
    "published_at_ms": 1790101625050,
    "recovery_token": {
      "incarnation": 2,
      "revision": 6
    },
    "schema_version": 1,
    "timestamp": "1790101623937",
    "view_version": 14
  }
}''')


def target_ready_inputs():
    anchor=copy.deepcopy(TARGET_ANCHOR)
    evidence=anchor['evidence']
    producer=evidence['producer_instance_id']
    before={'epoch':7,'gate':{'producer_instance_id':producer,
        'global_invalidation_epoch':evidence['global_invalidation_epoch'],
        'raw_gap_epoch':evidence['lineage']['raw_gap_epoch']}}
    documents=[anchor['top'],anchor['snapshot'],evidence,f"7:{evidence['view_version']}:{producer}"]
    comparison={'view_reference_producer_instance_id':producer,
        'view_reference_root_causal_seq':evidence['lineage']['root_causal_seq']}
    return documents,comparison,before,evidence['published_at_ms']+1


# Real standalone TargetFrame root and self-contained book, before later main-WS input.
# Producer test asserts is_journal_only() at this exact root; its eventual proof anchor has
# already advanced to a mixed dependency. Publication/lifecycle below are a local mock envelope.
STANDALONE_TARGET_ROOT = json.loads(r'''{
  "causal_seq": 6,
  "mutation_started_at_ms": 1790102814515,
  "connection_generation": 1,
  "after": {
    "sync_state": {
      "kind": "synced",
      "last_verified_hash": "c21e673b143ea1e2fa7be0cb65f2b6bfadc29d14"
    },
    "timestamp": "1790102813513",
    "calculated_hash": "c21e673b143ea1e2fa7be0cb65f2b6bfadc29d14",
    "last_verified_hash": "c21e673b143ea1e2fa7be0cb65f2b6bfadc29d14",
    "recovery_incarnation": 1,
    "recovery_revision": 5
  },
  "book": {
    "asks": [
      {
        "price": "0.7",
        "size": "9.5"
      },
      {
        "price": "0.8",
        "size": "30"
      }
    ],
    "asset_id": "asset-yes",
    "bids": [
      {
        "price": "0.4",
        "size": "12.5"
      },
      {
        "price": "0.1",
        "size": "20"
      }
    ],
    "event_type": "book",
    "hash": "c21e673b143ea1e2fa7be0cb65f2b6bfadc29d14",
    "last_trade_price": "0.5",
    "market": "condition-a",
    "min_order_size": "5",
    "neg_risk": false,
    "tick_size": "0.01",
    "timestamp": "1790102813513"
  }
}''')


def journal_only_ready_inputs():
    documents,comparison,before,_=target_ready_inputs()
    root=STANDALONE_TARGET_ROOT
    evidence=documents[2]
    state=copy.deepcopy(root['after'])
    for document in documents[:3]:
        document['timestamp']=state['timestamp']
        document['last_verified_hash']=state['last_verified_hash']
        document['published_at_ms']=root['mutation_started_at_ms']+1
    documents[1]['bids']=copy.deepcopy(root['book']['bids'])
    documents[1]['asks']=copy.deepcopy(root['book']['asks'])
    documents[1]['verified_ws_hash_chain']=[]
    documents[0]['best_bid']=copy.deepcopy(documents[1]['bids'][0])
    documents[0]['best_ask']=copy.deepcopy(documents[1]['asks'][0])
    evidence['recovery_token']={'incarnation':state['recovery_incarnation'],'revision':state['recovery_revision']}
    evidence['lineage'].update(root_causal_seq=root['causal_seq'],tail_causal_seq=root['causal_seq'],
        root_input={'kind':'journal_commit','causal_seq':root['causal_seq']},
        replay_dependency={'origin_causal_seq':root['causal_seq'],'min_raw_record_id':None},
        root_raw_record_id=None,tail_raw_record_id=None,max_raw_record_id=None,
        connection_generation=root['connection_generation'],root_state=copy.deepcopy(state),tail_state=copy.deepcopy(state))
    evidence['journal']['accepted_causal_seq']=evidence['journal']['persisted_causal_seq']=root['causal_seq']
    evidence['journal']['raw']['accepted_record_id']=evidence['journal']['raw']['persisted_record_id']=1
    evidence['ingress_fence']['started_at_ms']=evidence['published_at_ms']
    comparison['view_reference_root_causal_seq']=root['causal_seq']
    return documents,comparison,before,evidence['published_at_ms']+1


class CatalogTests(unittest.TestCase):
    def test_live_document_invariants_reject_old_or_incomplete_root(self):
        with tempfile.TemporaryDirectory() as raw:
            gate,catalog,documents,comparison=fixture(Path(raw))
            before={'gate':gate,'epoch':7,'catalog':catalog}
            self.assertIsNotNone(check.asset_ready('123','condition',encoded(documents),comparison,before,NOW,150_000))
            mutations=[lambda d: d.__setitem__(2,None),
                       lambda d:d[2].__setitem__('producer_instance_id','b'*32),
                       lambda d:d[2]['lineage'].__setitem__('root_causal_seq',0),
                       lambda d:d[2]['lineage'].__setitem__('root_causal_seq',3.0),
                       lambda d:d[2]['lineage'].__setitem__('lineage_truncated',True),
                       lambda d:d[2]['lineage'].__setitem__('status',{'kind':'incomplete'}),
                       lambda d:d[0].__setitem__('view_version',5),
                       lambda d:d[2]['journal']['raw'].__setitem__('writer_alive',False),
                       lambda d:d[2]['journal']['raw'].__setitem__('persisted_record_id',2),
                       lambda d:d[2]['journal']['raw'].__setitem__('ingress_completed_seq',3),
                       lambda d:d.__setitem__(3,f'8:4:{PRODUCER}')]
            for mutate in mutations:
                values=copy.deepcopy(documents);mutate(values)
                with self.subTest(values=values), self.assertRaises(RuntimeError):
                    check.asset_ready('123','condition',encoded(values),comparison,before,NOW,150_000)
            for value in (None,0,True,4):
                changed={**comparison,'view_reference_root_causal_seq':value}
                with self.assertRaises(RuntimeError):check.asset_ready('123','condition',encoded(documents),changed,before,NOW,150_000)

    def test_real_target_anchor_accepts_native_root_and_optional_raw_tail(self):
        documents,comparison,before,at=target_ready_inputs()
        evidence=documents[2]
        self.assertEqual(evidence['lineage']['root_input'],{'kind':'journal_commit','causal_seq':15})
        self.assertIsNone(evidence['lineage']['root_raw_record_id'])
        self.assertIsNotNone(check.asset_ready(evidence['asset_id'],evidence['condition_id'],encoded(documents),comparison,before,at,150_000))
        # A journal-native root/last operation need not have a raw receipt. The real prior
        # main-raw dependency [1,6] remains concrete; no zero or borrowed root ID is invented.
        evidence['lineage']['tail_raw_record_id']=None
        self.assertIsNotNone(check.asset_ready(evidence['asset_id'],evidence['condition_id'],encoded(documents),comparison,before,at,150_000))
        self.assertIsNone(evidence['lineage']['root_raw_record_id'])
        self.assertIsNone(evidence['lineage']['tail_raw_record_id'])

    def test_native_input_dependency_tampering_and_unknown_kinds_fail_closed(self):
        mutations=[
            lambda l:l.pop('root_input'), lambda l:l.pop('replay_dependency'),
            lambda l:l.__setitem__('root_input',None), lambda l:l.__setitem__('replay_dependency',None),
            lambda l:l['root_input'].__setitem__('kind','future_kind'),
            lambda l:l['root_input'].__setitem__('causal_seq',14),
            lambda l:l['root_input'].__setitem__('causal_seq',15.0),
            lambda l:l['root_input'].__setitem__('raw_record_id',1),
            lambda l:l.__setitem__('root_raw_record_id',0),
            lambda l:l.__setitem__('root_raw_record_id',1),
            lambda l:l.__setitem__('tail_raw_record_id',0),
            lambda l:l.__setitem__('tail_raw_record_id',True),
            lambda l:l.__setitem__('tail_raw_record_id',7),
            lambda l:l.__setitem__('max_raw_record_id',None),
            lambda l:l.__setitem__('max_raw_record_id',7),
            lambda l:l.__setitem__('tail_causal_seq',18),
            lambda l:l['replay_dependency'].__setitem__('origin_causal_seq',16),
            lambda l:l['replay_dependency'].__setitem__('origin_causal_seq',0),
            lambda l:l['replay_dependency'].__setitem__('origin_causal_seq',True),
            lambda l:l['replay_dependency'].__setitem__('min_raw_record_id',None),
            lambda l:l['replay_dependency'].__setitem__('min_raw_record_id',0),
            lambda l:l['replay_dependency'].__setitem__('min_raw_record_id',7),
            lambda l:l['replay_dependency'].__setitem__('min_raw_record_id',1.0),
            lambda l:l['replay_dependency'].__setitem__('unknown',1),
        ]
        for index,mutate in enumerate(mutations):
            documents,comparison,before,at=target_ready_inputs();evidence=documents[2]
            mutate(evidence['lineage'])
            with self.subTest(mutation=index),self.assertRaises(RuntimeError):
                check.asset_ready(evidence['asset_id'],evidence['condition_id'],encoded(documents),comparison,before,at,150_000)

    def test_standalone_journal_only_ready_and_later_main_bounds_share_one_root(self):
        for global_raw in (0,1,19):
            documents,comparison,before,at=journal_only_ready_inputs();evidence=documents[2]
            raw=evidence['journal']['raw'];raw['accepted_record_id']=raw['persisted_record_id']=global_raw
            result=check.asset_ready(evidence['asset_id'],evidence['condition_id'],encoded(documents),comparison,before,at,150_000)
            self.assertIsNone(result['lineage']['root_raw_record_id'])
            self.assertIsNone(result['lineage']['tail_raw_record_id'])
            self.assertIsNone(result['lineage']['max_raw_record_id'])
            self.assertIsNone(result['lineage']['replay_dependency']['min_raw_record_id'])
        # A following main-stream mutation gives real bounds without changing the visible root.
        lineage=evidence['lineage'];root=lineage['root_causal_seq']
        lineage['tail_causal_seq']+=1;lineage['tail_raw_record_id']=20;lineage['max_raw_record_id']=20
        lineage['replay_dependency']['min_raw_record_id']=20
        evidence['journal']['accepted_causal_seq']=evidence['journal']['persisted_causal_seq']=lineage['tail_causal_seq']
        raw['accepted_record_id']=raw['persisted_record_id']=20
        self.assertIsNotNone(check.asset_ready(evidence['asset_id'],evidence['condition_id'],encoded(documents),comparison,before,at,150_000))
        self.assertEqual(lineage['root_input'],{'kind':'journal_commit','causal_seq':root})
        self.assertIsNone(lineage['root_raw_record_id'])

    def test_journal_only_half_empty_wrong_address_and_unstable_writers_fail_closed(self):
        mutations=[
            lambda e:e['lineage']['replay_dependency'].__setitem__('min_raw_record_id',1),
            lambda e:e['lineage'].__setitem__('max_raw_record_id',1),
            lambda e:e['lineage'].__setitem__('max_raw_record_id',0),
            lambda e:e['lineage']['replay_dependency'].__setitem__('min_raw_record_id',0),
            lambda e:e['lineage']['replay_dependency'].__setitem__('origin_causal_seq',5),
            lambda e:e['lineage']['replay_dependency'].__setitem__('origin_causal_seq',6.0),
            lambda e:e['lineage']['root_input'].__setitem__('causal_seq',5),
            lambda e:e['lineage']['root_input'].__setitem__('causal_seq',6.0),
            lambda e:e['lineage'].__setitem__('root_raw_record_id',1),
            lambda e:e['lineage'].__setitem__('root_raw_record_id',0),
            lambda e:e['lineage'].__setitem__('tail_raw_record_id',1),
            lambda e:e['lineage'].__setitem__('tail_raw_record_id',0),
            lambda e:e['lineage'].__setitem__('root_input',{'kind':'main_raw','raw_record_id':1}),
            lambda e:e['journal'].__setitem__('persisted_causal_seq',5),
            lambda e:e['journal']['raw'].__setitem__('persisted_record_id',0),
            lambda e:e['journal']['raw'].__setitem__('ingress_completed_seq',3),
            lambda e:e['journal']['raw'].__setitem__('writer_alive',False),
        ]
        for index,mutate in enumerate(mutations):
            documents,comparison,before,at=journal_only_ready_inputs();evidence=documents[2]
            mutate(evidence)
            with self.subTest(mutation=index),self.assertRaises(RuntimeError):
                check.asset_ready(evidence['asset_id'],evidence['condition_id'],encoded(documents),comparison,before,at,150_000)

    def test_modern_main_raw_address_does_not_impose_raw_arrival_order(self):
        documents,comparison,before,at=target_ready_inputs();evidence=documents[2]
        lineage=evidence['lineage']
        lineage['root_input']={'kind':'main_raw','raw_record_id':4}
        lineage['root_raw_record_id']=4
        lineage['tail_raw_record_id']=2  # Later causal work can consume an earlier received raw.
        self.assertIsNotNone(check.asset_ready(evidence['asset_id'],evidence['condition_id'],encoded(documents),comparison,before,at,150_000))
        for address in ({'kind':'main_raw','raw_record_id':3}, {'kind':'main_raw','raw_record_id':0},
                        {'kind':'main_raw','raw_record_id':4.0}, {'kind':'main_raw','raw_record_id':4,'causal_seq':15}):
            lineage['root_input']=address
            with self.assertRaises(RuntimeError):check.asset_ready(evidence['asset_id'],evidence['condition_id'],encoded(documents),comparison,before,at,150_000)
        lineage['root_input']={'kind':'main_raw','raw_record_id':4}
        lineage['replay_dependency']['min_raw_record_id']=3
        with self.assertRaises(RuntimeError):check.asset_ready(evidence['asset_id'],evidence['condition_id'],encoded(documents),comparison,before,at,150_000)
        lineage.pop('root_input');lineage.pop('replay_dependency')
        with self.assertRaisesRegex(RuntimeError,'legacy'):
            check.asset_ready(evidence['asset_id'],evidence['condition_id'],encoded(documents),comparison,before,at,150_000)

    def test_full_check_accepts_heartbeat_refresh_but_never_claims_reconciliation(self):
        self.run_check()

    def test_gate_or_catalog_change_preserves_failure_evidence(self):
        for changed in ('producer','gap','epoch','catalog'):
            with self.subTest(changed=changed):self.run_check(changed)

    def run_check(self, changed=None):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);gate,catalog,documents,comparison=fixture(root)
            later=copy.deepcopy(gate);later['published_at_ms']+=1
            later_catalog=copy.deepcopy(catalog);later_catalog['published_at_ms']+=1
            epoch='7'
            if changed=='producer':later['producer_instance_id']='b'*32
            if changed=='gap':later['raw_gap_epoch']=1
            if changed=='epoch':epoch='8'
            if changed=='catalog':later_catalog['markets'][0]['outcomes'][0]['asset_id']='456'
            source_calls=0;commands=[]
            source_keys=('pm:v2:producer-epoch:crypto-hourly',
                         'pm:v2:reference-evidence-health:crypto-hourly',
                         'pm:v2:catalog:crypto-hourly')
            asset_keys=('pm:v2:{asset:123}:top', 'pm:v2:{asset:123}:snapshot',
                        'pm:v2:{asset:123}:reference-evidence',
                        'pm:v2:{asset:123}:lifecycle-revision')
            values=dict(zip(asset_keys,encoded(documents)))
            def redis(url,*args):
                nonlocal source_calls
                commands.append(args)
                if args==('ROLE',):return ['master',0,[]]
                if args==('MGET',*source_keys):
                    source_calls+=1
                    values.update(zip(source_keys,('7' if source_calls==1 else epoch,
                                  json.dumps(gate if source_calls==1 else later),
                                  json.dumps(catalog if source_calls==1 else later_catalog))))
                else:
                    self.assertEqual(args,('MGET',*asset_keys))
                return [values.get(key) for key in args[1:]]
            def http(base,path):
                if path.endswith('/health'):
                    return {'source':check.SOURCE,'asset_count':1,'components':{'discovery':{'state':'healthy'},'market_ws':{'connected':'true','subscribed':'true','stable':'true'},'orderbook_validation':{'state':'healthy','dirty':'0','pending':'0','resyncing':'0','synced':'1'}}}
                if path.endswith('/catalog'):return catalog
                return comparison
            states={VD:state(),check.MD_UNIT:state('43',MD_INV),'pm-dashboard.service':state('44','c'*32)}
            output=root/'audit'
            with contextlib.ExitStack() as stack:
                stack.enter_context(patch.object(check,'current_identity',return_value=states))
                stack.enter_context(patch.object(check,'same_running'))
                stack.enter_context(patch.object(check,'owned_producer_files',return_value={'producer_instance_id':PRODUCER}))
                stack.enter_context(patch.object(check,'redis_read',side_effect=redis))
                stack.enter_context(patch.object(check,'http_get',side_effect=http))
                compare=stack.enter_context(patch.object(check,'comparison_gate'))
                stack.enter_context(patch.object(check.time,'time_ns',return_value=NOW*1_000_000))
                if changed:
                    with self.assertRaisesRegex(RuntimeError,'changed during check'):check.check('vm',RUN,MD_INV,output)
                else:
                    result=check.check('vm',RUN,MD_INV,output)
                    self.assertTrue(result['comparison_pass']);self.assertTrue(result['proof_readiness_pass'])
                    self.assertFalse(result['actual_reconciliation_proven'])
                    self.assertEqual(result['reconciliation_coverage'],'not_evaluated')
                compare.assert_called_once_with('123',comparison)
            saved=json.loads((output/'CATALOG.json').read_text())
            self.assertEqual(saved['proof_readiness_pass'],changed is None)
            self.assertTrue((output/'123-comparison.json').is_file())
            self.assertTrue((output/'123-live-documents.json').is_file())
            self.assertEqual(commands,[('ROLE',),('MGET',*source_keys),('MGET',*asset_keys),
                                       ('ROLE',),('MGET',*source_keys)])

    def test_current_producer_requires_files_owned_by_this_md_pid(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw).resolve();_,_,documents,_=fixture(root);evidence=documents[2]
            journal=Path(evidence['journal']['path']);index=Path(evidence['journal']['raw']['index_path'])
            journal.write_text(json.dumps({'run_id':PRODUCER})+'\n');index.write_text('{}\n')
            identities={(p.stat().st_dev,p.stat().st_ino) for p in (journal,index)}
            with patch.object(check,'open_identities',return_value=identities):
                self.assertEqual(check.owned_producer_files(evidence,'43')['producer_instance_id'],PRODUCER)
                journal.write_text(json.dumps({'run_id':'b'*32})+'\n')
                with self.assertRaisesRegex(RuntimeError,'another producer'):check.owned_producer_files(evidence,'43')
            with patch.object(check,'open_identities',return_value=set()):
                with self.assertRaisesRegex(RuntimeError,'does not own'):check.owned_producer_files(evidence,'43')

    def test_empty_catalog_bad_gate_and_mutating_redis_commands_fail_closed(self):
        with self.assertRaises(RuntimeError):check.catalog_membership({'schema_version':2,'source':check.SOURCE,'markets':[]})
        with tempfile.TemporaryDirectory() as raw:
            gate,_,_,_=fixture(Path(raw))
            for field,value in (('state','invalid'),('writers_healthy',False),('published_at_ms',NOW+1),('raw_gap_epoch',True)):
                with self.assertRaises(RuntimeError):check.gate_token({**gate,field:value},NOW,90_000)
        with patch.object(check.subprocess,'run') as run:
            with self.assertRaises(RuntimeError):check.redis_read('redis://127.0.0.1','SET','x','y')
            with self.assertRaises(RuntimeError):check.redis_read('redis://user:secret@127.0.0.1','GET','x')
            run.assert_not_called()

    def test_comparison_gate_reuses_installed_collector(self):
        with patch.object(check.subprocess,'run') as run:
            check.comparison_gate('123',{'outcome':{}})
            self.assertEqual(run.call_args.args[0],[check.COLLECTOR,'--validate-comparison','123'])


if __name__=='__main__':unittest.main()
