import contextlib
import copy
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import finalize_window as finish
from test_stop_for_release import VD, state

NOW_MS = 2_000_000_000_000
MONO_NS = 50_000_000_000_000


def dump(path, value, readonly=False):
    path.write_text(json.dumps(value) + '\n')
    if readonly:
        path.chmod(0o444)


def prepared(parent, *, complete=True, enough_time=True, candidates=0, reconciled=0):
    live = parent / 'live'; live.mkdir()
    start_ms = NOW_MS - finish.DURATION * 1000 - 2000
    run_id = f'{start_ms}-42'
    ended = NOW_MS - 1000 if enough_time else start_ms + finish.DURATION * 1000 - 1
    raw = {'record_type':'summary','report_kind':'PERIODIC','run_id':run_id,'started_at_ms':start_ms,
           'generated_at_ms':NOW_MS-500,'latest_round':{'completed_at_ms':ended,'complete':complete},
           'counts':{'drift':16 if candidates else 0}}
    reference = {'record_type':'reference_fork_summary','report_kind':'PERIODIC','run_id':run_id,
                 'raw_summary_generated_at_ms':raw['generated_at_ms'],'generated_at_ms':NOW_MS-400,
                 'counts':{'candidates':candidates,'reconciled':reconciled,'unresolved':max(0,candidates-reconciled)}}
    dump(live/'validation.jsonl',raw); dump(live/'reference-fork.jsonl',reference)
    states = {VD:state(),finish.MD_UNIT:state('43','a'*32),finish.DB_UNIT:state('44','c'*32)}
    identities = {name:[(live/name).stat().st_dev,(live/name).stat().st_ino] for name in ('validation.jsonl','reference-fork.jsonl')}
    window={'schema_version':1,'window':'vm-canary-4h','profile':'vm','duration_seconds':14400,
            'validator_run_id':run_id,'validator_invocation':states[VD]['InvocationID'],
            'marketdata_invocation':states[finish.MD_UNIT]['InvocationID'],
            'start_ms':start_ms,'bound_at_ms':start_ms+1,
            'start':dt.datetime.fromtimestamp(start_ms//1000,dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
            'release':str(parent/'release'),'file_identity':identities}
    dump(live/'SOAK-WINDOW.json',window,True)
    (live/'SOAK-RUN-ID.txt').write_text(run_id+'\n')
    (live/'SOAK-START.txt').write_text(window['start']+'\n')
    (live/'SOAK-EARLIEST-COMPLETION.txt').write_text('recorded original earliest\n')
    dump(live/'SOAK-MARKETDATA-PROOF.json',{'original_continuity_proof':True})
    dump(live/'SOAK-METRICS-BASELINE.json',{'original_metrics':True})
    (live/'health-log.jsonl').write_bytes(b'{"old_health":true}\n{"partial":')
    arm={'schema_version':1,'kind':'vm_canary_4h_arm','profile':'vm','window_path':str(live/'SOAK-WINDOW.json'),
         'window_sha256':hashlib.sha256((live/'SOAK-WINDOW.json').read_bytes()).hexdigest(),
         'host_boot_id':'boot-1','armed_at_epoch_ms':start_ms+2,
         'armed_at_monotonic_ns':MONO_NS-finish.DURATION*1_000_000_000-1_000_000_000,
         'unit_identity':{name:{key:values[key] for key in finish.IDENTITY_KEYS} for name,values in states.items()}}
    arm_path=parent/'ARM.json';dump(arm_path,arm,True)
    probe={'units':states,'source_files':identities,'binaries':{'captured':'actual mock probe'},
           'helpers':{'soak-verdict.sh':'verified-helper-hash'},'manifest_sha256':'verified-manifest',
           'boot_id':'boot-1','wall_ms':NOW_MS,'monotonic_ns':MONO_NS}
    return live,arm_path,parent/'attempt',probe,arm,window


class FinalizeTests(unittest.TestCase):
    def execute(self, items, *, native='PASS-SO-FAR (reference-fork v2 accepted; raw counters retained)', mutation=None, probes=None, wait=0, child_failure=None):
        live,arm,output,probe,_,_=items
        calls=[]
        def run(name, environment, destination, timeout):
            calls.append((name,dict(environment)))
            self.assertEqual(environment['PATH'],'/usr/sbin:/usr/bin:/sbin:/bin')
            self.assertEqual(environment['SOAK_PROFILE'],'vm')
            if name=='health-snapshot.sh':
                dump(destination/'health-at-capture.jsonl',{'source':'crypto-hourly','continuity':{'continuity_ok':True}})
            else:
                (destination/'SOAK-VERDICT.txt').write_text('RESULT: '+native+'\n')
                if mutation:mutation(live)
            return ({'returncode':1,'timed_out':True,'helper':name} if name == child_failure
                    else {'returncode':0,'timed_out':False,'helper':name})
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.object(finish,'profile_paths',return_value=(live,VD,'pm-soak')))
            collector=stack.enter_context(patch.object(finish,'collect_probe',side_effect=probes or [copy.deepcopy(probe),copy.deepcopy(probe)]))
            stack.enter_context(patch.object(finish,'run_child',side_effect=run))
            stack.enter_context(patch.object(finish.time,'time_ns',return_value=NOW_MS*1_000_000))
            stack.enter_context(patch.object(finish.time,'monotonic_ns',return_value=MONO_NS))
            stack.enter_context(patch.object(finish.time,'monotonic',return_value=MONO_NS/1_000_000_000))
            report=finish.finalize(arm,output,wait)
        self.assertTrue((output/'FINAL.json').is_file())
        self.assertEqual((output/'MANIFEST.txt').read_bytes(),(output/'MANIFEST.sha256').read_bytes())
        return report,calls,collector.call_count

    def test_real_clock_gate_and_full_native_preserve_uncovered_zero_candidates(self):
        with tempfile.TemporaryDirectory() as raw:
            items=prepared(Path(raw).resolve());before={p.name:p.read_bytes() for p in items[0].iterdir()}
            report,calls,probes=self.execute(items)
            self.assertEqual(report['result'],'NATIVE_WINDOW_PASS')
            self.assertEqual(report['scope'],'native_window_only')
            self.assertIs(report['complete_canary_acceptance_pending'],True)
            self.assertEqual(report['proof_coverage'],'uncovered_zero_reconciliations')
            self.assertFalse(report['actual_reconciliation_observed'])
            self.assertEqual([name for name,_ in calls],['health-snapshot.sh','soak-verdict.sh'])
            self.assertEqual(probes,2)
            self.assertEqual((items[2]/'health-history.jsonl').read_bytes(),b'{"old_health":true}\n')
            self.assertEqual(before,{p.name:p.read_bytes() for p in items[0].iterdir()})

    def test_environment_contamination_is_removed_for_helpers_and_real_probes(self):
        with tempfile.TemporaryDirectory() as raw:
            items=prepared(Path(raw).resolve())
            poisoned={'SOAK_CRYPTO_STATUS':'fake-active','SOAK_VALIDATOR_MAIN_PID':'999',
                      'SOAK_MARKETDATA_PROOF_JSON_OVERRIDE':'{}','SOAK_JOURNALCTL_BIN':'/fake',
                      'SOAK_POST_DAILY_TEMPERATURE_JOURNAL_COUNT':'0','SOAK_TS_OVERRIDE':'1900',
                      'SOAK_HEALTH_JSON_OVERRIDE':'{}','BASH_ENV':'/fake','PYTHONPATH':'/fake',
                      'LD_PRELOAD':'/fake','SYSTEMD_BUS_ADDRESS':'fake'}
            def probe(_):
                self.assertEqual(dict(os.environ),finish.BASE_ENV)
                return copy.deepcopy(items[3])
            with patch.dict(os.environ,poisoned):
                report,calls,_=self.execute(items,probes=probe)
                self.assertTrue(all(key in os.environ for key in poisoned))
            self.assertEqual(report['result'],'NATIVE_WINDOW_PASS')
            for _,env in calls:self.assertFalse(set(poisoned)&set(env))

    def test_live_breach_or_identity_change_cannot_hide_behind_frozen_copies(self):
        for mode in ('breach','identity','prefix','control'):
            with self.subTest(mode=mode),tempfile.TemporaryDirectory() as raw:
                items=prepared(Path(raw).resolve());probe=copy.deepcopy(items[3]);mutation=None
                if mode=='breach':mutation=lambda live:dump(live/finish.BREACH,{'real_new_failure':True})
                if mode=='identity':probe['units'][finish.MD_UNIT]['InvocationID']='d'*32
                if mode=='prefix':mutation=lambda live:(live/'validation.jsonl').write_bytes((live/'validation.jsonl').read_bytes().replace(b'PERIODIC',b'XXXXXXXX'))
                if mode=='control':mutation=lambda live:(live/'SOAK-START.txt').write_text('changed\n')
                report,_,_=self.execute(items,mutation=mutation,probes=[items[3],probe])
                self.assertEqual(report['result'],'REVIEW')
                self.assertIn('error',report)

    def test_old_round_and_insufficient_monotonic_duration_never_pass(self):
        for mode in ('old-round','monotonic'):
            with self.subTest(mode=mode),tempfile.TemporaryDirectory() as raw:
                items=prepared(Path(raw).resolve(),enough_time=mode!='old-round')
                if mode=='monotonic':
                    arm=items[4];arm['armed_at_monotonic_ns']=MONO_NS-1
                    items[1].chmod(0o600);dump(items[1],arm,True)
                report,calls,_=self.execute(items)
                self.assertEqual(report['result'],'REVIEW')
                self.assertEqual(calls,[])
                self.assertIn('four',report['error'])

    def test_latest_partial_summary_is_frozen_instead_of_earlier_good_boundary(self):
        with tempfile.TemporaryDirectory() as raw:
            items=prepared(Path(raw).resolve())
            live=items[0];earlier=json.loads((live/'validation.jsonl').read_text())
            later=copy.deepcopy(earlier);later['latest_round']['complete']=False;later['generated_at_ms']+=1
            with (live/'validation.jsonl').open('a') as stream:stream.write(json.dumps(later)+'\n')
            ref=json.loads((live/'reference-fork.jsonl').read_text());ref['raw_summary_generated_at_ms']=later['generated_at_ms']
            with (live/'reference-fork.jsonl').open('a') as stream:stream.write(json.dumps(ref)+'\n')
            report,_,_=self.execute(items)
            self.assertEqual(report['result'],'REVIEW')
            self.assertFalse(report['prefix']['latest_round_complete'])
            self.assertEqual(report['prefix']['raw_summary'],later)
            self.assertEqual((items[2]/'prefix/validation.jsonl').read_bytes(),(live/'validation.jsonl').read_bytes())

    def test_native_review_with_exit_zero_is_a_failure_and_never_quality_retried(self):
        with tempfile.TemporaryDirectory() as raw:
            items=prepared(Path(raw).resolve(),candidates=16,reconciled=4)
            report,calls,_=self.execute(items,native='REVIEW')
            self.assertEqual(report['result'],'REVIEW')
            self.assertEqual(sum(name=='soak-verdict.sh' for name,_ in calls),1)
            self.assertEqual(report['prefix']['raw_summary']['counts']['drift'],16)
            self.assertEqual(report['prefix']['reference_summary']['counts']['unresolved'],12)
            self.assertEqual(report['native_execution']['returncode'],0)

    def test_delayed_reference_is_bound_to_fixed_raw_key(self):
        with tempfile.TemporaryDirectory() as raw:
            items=prepared(Path(raw).resolve());live=items[0]
            original_raw=json.loads((live/'validation.jsonl').read_text())
            original_ref=json.loads((live/'reference-fork.jsonl').read_text())
            older=copy.deepcopy(original_ref);older['raw_summary_generated_at_ms']-=1
            dump(live/'reference-fork.jsonl',older)
            def wait(deadline, reason):
                self.assertIn('reference',reason)
                newer=copy.deepcopy(original_raw);newer['generated_at_ms']+=1
                with (live/'validation.jsonl').open('a') as stream:stream.write(json.dumps(newer)+'\n')
                with (live/'reference-fork.jsonl').open('a') as stream:stream.write(json.dumps(original_ref)+'\n')
            with patch.object(finish,'wait_tick',side_effect=wait) as waiting:
                report,_,_=self.execute(items,wait=1)
            self.assertEqual(report['result'],'NATIVE_WINDOW_PASS')
            self.assertEqual(report['prefix']['raw_summary']['generated_at_ms'],original_raw['generated_at_ms'])
            self.assertEqual(waiting.call_count,1)

    def test_failed_or_timed_out_audit_is_sealed_review_without_retry(self):
        for name in ('health-snapshot.sh','soak-verdict.sh'):
            with self.subTest(helper=name),tempfile.TemporaryDirectory() as raw:
                items=prepared(Path(raw).resolve())
                report,calls,_=self.execute(items,child_failure=name)
                self.assertEqual(report['result'],'REVIEW')
                self.assertIs(report['complete_canary_acceptance_pending'],True)
                self.assertIn('failed',report['error'])
                self.assertEqual(sum(helper==name for helper,_ in calls),1)

    def test_invalid_mutable_arm_and_overlapping_output_are_refused(self):
        with tempfile.TemporaryDirectory() as raw:
            items=prepared(Path(raw).resolve());items[1].chmod(0o600)
            report,calls,_=self.execute(items)
            self.assertEqual(report['result'],'REVIEW');self.assertEqual(calls,[])
            self.assertIn('read-only',report['error'])
        with tempfile.TemporaryDirectory() as raw:
            items=prepared(Path(raw).resolve())
            with patch.object(finish,'profile_paths',return_value=(items[0],VD,'pm-soak')):
                with self.assertRaisesRegex(RuntimeError,'overlaps'):
                    finish.finalize(items[1],items[0]/'bad-output',0)
            self.assertFalse((items[0]/'bad-output').exists())


if __name__=='__main__':unittest.main()
