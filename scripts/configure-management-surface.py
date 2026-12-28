#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Robyn Kirkman
"""One-time Auth0 setup for the separate N2 raw-execution resource.

Root authority remains a server configuration decision. No existing resource,
client, grant or user permission is replaced. Snapshots are private provider data.
"""
import argparse, json, os, subprocess
from pathlib import Path
from urllib.parse import quote

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--cli',default='auth0');p.add_argument('--ordinary-resource',required=True)
    p.add_argument('--management-resource',required=True);p.add_argument('--root-subject',required=True)
    p.add_argument('--snapshot-directory',type=Path,required=True);p.add_argument('--apply',action='store_true')
    a=p.parse_args();os.umask(0o077);a.snapshot_directory.mkdir(parents=True,exist_ok=False)
    def api(method,path,data=None,page=None):
        cmd=[a.cli,'api',method,path]
        if data is not None:cmd+=['--data',json.dumps(data)]
        if page is not None:cmd+=['--query',f'page={page}','--query','per_page=100']
        r=subprocess.run(cmd,capture_output=True,text=True)
        if r.returncode:raise RuntimeError(f'Auth0 {method} {path.split("/")[0]} failed; inspect CLI permissions')
        return json.loads(r.stdout) if r.stdout.strip() else None
    def rows(path):
        out=[]
        for page in range(100):
            batch=api('get',path,page=page)
            if not isinstance(batch,list):raise RuntimeError('Provider pagination is not a list')
            out+=batch
            if len(batch)<100:return out
        raise RuntimeError('Provider pagination incomplete')
    def save(name,obj):(a.snapshot_directory/name).write_text(json.dumps(obj,indent=2)+'\n')
    resources=rows('resource-servers');grants=rows('client-grants')
    old=next(r for r in resources if r['identifier']==a.ordinary_resource)
    path='users/'+quote(a.root_subject,safe='')+'/permissions'
    permissions=rows(path)
    if not any(v['resource_server_identifier']==a.ordinary_resource and v['permission_name']=='graph:execute' for v in permissions):
        raise RuntimeError('Explicit root subject must already have ordinary execute entitlement')
    existing=[r for r in resources if r['identifier']==a.management_resource]
    if existing:raise RuntimeError('Management resource already exists; inspect prior setup receipt instead of repeating setup')
    selected=[g for g in grants if g['audience']==a.ordinary_resource and g.get('subject_type')=='user']
    if not selected:raise RuntimeError('No ordinary user-delegated clients found')
    payload={k:old[k] for k in ['signing_alg','token_lifetime','token_lifetime_for_web','allow_offline_access','subject_type_authorization']}
    payload.update(name='Jezero N2 development root management',identifier=a.management_resource,
                   enforce_policies=True,scopes=[{'value':'graph:execute','description':'Root-only constrained Gremlin execution'}])
    if payload['subject_type_authorization']['user']['policy']!='require_client_grant' or payload['subject_type_authorization']['client']['policy']!='deny_all':
        raise RuntimeError('Unexpected source application access policy')
    save('before.json',dict(resources=resources,grants=grants,permissions=permissions));save('plan.json',payload)
    if not a.apply:print('Prepared one-time setup; no provider changes');return
    created=api('post','resource-servers',payload);save('resource-created.json',created)
    for i,g in enumerate(selected):
        save(f'grant-created-{i}.json',api('post','client-grants',dict(client_id=g['client_id'],audience=a.management_resource,scope=['graph:execute'],subject_type='user')))
    api('post',path,{'permissions':[{'resource_server_identifier':a.management_resource,'permission_name':'graph:execute'}]})
    after_resources=rows('resource-servers');after_grants=rows('client-grants');after_permissions=rows(path)
    save('after.json',dict(resources=after_resources,grants=after_grants,permissions=after_permissions))
    for before,after,key in [(resources,after_resources,'id'),(grants,after_grants,'id')]:
        index={r[key]:r for r in after}
        for r in before:
            if index.get(r[key])!=r:raise RuntimeError('Unrelated provider state changed; reconcile snapshot')
    if not all(v in after_permissions for v in permissions):raise RuntimeError('Existing user entitlements changed')
    if not any(v['resource_server_identifier']==a.management_resource and v['permission_name']=='graph:execute' for v in after_permissions):
        raise RuntimeError('Root execute entitlement missing')
    receipt=dict(resource_id=created['id'],resource=a.management_resource,root_subject=a.root_subject,
                 user_client_grants=len(selected),ordinary_state_preserved=True,rbac_enforced=True)
    save('receipt.json',receipt);print(json.dumps(receipt))
if __name__=='__main__':main()
