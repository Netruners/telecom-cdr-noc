"""Create or extend the shared .env, preserving existing real settings and secrets."""
from pathlib import Path
import os, secrets, tempfile
root=Path(__file__).resolve().parents[1]
p=root/'.env'
if p.is_symlink(): raise RuntimeError('Refusing symlink .env')
lines=p.read_text().splitlines() if p.exists() else []
values={}
for i,line in enumerate(lines):
    if line.strip() and not line.lstrip().startswith('#') and '=' in line:
        k,v=line.split('=',1); values[k.strip()]=(i,v)
if not lines: lines=['# Local secrets — never commit']
# Reuse credentials from standalone v1.7 if present, without overwriting repo settings.
for old,new in [('GRAFANA_USER','GRAFANA_ADMIN_USER'),('GRAFANA_PASSWORD','GRAFANA_ADMIN_PASSWORD')]:
    if new not in values and old in values:
        values[new]=(len(lines),values[old][1]);lines.append(new+'='+values[old][1])
for line in (root/'.env.example').read_text().splitlines():
    if not line or line.startswith('#'): continue
    k,v=line.split('=',1)
    if k in values:
        i,existing=values[k]
        if v=='GENERATE' and existing in ('','GENERATE','replace_with_strong_password','change_me_in_env'):
            lines[i]=k+'='+secrets.token_hex(24)
    else:
        lines.append(k+'='+(secrets.token_hex(24) if v=='GENERATE' else v))
fd,tmp=tempfile.mkstemp(prefix='.env.tmp-',dir=root)
try:
    with os.fdopen(fd,'w') as f: f.write('\n'.join(lines)+'\n')
    os.replace(tmp,p)
finally:
    if os.path.exists(tmp): os.unlink(tmp)
print('Prepared .env (mode 0600); existing real values preserved; never commit it.')
