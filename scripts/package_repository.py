"""Export the staged repository file selection, excluding local reporting materials."""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import zipfile

root=Path(__file__).resolve().parents[1]
paths=[p for p in subprocess.check_output(['git','ls-files','-z'],cwd=root).decode().split('\0') if p]
forbidden=re.compile(r'(?i)(^deliverables/|presentation|slides?|recording|speaker|checkin|design_brief|submission|rubric|package_final|\.(pptx?|pdf|mp4|zip)$)')
secrets=[rb'-----BEGIN [A-Z ]*PRIVATE KEY-----',rb'ya29\.[A-Za-z0-9_-]{30,}',
         rb'AIza[0-9A-Za-z_-]{30,}',rb'mongodb(?:\+srv)?://[^/\s"\x27]+:[^/\s"\x27]+@']
records=[]
destination=root/'deliverables/CTR_Repository_2026-12-11.zip'
with zipfile.ZipFile(destination,'w',zipfile.ZIP_DEFLATED) as z:
    for name in paths:
        if forbidden.search(name): raise ValueError('Local reporting material selected: '+name)
        if any(x in Path(name).parts for x in ['.private','.git','.env','data','checkpoints','.venv']):
            raise ValueError('Private or raw-data path selected: '+name)
        data=(root/name).read_bytes()
        if any(re.search(pattern,data) for pattern in secrets): raise ValueError('Potential secret: '+name)
        z.writestr('ctr-pipeline/'+name,data)
        records.append({'path':name,'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()})
    z.writestr('ctr-pipeline/REPOSITORY_MANIFEST.json',json.dumps({'files':records},indent=2))
with zipfile.ZipFile(destination) as z: assert z.testzip() is None
print({'zip':str(destination),'files':len(records),'bytes':destination.stat().st_size,
       'reporting_materials_excluded':True,'credential_scan_passed':True})
