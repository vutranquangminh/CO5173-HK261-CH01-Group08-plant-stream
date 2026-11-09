"""Export committed sources without dependencies, builds, caches or runtime data."""
import argparse
import hashlib
import json
import stat
import subprocess
import zipfile
from pathlib import Path, PurePosixPath
ROOT=Path(__file__).resolve().parents[1]
EXCLUDED_DIRS={'.git','.worktrees','node_modules','target','dist','build','__pycache__','.angular','.venv-demo','.venv','venv','.pytest_cache','coverage','checkpoints','data','thien'}
EXCLUDED_SUFFIXES={'.pyc','.pyo','.class','.jar','.log','.zip','.exec'}
def included(name):
    p=PurePosixPath(name)
    return not any(part in EXCLUDED_DIRS for part in p.parts) and p.suffix.lower() not in EXCLUDED_SUFFIXES and p.name!='.env'
def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,default=ROOT/'data/releases/plant-stream-source.zip');args=parser.parse_args()
    if subprocess.check_output(['git','status','--porcelain','--untracked-files=no'],cwd=ROOT,text=True).strip():raise SystemExit('Commit tracked changes before packaging.')
    entries=[]
    for raw in subprocess.check_output(['git','ls-tree','-r','-z','HEAD'],cwd=ROOT).split(b'\0'):
        if not raw:continue
        meta,path=raw.split(b'\t',1);mode,kind,oid=meta.decode().split();name=path.decode('utf-8')
        if kind=='blob' and included(name):entries.append((name,int(mode,8),oid))
    output=args.output.resolve();output.parent.mkdir(parents=True,exist_ok=True);prefix='plant-stream/'
    process=subprocess.Popen(['git','cat-file','--batch'],cwd=ROOT,stdin=subprocess.PIPE,stdout=subprocess.PIPE)
    manifest={'commit':subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),'files':[]}
    try:
        with zipfile.ZipFile(output,'w',compression=zipfile.ZIP_DEFLATED,compresslevel=6) as archive:
            for name,mode,oid in sorted(entries):
                process.stdin.write((oid+'\n').encode());process.stdin.flush();size=int(process.stdout.readline().decode().split()[2]);content=process.stdout.read(size)
                assert len(content)==size and process.stdout.read(1)==b'\n'
                info=zipfile.ZipInfo(prefix+name,date_time=(2026,1,1,0,0,0));info.create_system=3;info.external_attr=mode<<16;info.compress_type=zipfile.ZIP_DEFLATED;archive.writestr(info,content)
                manifest['files'].append({'path':name,'sha256':hashlib.sha256(content).hexdigest(),'mode':oct(stat.S_IMODE(mode))})
            archive.writestr(prefix+'SOURCE-MANIFEST.json',json.dumps(manifest,indent=2)+'\n')
    finally:process.stdin.close();process.stdout.close();process.wait()
    with zipfile.ZipFile(output) as archive:
        assert archive.testzip() is None
        assert all(included(name.removeprefix(prefix)) for name in archive.namelist())
        for script in ('start.sh','stop.sh'):
            assert archive.getinfo(prefix+script).external_attr>>16 & stat.S_IXUSR
            assert b'\r\n' not in archive.read(prefix+script)
    print(json.dumps({'zip':str(output),'source_files':len(entries),'bytes':output.stat().st_size,'sha256':hashlib.sha256(output.read_bytes()).hexdigest(),'commit':manifest['commit']},indent=2))
if __name__=='__main__':main()
