"""Yalnızca bu testin başlattığı yerel süreçleri kullanır. Python 3 ve Go gerekir."""
import os, socket, subprocess as sp, tempfile, time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

def port():
    s = socket.socket()
    s.bind(('127.0.0.1', 0))
    return s

def test(d):
    if not os.environ.get('HAZIR_BIN'):
        sp.run(['go','build','-o',d+'/', './cmd/koordinator','./cmd/dugum','./cmd/sahte-embedder'],check=True)
    b = os.environ.get('HAZIR_BIN',d)
    env = dict(os.environ, YERLESIM='shard',GECICI_KATALOG='1',KOPYA='2',
               EMBEDDER=b+'/sahte-embedder',VERI=d+'/k',URETICI='')
    socks = [port() for _ in range(7)]
    adres = ['127.0.0.1:'+str(s.getsockname()[1]) for s in socks]
    tcp = socks[0].getsockname()
    for s in socks:
        s.close()
    def baslat(ad,*args):
        p = sp.Popen([b+'/'+ad,*args],cwd=d,env=env,stdout=sp.DEVNULL,stderr=log)
        processes.append(p)
        return p
    def sor(komut):
        with socket.create_connection(tcp,timeout=10) as s:
            s.sendall((komut+'\nQUIT\n').encode())
            with s.makefile('r',encoding='utf-8') as f:
                lines=f.read().splitlines()
                assert lines[-1:] == ['BYE'],lines[-3:]
                return lines[:-1]
    def bekle(n,toplam):
        for _ in range(100):
            if any(p.poll() is not None for p in processes[:n+1]):
                raise RuntimeError('Süreç durdu')
            try:
                a=sor('STATS')
                if sum(' CANLI ' in r for r in a)==n and a[-1]=='TOPLAM '+str(toplam):
                    if n!=5 or sum(int(r.split()[-1]) for r in a[:-1])==2*toplam:
                        return a
            except ConnectionRefusedError:
                pass
            time.sleep(.2)
        raise RuntimeError('STATS zaman aşımı')
    baslat('koordinator','-istemci',adres[0],'-kume',adres[1])
    for i in range(1,6):
        baslat('dugum','-ad',f'dugum-{i}','-dinle',adres[i+1],'-ilan',adres[i+1],
               '-koordinator',adres[1],'-veri',d+'/'+str(i),'-depo','bellek')
    bekle(5,0)
    with ThreadPoolExecutor(8) as ex:
        def grup(j):
            ids=range(j,j+100)
            assert sor('\n'.join(f'ADD {i} kayit {i}' for i in ids))==['OK']*100
        list(ex.map(grup,range(1,10001,100)))
        a=bekle(5,10000)
        print(*a,sep='\n',flush=True)
        assert all(3200<=int(r.split()[-1])<=4800 for r in a[:-1])
        print('T1: 10000 ADD OK',flush=True)
        def ara(n):
            res=[]
            for i in range(20):
                r=sor(f'ASK 10 kayit {i*431+1}')
                assert r[0]==f'RESULTS 10 {n}/{n}' and len({x.split()[0] for x in r[1:]})==10,r
                res.append(r[1:])
            return res
        once=ara(5)
        processes[5].kill()
        processes[5].wait()
        bekle(4,10000)
        def oku(j):
            ids=range(j,j+100)
            assert sor('\n'.join(f'GET {i}' for i in ids))==[f'TEXT kayit {i}' for i in ids]
        list(ex.map(oku,range(1,10001,100)))
        assert once==ara(4)
        print('T2: 10000 GET OK, 20 ASK 10 aynı')
        cevap=list(ex.map(lambda _:sor('ADD 20001 eszamanli')[0],range(16)))
        assert cevap.count('OK')==1 and cevap.count('ERROR VAR')==15,cevap
        print('Eşzamanlı ADD: 1 OK, 15 ERROR VAR')

if __name__=='__main__':
    os.chdir(Path(__file__).resolve().parents[1])
    processes=[]
    with tempfile.TemporaryDirectory() as d, tempfile.TemporaryFile() as log:
        try:
            test(d)
        except Exception:
            log.seek(0)
            print(log.read()[-1400:].decode(errors='replace'))
            raise
        finally:
            for p in processes:
                if p.poll() is None:
                    p.terminate()
            for p in processes:
                try:
                    p.wait(timeout=3)
                except sp.TimeoutExpired:
                    p.kill()
                    p.wait()
