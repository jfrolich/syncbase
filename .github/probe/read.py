# For each run: the slowest commit, and the syncs while it waited. A sync by "jobs" is one under the engine's lock.
import sys, glob, re, collections
def kind(p):
    if '/wal' in p and p.endswith('.wal'): return 'log'
    return 'job'
rows=[]
for f in sorted(glob.glob(sys.argv[1]+'/*.out')):
    commits=[tuple(map(int,l.split()[1:3])) for l in open(f,errors='replace') if l.startswith('COMMIT ')]
    if not commits: print('no commits', f); continue
    syncs=[]
    for l in open(f[:-4]+'.sync'):
        x=l.split(' ',6)
        if 'stall' in x[6]: syncs.append((int(x[0]),int(x[1]),kind(x[6].strip()),x[5],x[6].strip()))
    w=sorted(d for _,d in commits); p99=w[len(w)*99//100]
    start,d=max(commits,key=lambda c:c[1])
    over=[s for s in syncs if s[0]<start+d and s[0]+s[1]>start]
    tot=collections.Counter()
    for a,n,k,_,_ in over: tot[k]+=min(a+n,start+d)-max(a,start)
    longest={k:max([s[1] for s in syncs if s[2]==k],default=0) for k in('log','job')}
    rows.append((d,p99,tot['log'],tot['job'],longest,over,start,f))
rows.sort(key=lambda r:-r[0])
print('runs',len(rows),'median of worst waits ms',rows[len(rows)//2][0]/1000,'over 250 ms by p99:',sum(r[1]>250000 for r in rows))
for r in rows[:6]:
    print(f"worst {r[0]/1000:.1f} ms, p99 {r[1]/1000:.1f}; meanwhile log syncs {r[2]/1000:.1f}, job syncs {r[3]/1000:.1f}; longest sync log {r[4]['log']/1000:.1f} job {r[4]['job']/1000:.1f}  {r[7]}")
for r in rows[:3]:
    print('--',r[7])
    for a,n,k,c,p in r[5]: print(f"   {(a-r[6])/1000:9.1f} +{n/1000:7.1f} {k} {c} {'/'.join(p.split('/')[-2:])}")
