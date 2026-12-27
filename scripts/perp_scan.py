import csv,statistics as st,itertools,pathlib
root=pathlib.Path('D:/quant/dextool/清洗数据')
def scan(path):
 def read(k):
  for t,e,s,n,a,b,c in csv.reader(open(path/(k+'_1m_clean_rollup.csv'))):
   if t.isdigit():yield (int(t),e,s),float(a),float(b),float(c)
 f={k:(a,b*(100 if k[1]=="txflow" else 10000)) for k,a,b,c in read('stats')}
 g={}
 for k,a,b,c in read('book'):
  if k in f:
   t,e,s=k
   g.setdefault((s,e),{})[t]=(*f[k],a,min(b,c))
 out={}
 for s in set(k[0] for k in g):
  for x,y in itertools.permutations(sorted(e for z,e in g if z==s),2):
   l,r=g[s,x],g[s,y]
   ts=sorted(l.keys()&r.keys())
   if len(ts)<100:continue
   d=[l[t][1]-r[t][1] for t in ts]
   sp=[l[t][2]+r[t][2] for t in ts]
   dep=sorted(min(l[t][3],r[t][3]) for t in ts)
   out[s,x,y]=[len(d),st.mean(d),sum(i>0 for i in d)/len(d),sum(d)/60,st.median(sp),dep[len(d)//10],sum(d)/60-st.median(sp),st.mean(d[:len(d)//2]),st.mean(d[len(d)//2:])]
 return out
a,b=[scan(p) for p in [next((root/'dextool_recent_package_final').glob('*to*')),next(root.glob('analysis*'))]]
out_csv=pathlib.Path(__file__).resolve().parents[1]/'audit'/'perp_scan.csv'
with open(out_csv,'w',newline='') as h:
 w=csv.writer(h)
 w.writerow(['symbol','short','long']+[p+i for p in ['late_','early_'] for i in 'minutes bp_h positive_fraction gross_bp median_roundtrip_spread_bp depth_p10_usd after_spread_bp first_half_bp_h second_half_bp_h'.split()])
 for k,v in sorted(b.items(),key=lambda r:-r[1][6]):
  w.writerow([*k,*[round(i,5) if i!="" else "" for i in v+a.get(k,[""]*9)]])
  if k==("ZRO","txflow","hyperliquid"):print(k,*[round(i,2) for i in v+a.get(k,[""]*9)])

