"""Free standard GitHub runner: official regular-session data only; A/A2 calculations stay server-side; official ticks are shared by both models.
Required GitHub Actions secrets: FINVOICE_A_EXECUTOR_ID / FINVOICE_A_EXECUTOR_KEY (PKCS8 PEM).
Never logs private key, market prices, planned levels or data payloads. Standard library + OpenSSL only.
"""
import os,sys,json,datetime,uuid,time,hashlib,base64,urllib.request,urllib.parse,urllib.error,tempfile,subprocess,pathlib,csv,zipfile,io,collections
SITE='https://finance-voice-zh-1103.pipedsheep.chatgpt.site';IDENTITY=os.environ.get('FINVOICE_A_EXECUTOR_ID','');PEM=os.environ.get('FINVOICE_A_EXECUTOR_KEY','');CODES=['TMF','MTX']
def call(action,**args):
 body=json.dumps({'action':action,**args},separators=(',',':')).encode();stamp=str(int(time.time()));nonce=str(uuid.uuid4());msg=('POST\n/api/quant-official-a\n'+IDENTITY+'\n'+stamp+'\n'+nonce+'\n'+hashlib.sha256(body).hexdigest()).encode()
 with tempfile.TemporaryDirectory()as d:
  key=pathlib.Path(d)/'key.pem';key.write_text(PEM);key.chmod(0o600);message=pathlib.Path(d)/'message';message.write_bytes(msg);result=subprocess.run(['openssl','pkeyutl','-sign','-rawin','-inkey',str(key),'-in',str(message)],capture_output=True)
  if result.returncode:raise RuntimeError('Executor key format/signing failed; key not printed')
 h={'Content-Type':'application/json','User-Agent':'Finvoice-A-Research-Runner','X-Quant-Executor':IDENTITY,'X-Quant-Time':stamp,'X-Quant-Nonce':nonce,'X-Quant-Signature':base64.b64encode(result.stdout).decode()}
 try:
  with urllib.request.urlopen(urllib.request.Request(SITE+'/api/quant-official-a',data=body,headers=h),timeout=90)as r:data=json.load(r)
 except urllib.error.HTTPError as e:
  # Never echo response bodies: they can contain private research data.
  raise RuntimeError('Research HTTP '+str(e.code)+'; inspect private station-owner status') from None
 print(action+': ok',flush=True);return data

def parse_zip(raw,date,ticks=None):
 bars={};own=collections.Counter();spread=collections.Counter()
 with zipfile.ZipFile(io.BytesIO(raw))as z,io.TextIOWrapper(z.open(z.namelist()[0]),encoding='cp950')as stream:
  rows=csv.reader(stream);next(rows)
  for order,x in enumerate(rows):
   code=x[1].strip();contract=x[2].strip();clock=x[3].strip().zfill(6)
   if code not in CODES or x[0].strip()!=date.replace('-',''):continue
   minute=int(clock[:2])*60+int(clock[2:4]);second=int(clock[4:6]);elapsed=minute-525
   if not 0<=elapsed<=300 or elapsed==300 and second:continue
   qty=int(x[5]);parts=contract.split('/')
   if len(parts)==2:
    for c in parts:
     if len(c)==6 and c.isdigit():spread[(code,c)]+=qty/4
    continue
   if len(contract)!=6 or not contract.isdigit():continue
   price=float(x[4]);volume=qty/2;own[(code,contract)]+=volume;stamp=(minute*60+second,order)
   if ticks is not None:ticks.setdefault((code,contract),[]).append([minute*60+second,order,price,volume])
   for period in [1,15,60]:
    bucket=min(elapsed,299)//period;k=(code,contract,period,bucket)
    if k not in bars:bars[k]={'code':code,'date':date,'contract':contract,'period':period,'startMinute':525+bucket*period,'open':price,'high':price,'low':price,'close':price,'volume':0,'first':stamp,'last':stamp}
    b=bars[k];b['high']=max(b['high'],price);b['low']=min(b['low'],price);b['volume']+=volume
    if stamp<b['first']:b['first']=stamp;b['open']=price
    if stamp>=b['last']:b['last']=stamp;b['close']=price
 rows=sorted(bars.values(),key=lambda b:(b['code'],b['contract'],b['period'],b['startMinute']))
 for b in rows:b.pop('first');b.pop('last')
 return rows,own,spread

CACHE={}
def load_market(date):
 if date in CACHE:return CACHE[date]
 url='https://www.taifex.com.tw/file/taifex/Dailydownload/DailydownloadCSV/Daily_'+date.replace('-','_')+'.zip'
 with urllib.request.urlopen(urllib.request.Request(url,headers={'User-Agent':'Mozilla/5.0'}),timeout=75)as response:raw=response.read(16777217)
 if raw[:4]!=b'PK\x03\x04'or len(raw)>16777216:raise RuntimeError('Official ZIP pending/invalid or above bounded processing size')
 ticks={};rows,own,spread=parse_zip(raw,date,ticks)
 for values in ticks.values():values.sort(key=lambda t:(t[0],t[1]))
 CACHE[date]=(raw,hashlib.sha256(raw).hexdigest(),rows,own,spread,ticks)
 return CACHE[date]

def ingest(date,codes):
 raw,sha,rows,own,spread,ticks=load_market(date)
 uploaded=None
 for code in codes:
  receipt=call('beginAIngest',date=date,code=code);ticket=receipt['ticket'];chunks=[]
  if uploaded is None:
   for part,start in enumerate(range(0,len(raw),524288)):
    data=raw[start:start+524288];saved=call('putARawChunk',date=date,code=code,ticket=ticket,part=part,zipSha256=sha,sha256=hashlib.sha256(data).hexdigest(),data=base64.b64encode(data).decode());chunks.append({'key':saved['key'],'sha256':saved['sha256']})
   uploaded=chunks
  volume={c:{'outright':own[(code,c)],'spread':spread[(code,c)]}for c in set(b['contract']for b in rows if b['code']==code)}
  call('stageAIngest',date=date,code=code,ticket=ticket,rows=[b for b in rows if b['code']==code],volume=volume,zip={'sha256':sha,'bytes':len(raw),'chunks':uploaded})
  call('commitAIngest',date=date,code=code,ticket=ticket)

def verify_pair_ticks(date,code):
 raw,sha,rows,own,spread,ticks=load_market(date)
 begun=call('beginPairTicks',date=date,code=code,sourceSha256=sha)
 if begun.get('verified'):return
 contract=begun['targetContract'];selected=ticks.get((code,contract),[])
 if not selected:raise RuntimeError('Official target-contract regular ticks missing')
 for part,start in enumerate(range(0,len(selected),2000)):
  if part<begun['nextPart']:continue
  call('putPairTicks',date=date,code=code,sourceSha256=sha,part=part,rows=selected[start:start+2000])
 call('finishPairTicks',date=date,code=code,sourceSha256=sha,expectedTicks=len(selected))

def main():
 status=call('aStatus');pair=call('pairStatus');today=status['today'];hour=int(datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8))).strftime('%H'))
 if not status['isTradingDate'] and not status.get('pendingVerificationDates') and not pair['pending']:print('Verified non-trading date; no model run.');return
 if hour<6 or 9<=hour<15:print('Not a generation/verification window; no retrospective plan.');return
 if hour>=15 and status['todayVerified'] and not status.get('pendingVerificationDates') and not pair['pending']:print('All due partitions already verified; retained.');return
 dates=status['calendarDates'];needed=today if hour>=15 else status['previous'];first=min(p['latest']for p in status['products'].values());pending=[d for d in dates if first<d<=needed]
 if len(pending)>10:raise RuntimeError('More than ten missing trading dates; owner backfill required')
 for date in pending:
  current=call('aStatus');codes=[c for c in CODES if current['products'][c]['latest']<date]
  if codes:ingest(date,codes)
 if hour<9 and status['isTradingDate']:
  call('generateA',date=today,mode='scheduled-0600')
  if today>=pair['startDate']:call('generatePair',date=today,mode='scheduled-0600')
 pending=call('aStatus').get('pendingVerificationDates',[])
 for trade_date in pending:
  for code in CODES:
   for lots in [1,2]:call('verifyA',date=trade_date,code=code,lots=lots)
  call('finalizeA',date=trade_date)
 pending=call('pairStatus')['pending']
 for job in pending:
  if job['mode']=='minute':call('verifyPairMinute',date=job['date'],code=job['code'])
  else:verify_pair_ticks(job['date'],job['code'])
if __name__=='__main__':
 host='github-actions'if os.getenv('GITHUB_ACTIONS')=='true'else'local-setup-test'
 try:
  if not IDENTITY or not PEM:raise RuntimeError('Required Actions secrets missing')
  call('aHeartbeat',status='started',host=host);main();call('aHeartbeat',status='succeeded',host=host)
 except Exception as e:
  try:call('aHeartbeat',status='failed',host=host)
  except Exception:pass
  print('A/A2 research not completed ('+type(e).__name__+'); check Actions secrets and private station-owner status.',file=sys.stderr);sys.exit(1)
