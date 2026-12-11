import os,time,json,threading,urllib.request,concurrent.futures
from flask import Flask,jsonify,render_template_string
app=Flask(__name__)
state={x:{"rows":[],"total":0,"done":0,"errors":0,"status":"starting","updated":0} for x in ("Binance","MEXC")}
def get(url):
    with urllib.request.urlopen(urllib.request.Request(url,headers={"User-Agent":"WeeklyScanner/1.0"}),timeout=12) as r:return json.load(r)
def scan(ex):
    s=state[ex]
    while True:
        try:
            s.update(status="scanning",done=0,errors=0,last_error="")
            if ex=="Binance":
                base="https://fapi.binance.com"
                symbols=[x["symbol"] for x in get(base+"/fapi/v1/exchangeInfo")["symbols"] if x["status"]=="TRADING" and x["quoteAsset"]=="USDT" and x["contractType"]=="PERPETUAL"]
            else:
                base="https://contract.mexc.com"
                symbols=[x["symbol"] for x in get(base+"/api/v1/contract/detail")["data"] if x.get("quoteCoin")=="USDT" and x.get("state")==0]
            s["total"]=len(symbols)
            def one(sym):
                try:
                    if ex=="Binance":
                        a=get(base+"/fapi/v1/klines?symbol="+sym+"&interval=1h&limit=169")
                        bars=[(float(x[2]),float(x[3]),float(x[4])) for x in a]
                    else:
                        a=get(base+"/api/v1/contract/kline/"+sym+"?interval=Min60&start="+str(int(time.time())-169*3600))["data"]
                        bars=list(zip(map(float,a["high"]),map(float,a["low"]),map(float,a["close"])))
                    if len(bars)<169:return None
                    h=max(x[0] for x in bars[-169:-1]);l=min(x[1] for x in bars[-169:-1]);p=bars[-1][2]
                    if min(h,l,p)<=0 or h<=l or (h-l)/l<0.005:return None
                    return dict(symbol=sym,exchange=ex,price=p,high=h,low=l,dh=(h-p)/h*100,dl=(p-l)/l*100,updated=int(time.time()))
                except Exception as e:
                    s["last_error"]=str(e)[:180]
                    return None
            rows=[]
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                for row in pool.map(one,symbols):
                    s["done"]+=1
                    if row:rows.append(row)
                    else:s["errors"]+=1
                    if rows:s["rows"]=rows.copy()
                    time.sleep(.12)
            s.update(rows=rows,status="ready" if rows else "no data",updated=int(time.time()))
        except Exception as e:s.update(status=str(e)[:150])
        time.sleep(90)
@app.route("/api")
def api():return jsonify(state)
@app.route("/")
def home():return render_template_string(open(os.path.join(os.path.dirname(__file__),"index.html")).read())
for ex in state:threading.Thread(target=scan,args=(ex,),daemon=True).start()
if __name__=="__main__":app.run(host="0.0.0.0",port=int(os.environ.get("PORT",8000)))
