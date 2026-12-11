import os,time,json,threading,urllib.request,urllib.error,concurrent.futures,math
from flask import Flask,jsonify,render_template_string
app=Flask(__name__)
base="https://contract.mexc.com"
s={"rows":[],"total":0,"done":0,"errors":0,"skipped":0,"status":"Запуск","updated":0}
lock=threading.Lock()
history={}
def get(path):
    for attempt in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(base+path,headers={"User-Agent":"Mozilla/5.0"}),timeout=12) as r:
                a=json.load(r)
            if not a.get("success") or a.get("data") is None:raise ValueError(str(a.get("message",a.get("code","API error"))))
            return a["data"]
        except Exception:
            if attempt==2:raise
            time.sleep(1.5*(attempt+1))
def levels(a,end):
    bars={}
    for t,h,l in zip(a["time"],a["high"],a["low"]):
        t=int(t);h=float(h);l=float(l)
        if t>=10**12:t//=1000
        if end-168*3600<=t<end and math.isfinite(h) and math.isfinite(l) and h>=l>0:bars[t]=(h,l)
    if any(t not in bars for t in range(end-168*3600,end,3600)):return None
    h=max(x[0] for x in bars.values());l=min(x[1] for x in bars.values())
    if (h-l)/l<.005:return None
    return h,l
def eligible(x):
    tags=" ".join(map(str,x.get("conceptPlate") or [])).lower()
    name=str(x.get("baseCoinName","")).lower()
    sources={str(v).upper() for v in (x.get("indexOrigin") or [])}
    crypto_sources={"MEXC","MEXC_FUTURE","MXC","BINANCE","BYBIT","OKX","KUCOIN","BITGET","HTX","GATEIO","GATE","HUOBI","COINBASE","KRAKEN"}
    return (x.get("quoteCoin")=="USDT" and x.get("settleCoin")=="USDT"
        and x.get("state")==0 and x.get("futureType")==1
        and x.get("type",1)==1 and x.get("typeLabel",0)==0
        and not x.get("isHidden") and not x.get("preMarket")
        and not x.get("automaticDelivery")
        and not any(v in tags+" "+name for v in ("tradfi","stock","etf","forex","commodity","precious metal"))
        and bool(sources & crypto_sources)
        and x.get("baseCoin") not in {"SOXS","SOXL"})
def refresh():
    while True:
        try:
            end=int(time.time())//3600*3600
            details=get("/api/v1/contract/detail")
            symbols=[x["symbol"] for x in details if eligible(x)]
            with lock:
                for sym in list(history):
                    if sym not in symbols:history.pop(sym,None)
            with lock:s.update(total=len(symbols),done=0,errors=0,skipped=0,status="История: сканирование",last_error="")
            def one(sym):
                try:
                    a=get("/api/v1/contract/kline/"+sym+"?interval=Min60&start="+str(end-168*3600)+"&end="+str(end))
                    return sym,levels(a,end),None
                except Exception as e:return sym,None,str(e)[:120]
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                for sym,hl,err in pool.map(one,symbols):
                    with lock:
                        s["done"]+=1
                        if hl:history[sym]=(end,*hl)
                        else:
                            history.pop(sym,None)
                            if err:s["errors"]+=1;s["last_error"]=err
                            else:s["skipped"]+=1
                    time.sleep(.15)
            with lock:s["status"]="История обновлена"
            time.sleep(max(30,min(300,end+3600-time.time())))
            while int(time.time())//3600*3600==end:time.sleep(15)
        except Exception as e:
            with lock:s["status"]="Ошибка истории";s["last_error"]=str(e)[:120]
            time.sleep(30)
def prices():
    while True:
        try:
            a=get("/api/v1/contract/ticker")
            if not isinstance(a,list):raise ValueError("Unexpected ticker format")
            now=int(time.time());end=now//3600*3600
            with lock:cache=history.copy()
            rows=[]
            for x in a:
                sym=x.get("symbol");hl=cache.get(sym)
                if not hl or hl[0]!=end:continue
                try:p=float(x["lastPrice"]);h,l=hl[1:]
                except (ValueError,KeyError,TypeError):continue
                if not math.isfinite(p) or p<=0:continue
                ts=int(x.get("timestamp") or 0)
                if ts>10**12:ts//=1000
                if ts and abs(now-ts)>120:continue
                rows.append(dict(symbol=sym,exchange="MEXC",price=p,high=h,low=l,dh=(h-p)/h*100,dl=(p-l)/l*100,updated=now))
            with lock:s.update(rows=rows,updated=now,price_error="")
        except Exception as e:
            with lock:s.update(rows=[],price_error=str(e)[:120])
        time.sleep(5)
@app.route("/api")
def api():
    with lock:return jsonify({"MEXC":s})
@app.route("/")
def home():return render_template_string(open(os.path.join(os.path.dirname(__file__),"index.html")).read())
if __name__=="__main__":
    threading.Thread(target=refresh,daemon=True).start()
    threading.Thread(target=prices,daemon=True).start()
    app.run(host="0.0.0.0",port=int(os.environ.get("PORT",8000)))
