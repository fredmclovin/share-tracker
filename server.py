#!/usr/bin/env python3
"""
Share Tracker + Global Screener — Backend
------------------------------------------
Local:    python3 server.py
Cloud:    Deployed via Railway (gunicorn handles this automatically)
"""

from flask import Flask, jsonify, request
from flask_cors import CORS
import yfinance as yf
import math, time, threading, os
from concurrent.futures import ThreadPoolExecutor, as_completed

app = Flask(__name__)
CORS(app, origins="*")

_screener_cache = {"data": None, "ts": 0, "running": False, "progress": 0, "total": 0, "status": "idle"}

# ── UNIVERSE ──────────────────────────────────────────────
US_TICKERS = [
    "AAPL","MSFT","GOOGL","AMZN","META","NVDA","TSLA","BRK-B","LLY","V",
    "JPM","UNH","XOM","MA","JNJ","PG","AVGO","HD","MRK","CVX",
    "ABBV","COST","PEP","KO","ADBE","WMT","CRM","ACN","TMO","BAC",
    "MCD","CSCO","ABT","NKE","NFLX","DHR","ORCL","LIN","TXN","AMD",
    "PM","UPS","NEE","RTX","QCOM","LOW","SPGI","INTU","SBUX","BMY",
    "GS","MS","BLK","SCHW","AXP","SYK","ISRG","GILD","VRTX","REGN",
    "ZTS","ELV","CI","CVS","HUM","CAT","DE","HON","BA","GE",
    "EMR","ITW","ETN","PH","ROK","CMI","PCAR","AMT","PLD","CCI",
    "EQIX","SPG","PSA","DLR","ECL","SHW","APD","FCX","NEM","NOW",
    "SNOW","DDOG","MDB","CRWD","ZS","NET","VEEV","HUBS","SHOP","MELI",
    "SE","UBER","LYFT","DASH","ABNB","EXPE","BKNG","ZM","TEAM","INTC",
    "ADI","MCHP","KLAC","LRCX","AMAT","ICE","CME","CBOE","NDAQ","TRV",
    "ALL","PGR","CB","MET","PRU","AFL","WM","RSG","CTAS","FAST",
    "GWW","ODFL","DIS","CMCSA","T","VZ","F","GM","PFE","AZN",
    "MRNA","NVO","BIIB","GPN","FIS","PAYX","ADP","DECK","LULU","YUM",
    "CMG","MAR","HLT","EOG","PXD","DVN","COP","OXY","HAL","SLB",
    "D","SO","DUK","AEP","EXC","AMGN","ENPH","FSLR","APP","RBLX"
]

EUROPE_TICKERS = [
    "ASML.AS","LVMH.PA","SAP.DE","NESN.SW","ROG.SW","NOVN.SW","AZN.L","HSBA.L","SHEL.L","BP.L",
    "RIO.L","BHP.L","GLEN.L","ULVR.L","DGE.L","REL.L","EXPN.L","VOW3.DE","BMW.DE","MBG.DE",
    "SIE.DE","ALV.DE","MUV2.DE","DTE.DE","DB1.DE","AIR.PA","BNP.PA","ACA.PA","OR.PA","KER.PA",
    "INGA.AS","PHIA.AS","WKL.AS","HEIA.AS","UNA.AS","ADYEN.AS","BESI.AS","NOVOB.CO","NZYM-B.CO",
    "EVO.ST","VOLV-B.ST","SAND.ST","SIKA.SW","GIVN.SW","ENI.MI","ENEL.MI","RACE.MI","ITX.MC","BBVA.MC"
]

ASX_TICKERS = [
    "BHP.AX","CBA.AX","CSL.AX","NAB.AX","WBC.AX","ANZ.AX","MQG.AX","WES.AX","WOW.AX","RIO.AX",
    "FMG.AX","TLS.AX","GMG.AX","REA.AX","COL.AX","ALL.AX","IAG.AX","QBE.AX","SHL.AX","RMD.AX",
    "COH.AX","AMC.AX","BXB.AX","TCL.AX","XRO.AX","WTC.AX","ALU.AX","TNE.AX","MIN.AX","PLS.AX",
    "EVN.AX","NST.AX","TWE.AX","JBH.AX","HVN.AX","MGR.AX","SGP.AX","GPT.AX","DXS.AX","CHC.AX"
]

ASIA_TICKERS = [
    "7203.T","9984.T","6861.T","8306.T","6758.T","9432.T","4519.T","7974.T","6501.T","8035.T",
    "9433.T","6367.T","4063.T","4568.T","7267.T","9022.T","6954.T","4901.T","8316.T","0700.HK",
    "9988.HK","3690.HK","1299.HK","0005.HK","2318.HK","0941.HK","9618.HK","0388.HK","1398.HK",
    "D05.SI","O39.SI","U11.SI","Z74.SI","C6L.SI","005930.KS","000660.KS","035420.KS","051910.KS","006400.KS"
]

ALL_TICKERS = US_TICKERS + EUROPE_TICKERS + ASX_TICKERS + ASIA_TICKERS


def safe(val):
    try:
        if val is None: return None
        if isinstance(val, float) and math.isnan(val): return None
        return val
    except: return None

def pct(val):
    v = safe(val)
    return round(v * 100, 2) if v is not None else None

def fmt_large(val):
    if val is None: return None
    try:
        v = float(val)
        if v >= 1e12: return f"{v/1e12:.2f}T"
        if v >= 1e9:  return f"{v/1e9:.2f}B"
        if v >= 1e6:  return f"{v/1e6:.2f}M"
        return f"{v:,.0f}"
    except: return None

def region(ticker):
    t = ticker.upper()
    if t.endswith(".AX"): return "Australia"
    if t.endswith(".T"):  return "Japan"
    if t.endswith(".HK"): return "Hong Kong"
    if t.endswith(".SI"): return "Singapore"
    if t.endswith(".KS"): return "South Korea"
    if t.endswith(".L"):  return "UK"
    if t.endswith(".DE"): return "Germany"
    if t.endswith(".PA"): return "France"
    if t.endswith(".AS"): return "Netherlands"
    if t.endswith(".SW"): return "Switzerland"
    if t.endswith(".MI"): return "Italy"
    if t.endswith(".MC"): return "Spain"
    if t.endswith(".CO"): return "Denmark"
    if t.endswith(".ST"): return "Sweden"
    return "US"


# ── SCORING ───────────────────────────────────────────────
def score_val(pe, ev, fcfy, peg):
    def r(v, ts, ss):
        if v is None: return None
        for t,s in zip(ts,ss):
            if v < t: return s
        return ss[-1]
    pe_s  = r(pe,  [15,25,35,50], [5,4,3,2])
    ev_s  = r(ev,  [8,15,20,30],  [5,4,3,2])
    fy_s  = None if fcfy is None else (5 if fcfy>7 else 4 if fcfy>4 else 3 if fcfy>2 else 2 if fcfy>1 else 1)
    pg_s  = r(peg, [1,1.5,2,3],   [5,4,3,2])
    vals  = [x for x in [pe_s,ev_s,fy_s,pg_s] if x is not None]
    return sum(vals)/len(vals) if vals else None

def score_growth(rg, eg, rc, ef):
    rr = lambda v: None if v is None else (5 if v>20 else 4 if v>15 else 3 if v>10 else 2 if v>5 else 1)
    vals = [x for x in [rr(rg),rr(eg),rr(rc),rr(ef)] if x is not None]
    return sum(vals)/len(vals) if vals else None

def score_quality(roic, gm, om, fm):
    rr = lambda v: None if v is None else (5 if v>20 else 4 if v>15 else 3 if v>10 else 2 if v>5 else 1)
    rm = lambda v: None if v is None else (5 if v>50 else 4 if v>35 else 3 if v>20 else 2 if v>10 else 1)
    ro = lambda v: None if v is None else (5 if v>25 else 4 if v>15 else 3 if v>8  else 2 if v>3  else 1)
    rf = lambda v: None if v is None else (5 if v>20 else 4 if v>12 else 3 if v>6  else 2 if v>2  else 1)
    vals = [x for x in [rr(roic),rm(gm),ro(om),rf(fm)] if x is not None]
    return sum(vals)/len(vals) if vals else None

def score_risk(nd, ci, beta, bb):
    nd_s  = None if nd   is None else (5 if nd<=0 else 4 if nd<1 else 3 if nd<2 else 2 if nd<3.5 else 1)
    ci_s  = None if ci   is None else (5 if ci<3  else 4 if ci<8 else 3 if ci<15 else 2 if ci<25 else 1)
    bt_s  = None if beta is None else (5 if beta<0.8 else 4 if beta<1.1 else 3 if beta<1.4 else 2 if beta<1.8 else 1)
    bb_s  = 5 if bb=="buybacks" else 2 if bb=="dilution" else None
    vals  = [x for x in [nd_s,ci_s,bt_s,bb_s] if x is not None]
    return sum(vals)/len(vals) if vals else None

def composite(v,g,q,r):
    parts,weights=[],[]
    for a,w in [(v,.30),(g,.30),(q,.25),(r,.15)]:
        if a is not None: parts.append(a*w); weights.append(w)
    if not parts: return None
    return min(100, round((sum(parts)/5)*100, 1))


# ── SCREENER FETCH ────────────────────────────────────────
def fetch_for_screener(ticker):
    try:
        t    = yf.Ticker(ticker)
        info = t.info
        if not info: return None

        market_cap = safe(info.get("marketCap"))
        if not market_cap or market_cap < 1e9: return None

        net_income = safe(info.get("netIncomeToCommon"))
        fcf        = safe(info.get("freeCashflow"))
        if not net_income or net_income <= 0: return None
        if not fcf or fcf <= 0: return None

        price       = safe(info.get("currentPrice") or info.get("regularMarketPrice"))
        forward_pe  = safe(info.get("forwardPE"))
        ev_ebitda   = safe(info.get("enterpriseToEbitda"))
        peg         = safe(info.get("pegRatio"))
        rev_growth  = pct(info.get("revenueGrowth"))
        eps_growth  = pct(info.get("earningsGrowth"))
        op_margin   = pct(info.get("operatingMargins"))
        gross_margin= pct(info.get("grossMargins"))
        total_rev   = safe(info.get("totalRevenue"))
        ebitda      = safe(info.get("ebitda"))
        total_debt  = safe(info.get("totalDebt"))
        total_cash  = safe(info.get("totalCash"))
        beta        = safe(info.get("beta"))
        fwd_eps     = safe(info.get("forwardEps"))
        trail_eps   = safe(info.get("trailingEps"))

        fcf_yield  = round((fcf/market_cap)*100,2) if fcf and market_cap else None
        fcf_margin = round((fcf/total_rev)*100,2)  if fcf and total_rev  else None
        net_debt   = (total_debt-total_cash) if total_debt is not None and total_cash is not None else None
        net_debt_eb= round(net_debt/ebitda,2) if net_debt is not None and ebitda and ebitda>0 else None
        eps_fwd_g  = round(((fwd_eps-trail_eps)/abs(trail_eps))*100,2) if fwd_eps and trail_eps and trail_eps!=0 else None

        # Hard filters
        if forward_pe  and forward_pe  >= 40: return None
        if eps_growth  and eps_growth  <  8:  return None
        if rev_growth  and rev_growth  <  5:  return None
        if fcf_yield   and fcf_yield   <= 0:  return None
        if net_debt_eb and net_debt_eb >= 3:  return None

        # ROIC
        roic = None
        try:
            ebit     = safe(info.get("ebit"))
            tax_rate = safe(info.get("effectiveTaxRate")) or 0.21
            bs = t.balance_sheet
            if bs is not None and not bs.empty and ebit:
                ta_key = next((k for k in bs.index if "Total Assets" in k), None)
                cl_key = next((k for k in bs.index if "Current Liabilities" in k), None)
                if ta_key and cl_key:
                    ta=float(bs.loc[ta_key].iloc[0]); cl=float(bs.loc[cl_key].iloc[0])
                    if (ta-cl)>0: roic=round((ebit*(1-tax_rate)/(ta-cl))*100,2)
        except: pass

        # Capex + buybacks
        capex_intensity=None; buyback_flag=None
        try:
            cf_stmt=t.cashflow
            if cf_stmt is not None and not cf_stmt.empty:
                ck=next((k for k in cf_stmt.index if "Capital Expenditure" in k),None)
                rk=next((k for k in cf_stmt.index if "Repurchase" in k or "Buyback" in k),None)
                if ck and total_rev:
                    capex_intensity=round(abs(float(cf_stmt.loc[ck].iloc[0]))/total_rev*100,2)
                if rk:
                    buyback_flag="buybacks" if float(cf_stmt.loc[rk].iloc[0])<0 else "dilution"
        except: pass

        # 2yr CAGR
        rev_cagr=None
        try:
            fins=t.financials
            if fins is not None and not fins.empty:
                rk=next((k for k in fins.index if "Total Revenue" in k),None)
                if rk:
                    rr=fins.loc[rk].dropna()
                    if len(rr)>=3 and float(rr.iloc[2])>0:
                        rev_cagr=round(((float(rr.iloc[0])/float(rr.iloc[2]))**0.5-1)*100,2)
        except: pass

        v_avg=score_val(forward_pe,ev_ebitda,fcf_yield,peg)
        g_avg=score_growth(rev_growth,eps_growth,rev_cagr,eps_fwd_g)
        q_avg=score_quality(roic,gross_margin,op_margin,fcf_margin)
        r_avg=score_risk(net_debt_eb,capex_intensity,beta,buyback_flag)
        total=composite(v_avg,g_avg,q_avg,r_avg)

        if total is None or total<40: return None

        def rating(s):
            if s is None: return "—"
            if s>=90: return "Strong Buy"
            if s>=76: return "Buy"
            if s>=60: return "Hold"
            return "Exclude"

        return {
            "ticker":ticker,"name":info.get("longName") or info.get("shortName") or ticker,
            "region":region(ticker),"exchange":info.get("exchange",""),
            "sector":info.get("sector",""),"industry":info.get("industry",""),
            "marketCap":fmt_large(market_cap),"marketCapRaw":market_cap,
            "price":price,"currency":info.get("currency","USD"),
            "forwardPE":round(forward_pe,1) if forward_pe else None,
            "evEbitda":round(ev_ebitda,1) if ev_ebitda else None,
            "fcfYield":fcf_yield,"peg":round(peg,2) if peg else None,
            "revGrowth":rev_growth,"epsGrowth":eps_growth,
            "revCagr":rev_cagr,"epsFwdGrowth":eps_fwd_g,
            "opMargin":op_margin,"grossMargin":gross_margin,
            "fcfMargin":fcf_margin,"roic":roic,
            "netDebtEbitda":net_debt_eb,"capexIntensity":capex_intensity,
            "beta":beta,"buybackFlag":buyback_flag,
            "vScore":round(v_avg,2) if v_avg else None,
            "gScore":round(g_avg,2) if g_avg else None,
            "qScore":round(q_avg,2) if q_avg else None,
            "rScore":round(r_avg,2) if r_avg else None,
            "totalScore":total,"rating":rating(total),
        }
    except: return None


# ── ROUTES ────────────────────────────────────────────────
@app.route("/")
def health():
    return jsonify({"status":"ok","service":"share-tracker"})

@app.route("/quote/<ticker>")
def quote(ticker):
    try:
        info=yf.Ticker(ticker.upper()).info
        price=safe(info.get("currentPrice") or info.get("regularMarketPrice"))
        prev =safe(info.get("previousClose") or info.get("regularMarketPreviousClose"))
        change    =round(price-prev,4) if price and prev else None
        change_pct=round((change/prev)*100,4) if change and prev else None
        market_cap=safe(info.get("marketCap"))
        fcf       =safe(info.get("freeCashflow"))
        fcf_yield =round((fcf/market_cap)*100,2) if fcf and market_cap else None
        return jsonify({
            "ticker":ticker.upper(),"name":info.get("longName") or info.get("shortName") or ticker.upper(),
            "price":price,"change":change,"changePct":change_pct,
            "open":safe(info.get("open")),"high":safe(info.get("dayHigh")),"low":safe(info.get("dayLow")),
            "week52High":safe(info.get("fiftyTwoWeekHigh")),"week52Low":safe(info.get("fiftyTwoWeekLow")),
            "volume":fmt_large(info.get("volume")),"marketCap":fmt_large(market_cap),
            "currency":info.get("currency","USD"),"marketState":info.get("marketState","CLOSED"),
            "forwardPE":safe(info.get("forwardPE")),"epsGrowth":pct(info.get("earningsGrowth")),"fcfYield":fcf_yield,
        })
    except Exception as e:
        return jsonify({"error":str(e),"ticker":ticker.upper()}),500

@app.route("/detail/<ticker>")
def detail(ticker):
    try:
        t=yf.Ticker(ticker.upper()); info=t.info
        price=safe(info.get("currentPrice") or info.get("regularMarketPrice"))
        prev =safe(info.get("previousClose"))
        change    =round(price-prev,4) if price and prev else None
        change_pct=round((change/prev)*100,4) if change and prev else None
        target=safe(info.get("targetMeanPrice"))
        upside=round(((target-price)/price)*100,2) if target and price else None
        market_cap=safe(info.get("marketCap"))
        fcf=safe(info.get("freeCashflow")); op_cf=safe(info.get("operatingCashflow"))
        total_rev=safe(info.get("totalRevenue")); ebitda=safe(info.get("ebitda"))
        forward_pe=safe(info.get("forwardPE")); ev_ebitda=safe(info.get("enterpriseToEbitda"))
        peg=safe(info.get("pegRatio"))
        fcf_yield =round((fcf/market_cap)*100,2) if fcf and market_cap else None
        fcf_margin=round((fcf/total_rev)*100,2)  if fcf and total_rev  else None
        rev_growth=pct(info.get("revenueGrowth")); eps_growth=pct(info.get("earningsGrowth"))
        fwd_eps=safe(info.get("forwardEps")); trail_eps=safe(info.get("trailingEps"))
        eps_fwd_g=round(((fwd_eps-trail_eps)/abs(trail_eps))*100,2) if fwd_eps and trail_eps and trail_eps!=0 else None

        rev_cagr=None
        try:
            fins=t.financials
            if fins is not None and not fins.empty:
                rk=next((k for k in fins.index if "Total Revenue" in k),None)
                if rk:
                    r=fins.loc[rk].dropna()
                    if len(r)>=3 and float(r.iloc[2])>0:
                        rev_cagr=round(((float(r.iloc[0])/float(r.iloc[2]))**0.5-1)*100,2)
        except: pass

        gross_margin=pct(info.get("grossMargins")); op_margin=pct(info.get("operatingMargins"))
        net_margin=pct(info.get("profitMargins")); roe=pct(info.get("returnOnEquity")); roa=pct(info.get("returnOnAssets"))

        roic=None
        try:
            ebit=safe(info.get("ebit")); tax_rate=safe(info.get("effectiveTaxRate")) or 0.21
            bs=t.balance_sheet
            if bs is not None and not bs.empty and ebit:
                ta_key=next((k for k in bs.index if "Total Assets" in k),None)
                cl_key=next((k for k in bs.index if "Current Liabilities" in k),None)
                if ta_key and cl_key:
                    ta=float(bs.loc[ta_key].iloc[0]); cl=float(bs.loc[cl_key].iloc[0])
                    if (ta-cl)>0: roic=round((ebit*(1-tax_rate)/(ta-cl))*100,2)
        except: pass

        op_leverage=None
        try:
            fins2=t.financials
            if fins2 is not None and not fins2.empty:
                oi_key=next((k for k in fins2.index if "Operating Income" in k),None)
                rv_key=next((k for k in fins2.index if "Total Revenue" in k),None)
                if oi_key and rv_key:
                    oi=fins2.loc[oi_key].dropna(); rv=fins2.loc[rv_key].dropna()
                    if len(oi)>=2 and len(rv)>=2:
                        op_leverage=round(float(oi.iloc[0])/float(rv.iloc[0])*100-float(oi.iloc[1])/float(rv.iloc[1])*100,2)
        except: pass

        total_debt=safe(info.get("totalDebt")); total_cash=safe(info.get("totalCash"))
        net_debt=(total_debt-total_cash) if total_debt is not None and total_cash is not None else None
        net_debt_eb=round(net_debt/ebitda,2) if net_debt is not None and ebitda and ebitda>0 else None
        beta=safe(info.get("beta"))

        capex_intensity=None; buyback_flag=None
        try:
            cf_stmt=t.cashflow
            if cf_stmt is not None and not cf_stmt.empty:
                ck=next((k for k in cf_stmt.index if "Capital Expenditure" in k),None)
                rk=next((k for k in cf_stmt.index if "Repurchase" in k or "Buyback" in k),None)
                if ck and total_rev: capex_intensity=round(abs(float(cf_stmt.loc[ck].iloc[0]))/total_rev*100,2)
                if rk: buyback_flag="buybacks" if float(cf_stmt.loc[rk].iloc[0])<0 else "dilution"
        except: pass

        fcf_history={}
        try:
            cf_stmt=t.cashflow
            if cf_stmt is not None and not cf_stmt.empty:
                ok=next((k for k in cf_stmt.index if "Operating Cash Flow" in k),None)
                ck=next((k for k in cf_stmt.index if "Capital Expenditure" in k),None)
                for col in list(cf_stmt.columns)[:4]:
                    year=str(col)[:4]
                    o=float(cf_stmt.loc[ok][col]) if ok else 0
                    c=float(cf_stmt.loc[ck][col]) if ck else 0
                    fcf_history[year]=round(o+c,0)
        except: pass

        return jsonify({
            "ticker":ticker.upper(),"name":info.get("longName") or ticker.upper(),
            "sector":info.get("sector",""),"industry":info.get("industry",""),
            "description":(info.get("longBusinessSummary") or "")[:600],
            "recommendation":info.get("recommendationKey","").replace("_"," ").title(),
            "numAnalysts":safe(info.get("numberOfAnalystOpinions")),
            "price":price,"change":change,"changePct":change_pct,
            "targetPrice":target,"upside":upside,"beta":beta,"marketCap":fmt_large(market_cap),
            "valuation":{"forwardPE":forward_pe,"trailingPE":safe(info.get("trailingPE")),
                         "evEbitda":ev_ebitda,"evRevenue":safe(info.get("enterpriseToRevenue")),
                         "fcfYield":fcf_yield,"peg":peg,
                         "ps":safe(info.get("priceToSalesTrailing12Months")),"pb":safe(info.get("priceToBook"))},
            "growth":{"revGrowth":rev_growth,"epsGrowth":eps_growth,
                      "revCagr2yr":rev_cagr,"epsFwdGrowth":eps_fwd_g,"fwdEps":fwd_eps,"trailEps":trail_eps},
            "quality":{"grossMargin":gross_margin,"opMargin":op_margin,"netMargin":net_margin,
                       "fcfMargin":fcf_margin,"roic":roic,"roe":roe,"roa":roa,"opLeverage":op_leverage},
            "risk":{"netDebtEbitda":net_debt_eb,"debtEquity":round(info.get("debtToEquity",0)/100,2) if info.get("debtToEquity") else None,
                    "currentRatio":safe(info.get("currentRatio")),
                    "totalDebt":fmt_large(total_debt),"totalCash":fmt_large(total_cash),
                    "netDebt":fmt_large(net_debt),"capexIntensity":capex_intensity,
                    "buybackFlag":buyback_flag,"beta":beta},
            "cashflow":{"freeCashflow":fmt_large(fcf),"operatingCF":fmt_large(op_cf),
                        "fcfYield":fcf_yield,"fcfMargin":fcf_margin,"fcfHistory":fcf_history},
        })
    except Exception as e:
        return jsonify({"error":str(e),"ticker":ticker.upper()}),500

@app.route("/screener/start",methods=["POST"])
def screener_start():
    global _screener_cache
    if _screener_cache["running"]: return jsonify({"status":"already_running"})
    _screener_cache={"data":None,"ts":0,"running":True,"progress":0,"total":len(ALL_TICKERS),"status":"running"}
    def run():
        results=[]; done=0
        with ThreadPoolExecutor(max_workers=8) as ex:
            futures={ex.submit(fetch_for_screener,t):t for t in ALL_TICKERS}
            for fut in as_completed(futures):
                done+=1; _screener_cache["progress"]=done
                r=fut.result()
                if r: results.append(r)
        results.sort(key=lambda x:x["totalScore"] or 0,reverse=True)
        _screener_cache.update({"data":results,"ts":time.time(),"running":False,"status":"done"})
        print(f"  Screener complete — {len(results)} stocks passed")
    threading.Thread(target=run,daemon=True).start()
    return jsonify({"status":"started"})

@app.route("/screener/status")
def screener_status():
    c=_screener_cache
    return jsonify({"status":c["status"],"progress":c["progress"],"total":c["total"],
                    "count":len(c["data"]) if c["data"] else 0,"ts":c["ts"]})

@app.route("/screener/results")
def screener_results():
    if not _screener_cache["data"]: return jsonify({"results":[],"count":0})
    return jsonify({"results":_screener_cache["data"],"count":len(_screener_cache["data"])})

if __name__=="__main__":
    port=int(os.environ.get("PORT",5050))
    print(f"\n  Share Tracker Backend")
    print(f"  ─────────────────────────────────")
    print(f"  Running at: http://localhost:{port}")
    print(f"  Press Ctrl+C to stop\n")
    app.run(host="0.0.0.0",port=port,debug=False)
