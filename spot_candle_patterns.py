def classify_spot_3m(candles) -> str:
    """Zero-dependency 3-minute NIFTY_SPOT candlestick pattern classifier."""
    bars = list(candles or [])
    if not bars:
        return "NONE"

    c1 = bars[-1]
    o1, h1, l1, cl1 = float(c1.open), float(c1.high), float(c1.low), float(c1.close)
    rng1 = h1 - l1
    if rng1 <= 0:
        return "DOJI_CHOP"

    body1 = abs(cl1 - o1)
    upper1 = h1 - max(o1, cl1)
    lower1 = min(o1, cl1) - l1
    bull1 = cl1 > o1
    bear1 = cl1 < o1

    # 3-bar Morning / Evening Star
    if len(bars) >= 3:
        c0, cm = bars[-3], bars[-2]
        rng0 = float(c0.high) - float(c0.low)
        rngm = float(cm.high) - float(cm.low)
        body0 = abs(float(c0.close) - float(c0.open))
        bodym = abs(float(cm.close) - float(cm.open))
        mid0 = (float(c0.open) + float(c0.close)) / 2.0
        if rng0 > 0 and rngm > 0 and body0 >= 0.5 * rng0 and bodym <= 0.35 * rngm:
            if float(c0.close) < float(c0.open) and bull1 and body1 >= 0.5 * rng1 and cl1 > mid0:
                return "MORNING_STAR"
            if float(c0.close) > float(c0.open) and bear1 and body1 >= 0.5 * rng1 and cl1 < mid0:
                return "EVENING_STAR"

    # 2-bar Bullish / Bearish Engulfing
    if len(bars) >= 2:
        c0 = bars[-2]
        o0, cl0 = float(c0.open), float(c0.close)
        body0 = abs(cl0 - o0)
        if body0 > 0 and body1 > body0:
            if cl0 < o0 and bull1 and o1 <= cl0 and cl1 >= o0:
                return "BULL_ENGULF"
            if cl0 > o0 and bear1 and o1 >= cl0 and cl1 <= o0:
                return "BEAR_ENGULF"

    # Single-bar Pin Bars / Hammers / Marubozu / Doji Chop
    if lower1 >= 2.0 * max(body1, 0.5) and upper1 <= 0.25 * rng1 and body1 <= 0.35 * rng1:
        return "HAMMER"
    if upper1 >= 2.0 * max(body1, 0.5) and lower1 <= 0.25 * rng1 and body1 <= 0.35 * rng1:
        return "SHOOTING_STAR"
    if body1 >= 0.72 * rng1:
        return "BULL_MARUBOZU" if bull1 else "BEAR_MARUBOZU"
    if body1 <= 0.22 * rng1:
        return "DOJI_CHOP"

    return "BULL_BAR" if bull1 else ("BEAR_BAR" if bear1 else "NONE")

def classify_market_sentiment(
    spot: float,
    live_fut: float,
    atm_strike: float,
    tz_hi: float,
    tz_lo: float,
    atm_ce: float,
    atm_pe: float,
    candles=None,
) -> str:
    """Composite intraday market sentiment: BULLISH, BEARISH, or NEUTRAL."""
    score = 0
    if tz_hi > 0 and spot > tz_hi:
        score += 1
    elif tz_lo > 0 and spot < tz_lo:
        score -= 1

    if atm_strike > 0:
        if spot > atm_strike and atm_ce > atm_pe:
            score += 1
        elif spot < atm_strike and atm_pe > atm_ce:
            score -= 1

    if live_fut > spot + 2.0:
        score += 1
    elif live_fut < spot - 2.0:
        score -= 1

    bars = list(candles or [])
    if bars:
        last = bars[-1]
        if float(last.close) > float(last.open):
            score += 1
        elif float(last.close) < float(last.open):
            score -= 1

    if score >= 2:
        return "BULLISH"
    if score <= -2:
        return "BEARISH"
    return "NEUTRAL"
