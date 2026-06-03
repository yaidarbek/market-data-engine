/ Market Data Engine - Analytics Functions
/ Load after schema.q: \l analytics.q

/ VWAP - Volume Weighted Average Price
/ Usage: vwap[`BTCUSDT; 1]  -> VWAP over last 1 hour
vwap:{[sym;hours]
    select vwap: size wavg price,
           total_volume: sum size,
           tick_count: count i,
           from_time: min time,
           to_time: max time
    from trades
    where symbol=sym, time>.z.p-hours*0D01:00, size>0
 };

/ Price momentum (rate of change over N ticks)
/ Usage: momentum[`BTCUSDT; 100]  -> momentum over last 100 trades
momentum:{[sym;n]
    t: select price from trades where symbol=sym, size>0;
    prices: t`price;
    current: last prices;
    past: first (neg n)#prices;
    `symbol`momentum`price_now`price_past`window!(sym; (current%past)-1; current; past; n)
 };

/ Volume spike detection
/ Usage: volspikes[`BTCUSDT; 2.0]  -> minutes where volume > 2x average
volspikes:{[sym;threshold]
    t: select vol:sum size by 1 xbar time.minute
       from trades where symbol=sym, size>0;
    avg_vol: exec avg vol from t;
    select time_bucket: time, volume: vol, avg_volume: avg_vol, ratio: vol%avg_vol
    from t where vol > threshold * avg_vol
 };

/ Best bid/ask spread over time
/ Usage: spread_history[`BTCUSDT; 60]  -> spread over last 60 minutes
spread_history:{[sym;minutes]
    select time, spread, mid: 0.5*(bid_price+ask_price)
    from orderbook
    where symbol=sym, time>.z.p-minutes*0D00:01
 };

/ OHLCV bar aggregation (on-the-fly from trades)
/ Usage: ohlcv[`BTCUSDT; 5]  -> 5-minute bars
ohlcv:{[sym;mins]
    select open: first price,
           high: max price,
           low: min price,
           close: last price,
           volume: sum size,
           vwap: size wavg price,
           count: count i
    by mins xbar time.minute
    from trades
    where symbol=sym, size>0
 };

/ Rolling VWAP (sliding window)
/ Usage: rolling_vwap[`BTCUSDT; 1000]  -> rolling VWAP over last 1000 ticks
rolling_vwap:{[sym;n]
    t: select price, size from trades where symbol=sym, size>0;
    recent: (neg n)#t;
    exec size wavg price from recent
 };

/ Trade imbalance (buy vs sell pressure)
/ Usage: imbalance[`BTCUSDT; 0D00:05]  -> 5-minute buy/sell imbalance
imbalance:{[sym;window]
    t: select side, size from trades
       where symbol=sym, time>.z.p-window, size>0;
    buys: exec sum size from t where side=`B;
    sells: exec sum size from t where side=`S;
    total: buys + sells;
    `buy_volume`sell_volume`total_volume`imbalance!(buys; sells; total; (buys-sells)%total)
 };

/ Top-of-book statistics
/ Usage: tob_stats[`BTCUSDT]
tob_stats:{[sym]
    select avg_spread: avg spread,
           min_spread: min spread,
           max_spread: max spread,
           avg_bid_size: avg bid_size,
           avg_ask_size: avg ask_size,
           tick_count: count i
    from orderbook where symbol=sym
 };

\echo "Analytics functions loaded: vwap, momentum, volspikes, spread_history, ohlcv, rolling_vwap, imbalance, tob_stats"
