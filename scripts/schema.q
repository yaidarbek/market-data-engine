/ Market Data Engine - KDB+ Schema
/ Start with: q schema.q -p 5001

/ Trade table - main time-series store
trades:([]
    time:`timestamp$();
    symbol:`symbol$();
    price:`float$();
    size:`float$();
    tstamp:`long$();
    side:`symbol$()
);

/ Order book snapshots (top of book)
orderbook:([]
    time:`timestamp$();
    symbol:`symbol$();
    bid_price:`float$();
    bid_size:`float$();
    ask_price:`float$();
    ask_size:`float$();
    spread:`float$()
);

/ Aggregated bars (1-minute OHLCV)
bars:([]
    time:`timestamp$();
    symbol:`symbol$();
    open:`float$();
    high:`float$();
    low:`float$();
    close:`float$();
    volume:`float$();
    vwap:`float$();
    count:`long$()
);

/ Index on symbol for fast lookups
`symbol xasc `trades;
`symbol xasc `orderbook;

\echo "Schema loaded. Tables: trades, orderbook, bars"
\echo "Listening on port 5001"
