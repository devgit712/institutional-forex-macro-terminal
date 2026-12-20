# Institutional Forex & Macro Intelligence Terminal

    pip install -r requirements.txt
    copy .env.example .env      (then add FRED_API_KEY and TWELVE_DATA_API_KEY)
    uvicorn main:app --port 8000        open http://localhost:8000

## Refresh Now
Runs every feed, then recalculates currency scores and pair bias, and reports each feed as OK, PARTIAL, EMPTY, FAILED or SKIPPED.
Only one refresh can run at a time (a second request gets "busy"). Empty or failed responses never overwrite stored data.
Each feed has a short cooldown (Twelve Data 2 min) to protect free-plan quotas.

## Data states
LIVE (market open, quote under 15 min old), DELAYED (Yahoo or older quotes), LAST CLOSE (daily series), MONTHLY (OECD yields on FRED, updated monthly and flagged).
Missing data is N/A. Central-bank rates in CENTRAL_BANKS (main.py) are MANUAL entries, not fetched.

## Not built yet
Rate-futures probabilities (CME FedWatch is not free), Treasury futures, non-US auction calendars, daily non-US 2Y/10Y yields,
real/breakeven yields outside the US, revision-aware surprise scoring. See the roadmap in the chat reply.
