"""Multi-publisher RSS ingestion with freshness, deduplication and 429 protection."""
import calendar
import email.utils
import random
import time
from datetime import datetime, timedelta, timezone

import feedparser
import requests
import truststore

from config.companies import COMPANIES
from config.rss_sources import RSS_FEEDS
from config.settings import (
    HTTP_TIMEOUT_SECONDS, MAX_RETRIES, NEWS_MAX_AGE_MINUTES,
    RSS_MIN_REQUEST_INTERVAL_SECONDS, RSS_BACKOFF_MAX_SECONDS,
)
from producers.news.company_filter import find_matching_companies
from producers.news.financial_filter import evaluate_financial_news

truststore.inject_into_ssl()

FINANCIAL_NEWS_TERMS = (
    'earnings OR revenue OR profit OR "financial results" OR acquisition '
    'OR contract OR expansion OR investment OR dividend OR fundraising '
    'OR regulatory OR order OR partnership OR merger OR debt OR "market share" '
    'OR analyst OR brokerage OR "target price" OR "shares rise" OR "shares fall" '
    'OR guidance OR outlook OR capex OR loan OR credit OR inflation OR interest rate '
    'OR IPO OR buyback OR stake OR approval OR litigation OR export OR import '
    'OR production OR demand OR supply OR tariff OR commodity'
)
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; FinTelNewsBot/2.0; +https://example.org/fintel)"}
_session = requests.Session()
_last_request_at = 0.0


def _throttle():
    global _last_request_at
    gap = RSS_MIN_REQUEST_INTERVAL_SECONDS - (time.monotonic() - _last_request_at)
    if gap > 0:
        time.sleep(gap)


def _get(url, params=None, timeout=HTTP_TIMEOUT_SECONDS):
    """GET with Retry-After-aware exponential backoff for 429/5xx."""
    global _last_request_at
    for attempt in range(MAX_RETRIES + 1):
        _throttle()
        try:
            response = _session.get(url, params=params, headers=HEADERS, timeout=timeout)
            _last_request_at = time.monotonic()
            if response.status_code == 429 or response.status_code in (500, 502, 503, 504):
                if attempt >= MAX_RETRIES:
                    response.raise_for_status()
                retry_after = response.headers.get("Retry-After")
                try:
                    wait = float(retry_after) if retry_after else min(2 ** (attempt + 1), RSS_BACKOFF_MAX_SECONDS)
                except ValueError:
                    try:
                        retry_date = email.utils.parsedate_to_datetime(retry_after)
                        wait = max(0, (retry_date - datetime.now(timezone.utc)).total_seconds())
                    except Exception:
                        wait = min(2 ** (attempt + 1), RSS_BACKOFF_MAX_SECONDS)
                wait = min(max(wait, 1) + random.uniform(0, 0.5), RSS_BACKOFF_MAX_SECONDS)
                print(f"[RSS RETRY] HTTP {response.status_code}; waiting {wait:.1f}s")
                time.sleep(wait)
                continue
            response.raise_for_status()
            return response
        except requests.RequestException:
            if attempt >= MAX_RETRIES:
                raise
            wait = min(2 ** (attempt + 1), RSS_BACKOFF_MAX_SECONDS) + random.uniform(0, 0.5)
            time.sleep(wait)
    raise RuntimeError("RSS request retries exhausted")


def _published_at(entry):
    parsed = entry.get("published_parsed") or entry.get("updated_parsed")
    if parsed:
        return datetime.fromtimestamp(calendar.timegm(parsed), timezone.utc)
    raw = entry.get("published") or entry.get("updated")
    if raw:
        try:
            dt = email.utils.parsedate_to_datetime(raw)
            return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
        except Exception:
            return None
    return None


def _within_freshness(dt, now=None):
    now = now or datetime.now(timezone.utc)
    return dt is not None and timedelta(0) <= now - dt <= timedelta(minutes=NEWS_MAX_AGE_MINUTES)


def _entry_to_article(entry, source_name):
    source = entry.get("source", {})
    publisher = source.get("title", source_name) if isinstance(source, dict) else source_name
    dt = _published_at(entry)
    return {
        "title": entry.get("title", "").strip(),
        "summary": entry.get("summary", entry.get("description", "")),
        "link": entry.get("link", ""),
        "guid": entry.get("id") or entry.get("guid"),
        "published": entry.get("published") or entry.get("updated"),
        "published_at": dt.isoformat() if dt else None,
        "publisher": publisher or source_name,
        "retrieved_via": source_name,
    }


def validate_article(article, expected_symbol):
    headline, description = article.get("title", ""), article.get("summary", "")
    matches = find_matching_companies(headline, description)
    if expected_symbol not in matches:
        return False, {"category": "company_mismatch", "score": 0, "reason": "Article does not sufficiently identify the expected company."}
    result = evaluate_financial_news(headline, description, article.get("publisher", ""))
    return result.accepted, {"category": result.category, "score": result.score, "reason": result.reason}


def _collect_direct_feeds(timeout):
    articles, successful_sources = [], []
    stale_or_undated = 0
    for source in RSS_FEEDS:
        if not source.get("enabled") or source.get("method") != "rss":
            continue
        try:
            response = _get(source["url"], timeout=timeout)
            parsed = feedparser.parse(response.content)
            if getattr(parsed, "bozo", False) and not parsed.entries:
                raise ValueError(str(parsed.get("bozo_exception", "Invalid RSS feed")))
            source_now = datetime.now(timezone.utc)
            source_fresh = 0
            source_old = 0
            source_missing = 0
            source_future = 0

            print(f"\\n[RSS TIMESTAMP INSPECTION] {source['source']} | showing up to 10 entries")
            for entry_index, entry in enumerate(parsed.entries):
                item = _entry_to_article(entry, source["source"])
                published = datetime.fromisoformat(item["published_at"]) if item["published_at"] else None

                # Diagnostic output only: show the publisher's original timestamp,
                # normalized UTC timestamp, and calculated age before filtering.
                if entry_index < 10:
                    raw_published = entry.get("published")
                    raw_updated = entry.get("updated")
                    if published is not None:
                        age_minutes = (source_now - published).total_seconds() / 60
                        print(
                            f"[ARTICLE TIME {entry_index + 1}] "
                            f"title={item['title'][:100]!r} | "
                            f"published_raw={raw_published!r} | "
                            f"updated_raw={raw_updated!r} | "
                            f"published_utc={published.isoformat()} | "
                            f"age_minutes={age_minutes:.1f}"
                        )
                    else:
                        print(
                            f"[ARTICLE TIME {entry_index + 1}] "
                            f"title={item['title'][:100]!r} | "
                            f"published_raw={raw_published!r} | "
                            f"updated_raw={raw_updated!r} | "
                            "published_utc=MISSING/UNPARSEABLE | age_minutes=UNKNOWN"
                        )

                if published is None:
                    source_missing += 1
                elif published > source_now:
                    source_future += 1
                elif _within_freshness(published, source_now):
                    source_fresh += 1
                else:
                    source_old += 1

                if item["link"] and _within_freshness(published, source_now):
                    articles.append(item)

            stale_or_undated += source_old + source_missing + source_future
            successful_sources.append(source["source"])
            print(
                f"[RSS SOURCE OK] {source['source']}: {len(parsed.entries)} candidates | "
                f"fresh={source_fresh} older_than_limit={source_old} "
                f"missing_or_unparseable={source_missing} future_timestamp={source_future}"
            )
        except Exception as exc:
            print(f"[RSS SOURCE FAILED] {source['source']}: {exc}")
    print(f"[RSS FRESHNESS] fresh_candidates={len(articles)} stale_or_missing_timestamp={stale_or_undated}")
    return articles, successful_sources


def _google_fallback(timeout):
    """Single broad Google News request; company matching happens locally."""
    source = next((x for x in RSS_FEEDS if x.get("source") == "Google News RSS" and x.get("enabled")), None)
    if not source:
        return [], []
    query = f'(India OR NSE OR BSE OR Indian companies) ({FINANCIAL_NEWS_TERMS}) when:30m'
    try:
        response = _get(source["url"], params={"q": query, "hl": "en-IN", "gl": "IN", "ceid": "IN:en"}, timeout=timeout)
        parsed = feedparser.parse(response.content)
        articles = [_entry_to_article(entry, "Google News RSS") for entry in parsed.entries]
        articles = [item for item in articles if item.get("link")]
        print(f"[GOOGLE FALLBACK OK] candidates={len(articles)} (single shared query)")
        return articles, list(COMPANIES)
    except Exception as exc:
        print(f"[GOOGLE FALLBACK FAILED] {exc}")
        return [], []


def _map_and_filter(raw_articles, checkpoints=None, initial=False):
    now = datetime.now(timezone.utc)
    seen = set()
    output, successful_symbols = [], set()
    rejection_counts = {"stale_or_missing_timestamp": 0, "duplicate_url": 0, "no_company_match": 0, "checkpoint_old": 0, "financial_filter_rejected": 0}
    checkpoints = checkpoints or {}
    for raw in raw_articles:
        published = datetime.fromisoformat(raw["published_at"]) if raw.get("published_at") else None
        if not _within_freshness(published, now):
            rejection_counts["stale_or_missing_timestamp"] += 1
            continue
        link = raw.get("link", "")
        if not link or link in seen:
            rejection_counts["duplicate_url"] += 1
            continue
        seen.add(link)
        matches = find_matching_companies(raw.get("title", ""), raw.get("summary", ""))
        if not matches:
            rejection_counts["no_company_match"] += 1
            continue
        for symbol in matches:
            checkpoint_value = checkpoints.get(symbol)
            if not initial and checkpoint_value:
                checkpoint = datetime.fromisoformat(checkpoint_value)
                if checkpoint.tzinfo is None:
                    checkpoint = checkpoint.replace(tzinfo=timezone.utc)
                if published <= checkpoint:
                    rejection_counts["checkpoint_old"] += 1
                    continue
            accepted, result = validate_article(raw, symbol)
            if not accepted:
                rejection_counts["financial_filter_rejected"] += 1
                continue
            article = dict(raw)
            article.update({
                "company_symbol": symbol,
                "company_name": COMPANIES[symbol]["name"],
                "filter_result": result,
            })
            output.append(article)
            successful_symbols.add(symbol)
    output.sort(key=lambda a: a.get("published_at") or "")
    print("[ARTICLE FILTER DIAGNOSTICS] " + " | ".join(f"{key}={value}" for key, value in rejection_counts.items()))
    return output, sorted(successful_symbols)


def fetch_initial_news(timeout=HTTP_TIMEOUT_SECONDS):
    print("\n[FINTEL] Initial multi-source news collection; freshness limit: %s minutes" % NEWS_MAX_AGE_MINUTES)
    raw, sources = _collect_direct_feeds(timeout)
    articles, matched = _map_and_filter(raw, initial=True)
    if not articles:
        print("[FALLBACK] No qualifying direct-feed articles; trying one shared Google News query")
        fallback_raw, fallback_symbols = _google_fallback(timeout)
        fallback_articles, fallback_matched = _map_and_filter(fallback_raw, initial=True)
        raw.extend(fallback_raw)
        articles.extend(fallback_articles)
        matched = sorted(set(matched).union(fallback_matched, fallback_symbols))
    if sources:
        matched = sorted(set(matched).union(COMPANIES))
    print(f"[INITIAL SUMMARY] sources_ok={len(sources)} qualifying_articles={len(articles)} companies_checked={len(matched)}")
    return articles, matched


def fetch_incremental_news(checkpoints, timeout=HTTP_TIMEOUT_SECONDS):
    print("\n[FINTEL] Incremental multi-source search; freshness limit: %s minutes" % NEWS_MAX_AGE_MINUTES)
    raw, sources = _collect_direct_feeds(timeout)
    articles, matched = _map_and_filter(raw, checkpoints=checkpoints, initial=False)
    if not articles:
        print("[FALLBACK] No qualifying direct-feed articles; trying one shared Google News query")
        fallback_raw, fallback_symbols = _google_fallback(timeout)
        fallback_articles, fallback_matched = _map_and_filter(fallback_raw, checkpoints=checkpoints, initial=False)
        articles.extend(fallback_articles)
        matched = sorted(set(matched).union(fallback_matched, fallback_symbols))
    if sources:
        matched = sorted(set(matched).union(COMPANIES))
    print(f"[INCREMENTAL SUMMARY] sources_ok={len(sources)} qualifying_new_articles={len(articles)} companies_checked={len(matched)}")
    return articles, matched
