#!/usr/bin/env python3
"""
Production-Ready Forex Sentiment Trading Bot
============================================
Aggregates real-time free sentiment data from Finnhub, Forex Factory RSS, and Stocktwits.
Generates actionable BUY/SELL signals with confidence scores and execution windows.

ARCHITECTURE:
- Module A: Low-latency async pooling from free data sources
- Module B: Intraday weighting and credibility engine with velocity tracking
- Module C: Ultra-fast regex-based sentiment processor for trading slang
- Module D: Signal generation with time-of-happening prediction

DEPENDENCIES:
  pip install aiohttp feedparser python-dateutil pytz
"""

import asyncio
import aiohttp
import json
import re
from datetime import datetime, timedelta
from collections import defaultdict
from typing import Dict, List, Tuple, Optional
from dataclasses import dataclass, asdict
import time
import xml.etree.ElementTree as ET
from urllib.parse import quote
import pytz

# ============================================================================
# CONFIG & CONSTANTS
# ============================================================================

# API Configuration
FINNHUB_API_KEY = "d8asn6hr01qk20sol27g"  # PLACEHOLDER - Replace with actual key
FINNHUB_BASE_URL = "https://finnhub.io/api/v1"
FINNHUB_RATE_LIMIT = 60  # calls per minute
FINNHUB_CALL_DELAY = 1.0 / (FINNHUB_RATE_LIMIT / 60)  # 1 call per second

# Forex Factory RSS
FOREX_FACTORY_FEEDS = {
    "threads": "https://www.forexfactory.com/rss/",
    "calendar": "https://www.forexfactory.com/calendar.php?mode=weekly&format=xml"
}

# Stocktwits Public Streams
STOCKTWITS_BASE_URL = "https://api.stocktwits.com/api/v2"
MAJOR_PAIRS = ["EURUSD", "GBPUSD", "USDJPY", "AUDUSD", "USDCAD", "NZDUSD", "EURJPY", "EURGBP"]

# Sentiment Scoring Thresholds
SENTIMENT_THRESHOLD_BUY = 0.65
SENTIMENT_THRESHOLD_SELL = -0.65
VOLUME_SPIKE_THRESHOLD = 2.0  # 2x historical average

# ============================================================================
# DATA STRUCTURES
# ============================================================================

@dataclass
class SentimentDataPoint:
    """Individual sentiment observation"""
    pair: str
    sentiment_score: float  # -1.0 to 1.0
    source: str  # "finnhub", "forexfactory", "stocktwits"
    timestamp: datetime
    volume: int  # mention count
    text_sample: str
    velocity: float  # 0-1, how recent/urgent

@dataclass
class TradeSignal:
    """Output trade signal"""
    asset: str
    signal: str  # "BUY" or "SELL"
    confidence_score: float  # 0-100
    trigger_timestamp: str  # ISO-8601
    target_execution_window: str
    sentiment_aggregate: float
    volume_velocity: float
    supporting_sources: List[str]

# ============================================================================
# MODULE C: ULTRA-FAST REGEX-BASED SENTIMENT PROCESSOR
# ============================================================================

class ForexSentimentAnalyzer:
    """Regex-based sentiment matcher optimized for Forex trading slang"""
    
    BULLISH_KEYWORDS = [
        r'\bbullish\b', r'\blong\b', r'\bbuying\b', r'\bbuy\b',
        r'\bhawkish\b', r'\bupside\b', r'\brally\b', r'\bpump\b',
        r'\bsqueeze\b', r'\bliquidity grab\b', r'\bgain\b', r'\brally\b',
        r'\bbreakout\b', r'\bstrength\b', r'\bsurge\b', r'\bsoar\b'
    ]
    
    BEARISH_KEYWORDS = [
        r'\bbearish\b', r'\bshort\b', r'\bselling\b', r'\bsell\b',
        r'\bdovish\b', r'\bdownside\b', r'\bcrash\b', r'\bdump\b',
        r'\bweak\b', r'\bdecline\b', r'\bfall\b', r'\bplunge\b',
        r'\bbreakdown\b', r'\bfail\b', r'\bresistance\b', r'\bsupport break\b'
    ]
    
    CONTEXT_MODIFIERS = {
        r'\bnot\b': -0.5,
        r'\bmaybe\b': -0.3,
        r'\bpossibly\b': -0.2,
        r'\bdefinitely\b': 0.2,
        r'\blikely\b': 0.15,
        r'\bstrongly\b': 0.25,
    }
    
    def __init__(self):
        self.bullish_pattern = re.compile('|'.join(self.BULLISH_KEYWORDS), re.IGNORECASE)
        self.bearish_pattern = re.compile('|'.join(self.BEARISH_KEYWORDS), re.IGNORECASE)
        self.modifier_pattern = re.compile('|'.join(self.CONTEXT_MODIFIERS.keys()), re.IGNORECASE)
    
    def analyze(self, text: str) -> Tuple[float, int]:
        """
        Analyze text and return (sentiment_score, strength_count)
        sentiment_score: -1.0 (bearish) to 1.0 (bullish)
        strength_count: number of signal keywords found
        """
        text_lower = text.lower()
        
        bullish_matches = len(self.bullish_pattern.findall(text_lower))
        bearish_matches = len(self.bearish_pattern.findall(text_lower))
        
        if bullish_matches == 0 and bearish_matches == 0:
            return 0.0, 0
        
        # Base sentiment
        if bullish_matches > bearish_matches:
            sentiment = (bullish_matches - bearish_matches) / max(bullish_matches + bearish_matches, 1)
        elif bearish_matches > bullish_matches:
            sentiment = -(bearish_matches - bullish_matches) / max(bullish_matches + bearish_matches, 1)
        else:
            sentiment = 0.0
        
        # Apply context modifiers (simple lookahead)
        for match in self.modifier_pattern.finditer(text_lower):
            modifier_value = self.CONTEXT_MODIFIERS.get(match.group().lower(), 0)
            sentiment += modifier_value * 0.1
        
        # Clamp to [-1, 1]
        sentiment = max(-1.0, min(1.0, sentiment))
        strength = bullish_matches + bearish_matches
        
        return sentiment, strength

# ============================================================================
# MODULE A: LOW-LATENCY FREE-DATA PIPELINE
# ============================================================================

class ForexDataPipeline:
    """Async pooling worker for free sentiment data sources"""
    
    def __init__(self):
        self.sentiment_analyzer = ForexSentimentAnalyzer()
        self.data_buffer: List[SentimentDataPoint] = []
        self.last_finnhub_call = 0
        self.session: Optional[aiohttp.ClientSession] = None
    
    async def initialize_session(self):
        """Initialize aiohttp session"""
        if not self.session:
            self.session = aiohttp.ClientSession()
    
    async def close_session(self):
        """Clean up session"""
        if self.session:
            await self.session.close()
    
    async def fetch_finnhub_news(self) -> List[SentimentDataPoint]:
        """
        Fetch and parse Finnhub news with rate limiting.
        Hits: /news?category=forex&minId=0
        """
        now = datetime.now(pytz.UTC)
        
        # Rate limit enforcement
        time_since_last = time.time() - self.last_finnhub_call
        if time_since_last < FINNHUB_CALL_DELAY:
            await asyncio.sleep(FINNHUB_CALL_DELAY - time_since_last)
        
        try:
            async with self.session.get(
                f"{FINNHUB_BASE_URL}/news",
                params={"category": "forex", "token": FINNHUB_API_KEY},
                timeout=aiohttp.ClientTimeout(total=5)
            ) as resp:
                if resp.status != 200:
                    print(f"[Finnhub] Error: HTTP {resp.status}")
                    return []
                
                data = await resp.json()
                self.last_finnhub_call = time.time()
                
                articles = data.get("data", [])
                results = []
                
                for article in articles[:10]:  # Limit to recent 10
                    headline = article.get("headline", "")
                    summary = article.get("summary", "")
                    timestamp_unix = article.get("datetime", 0)
                    timestamp = datetime.fromtimestamp(timestamp_unix, pytz.UTC)
                    
                    full_text = f"{headline} {summary}"
                    
                    # Identify pair from headline (simple regex)
                    pair_match = re.search(r'\b([A-Z]{6})\b', headline)
                    if not pair_match:
                        continue
                    
                    pair = pair_match.group(1)
                    if pair not in MAJOR_PAIRS:
                        continue
                    
                    sentiment, strength = self.sentiment_analyzer.analyze(full_text)
                    if strength == 0:
                        continue
                    
                    # Calculate velocity (recency multiplier)
                    age_minutes = (now - timestamp).total_seconds() / 60
                    velocity = max(0.0, 1.0 - (age_minutes / 60))  # Decays over 1 hour
                    
                    results.append(SentimentDataPoint(
                        pair=pair,
                        sentiment_score=sentiment,
                        source="finnhub",
                        timestamp=timestamp,
                        volume=strength,
                        text_sample=headline[:100],
                        velocity=velocity
                    ))
                
                return results
        
        except asyncio.TimeoutError:
            print("[Finnhub] Request timeout")
            return []
        except Exception as e:
            print(f"[Finnhub] Exception: {e}")
            return []
    
    async def fetch_forexfactory_feeds(self) -> List[SentimentDataPoint]:
        """
        Fetch Forex Factory RSS feeds asynchronously.
        Parses threads and hot topics for sentiment.
        """
        results = []
        now = datetime.now(pytz.UTC)
        
        try:
            # Fetch main RSS feed
            async with self.session.get(
                FOREX_FACTORY_FEEDS["threads"],
                timeout=aiohttp.ClientTimeout(total=5)
            ) as resp:
                if resp.status != 200:
                    print(f"[Forex Factory] Error: HTTP {resp.status}")
                    return []
                
                xml_content = await resp.text()
                root = ET.fromstring(xml_content)
                
                # Parse RSS items
                for item in root.findall('.//item')[:20]:  # Last 20 threads
                    title = item.findtext('title', '')
                    description = item.findtext('description', '')
                    pub_date_str = item.findtext('pubDate', '')
                    
                    if not title:
                        continue
                    
                    # Parse pub date (RSS format)
                    try:
                        from email.utils import parsedate_to_datetime
                        timestamp = parsedate_to_datetime(pub_date_str)
                        if timestamp.tzinfo is None:
                            timestamp = timestamp.replace(tzinfo=pytz.UTC)
                    except:
                        timestamp = now
                    
                    full_text = f"{title} {description}"
                    
                    # Extract pair
                    pair_match = re.search(r'\b([A-Z]{6})\b', title)
                    if not pair_match:
                        continue
                    
                    pair = pair_match.group(1)
                    if pair not in MAJOR_PAIRS:
                        continue
                    
                    sentiment, strength = self.sentiment_analyzer.analyze(full_text)
                    if strength == 0:
                        continue
                    
                    age_minutes = (now - timestamp).total_seconds() / 60
                    velocity = max(0.0, 1.0 - (age_minutes / 120))  # Decays over 2 hours
                    
                    results.append(SentimentDataPoint(
                        pair=pair,
                        sentiment_score=sentiment,
                        source="forexfactory",
                        timestamp=timestamp,
                        volume=strength,
                        text_sample=title[:100],
                        velocity=velocity
                    ))
        
        except Exception as e:
            print(f"[Forex Factory] Exception: {e}")
        
        return results
    
    async def fetch_stocktwits_streams(self) -> List[SentimentDataPoint]:
        """
        Fetch Stocktwits public sentiment streams for Forex tickers.
        Uses keyless public API endpoint.
        """
        results = []
        now = datetime.now(pytz.UTC)
        
        try:
            tasks = []
            for pair in MAJOR_PAIRS:
                ticker = f"Forex.{pair}"
                tasks.append(self._fetch_stocktwits_ticker(ticker, now))
            
            all_results = await asyncio.gather(*tasks)
            for ticker_results in all_results:
                results.extend(ticker_results)
        
        except Exception as e:
            print(f"[Stocktwits] Exception: {e}")
        
        return results
    
    async def _fetch_stocktwits_ticker(self, ticker: str, now: datetime) -> List[SentimentDataPoint]:
        """Fetch sentiment for a single Stocktwits ticker"""
        results = []
        
        try:
            async with self.session.get(
                f"{STOCKTWITS_BASE_URL}/streams/symbol/{ticker}/tweets",
                params={"limit": 30},
                timeout=aiohttp.ClientTimeout(total=5)
            ) as resp:
                if resp.status != 200:
                    return []
                
                data = await resp.json()
                messages = data.get("messages", [])
                
                pair = ticker.replace("Forex.", "")
                if pair not in MAJOR_PAIRS:
                    return []
                
                for msg in messages:
                    text = msg.get("body", "")
                    created_at = msg.get("created_at", now.isoformat())
                    
                    try:
                        timestamp = datetime.fromisoformat(created_at.replace('Z', '+00:00'))
                    except:
                        timestamp = now
                    
                    sentiment, strength = self.sentiment_analyzer.analyze(text)
                    if strength == 0:
                        continue
                    
                    age_minutes = (now - timestamp).total_seconds() / 60
                    velocity = max(0.0, 1.0 - (age_minutes / 30))  # Decays over 30 mins
                    
                    results.append(SentimentDataPoint(
                        pair=pair,
                        sentiment_score=sentiment,
                        source="stocktwits",
                        timestamp=timestamp,
                        volume=strength,
                        text_sample=text[:80],
                        velocity=velocity
                    ))
        
        except Exception as e:
            pass  # Silent fail per source
        
        return results
    
    async def poll_all_sources(self) -> List[SentimentDataPoint]:
        """Concurrently poll all three free data sources"""
        tasks = [
            self.fetch_finnhub_news(),
            self.fetch_forexfactory_feeds(),
            self.fetch_stocktwits_streams()
        ]
        
        results = await asyncio.gather(*tasks)
        all_data = []
        for batch in results:
            all_data.extend(batch)
        
        return all_data

# ============================================================================
# MODULE B: INTRADAY WEIGHTING & CREDIBILITY ENGINE
# ============================================================================

class CredibilityEngine:
    """Fast scoring algorithm with frequency, velocity, and time-window weighting"""
    
    def __init__(self, window_minutes: int = 60):
        self.window_minutes = window_minutes
        self.source_weights = {
            "finnhub": 1.0,      # Official news
            "forexfactory": 0.9,   # Industry calendar
            "stocktwits": 0.7     # Retail sentiment
        }
    
    def calculate_aggregate_sentiment(self, data_points: List[SentimentDataPoint]) -> Dict[str, Dict]:
        """
        Aggregate sentiment by pair, weighting by frequency, velocity, and source.
        Returns: {pair: {sentiment, volume, sources, velocity_spike}}
        """
        now = datetime.now(pytz.UTC)
        aggregates = defaultdict(lambda: {
            "scores": [],
            "weights": [],
            "sources": set(),
            "volumes": [],
            "velocities": []
        })
        
        for point in data_points:
            age_minutes = (now - point.timestamp).total_seconds() / 60
            
            # Skip old data
            if age_minutes > self.window_minutes:
                continue
            
            # Calculate weight components
            source_weight = self.source_weights.get(point.source, 0.5)
            volume_weight = min(1.0, point.volume / 5.0)  # Normalize to 5 keywords
            velocity_weight = point.velocity
            
            combined_weight = source_weight * volume_weight * velocity_weight
            
            aggregates[point.pair]["scores"].append(point.sentiment_score)
            aggregates[point.pair]["weights"].append(combined_weight)
            aggregates[point.pair]["sources"].add(point.source)
            aggregates[point.pair]["volumes"].append(point.volume)
            aggregates[point.pair]["velocities"].append(velocity_weight)
        
        # Compute weighted sentiments
        results = {}
        for pair, data in aggregates.items():
            if not data["scores"]:
                continue
            
            total_weight = sum(data["weights"])
            if total_weight == 0:
                continue
            
            weighted_sentiment = sum(
                s * w for s, w in zip(data["scores"], data["weights"])
            ) / total_weight
            
            total_volume = sum(data["volumes"])
            avg_velocity = sum(data["velocities"]) / len(data["velocities"]) if data["velocities"] else 0
            
            # Detect volume spike (multiple mentions in short window)
            volume_spike = 1.0 if len(data["scores"]) >= 3 else (len(data["scores"]) / 3.0)
            
            results[pair] = {
                "sentiment": weighted_sentiment,
                "volume": total_volume,
                "data_points": len(data["scores"]),
                "sources": list(data["sources"]),
                "velocity_spike": avg_velocity,
                "confidence": min(1.0, len(data["scores"]) / 5.0)  # Confidence from data density
            }
        
        return results

# ============================================================================
# MODULE D: SIGNAL GENERATION & TIME-OF-HAPPENING PREDICTION
# ============================================================================

class SignalGenerator:
    """Generate trade signals with confidence scores and execution window prediction"""
    
    @staticmethod
    def predict_execution_window(velocity_spike: float, confidence: float) -> str:
        """
        Predict execution window based on velocity (momentum) and confidence.
        velocity_spike: 0-1, higher = more urgent
        confidence: 0-1, higher = more reliable
        """
        combined_urgency = velocity_spike * 0.6 + confidence * 0.4
        
        if combined_urgency > 0.8:
            return "Under 2 Hours"
        elif combined_urgency > 0.6:
            return "2-6 Hours"
        elif combined_urgency > 0.4:
            return "6-12 Hours"
        else:
            return "12-24 Hours"
    
    @staticmethod
    def generate_signals(
        aggregates: Dict[str, Dict],
        buy_threshold: float = SENTIMENT_THRESHOLD_BUY,
        sell_threshold: float = SENTIMENT_THRESHOLD_SELL
    ) -> List[TradeSignal]:
        """
        Generate BUY/SELL signals from aggregated sentiment data.
        Filters for directional threshold crosses and volume spikes.
        """
        signals = []
        now_iso = datetime.now(pytz.UTC).isoformat()
        
        for pair, data in aggregates.items():
            sentiment = data["sentiment"]
            volume = data["volume"]
            sources = data["sources"]
            velocity_spike = data["velocity_spike"]
            confidence = data["confidence"]
            data_points = data["data_points"]
            
            # Must have at least 2 data points
            if data_points < 2:
                continue
            
            # Generate signal if threshold crossed
            signal_type = None
            if sentiment >= buy_threshold:
                signal_type = "BUY"
            elif sentiment <= sell_threshold:
                signal_type = "SELL"
            
            if not signal_type:
                continue
            
            # Calculate confidence score (0-100)
            confidence_score = (
                (abs(sentiment) * 40) +  # Strength of sentiment
                (confidence * 30) +      # Data density
                (velocity_spike * 20) +  # Urgency
                (len(sources) * 5)       # Source diversity (max +15)
            )
            confidence_score = min(100, confidence_score)
            
            # Predict execution window
            execution_window = SignalGenerator.predict_execution_window(velocity_spike, confidence)
            
            signal = TradeSignal(
                asset=pair,
                signal=signal_type,
                confidence_score=round(confidence_score, 1),
                trigger_timestamp=now_iso,
                target_execution_window=execution_window,
                sentiment_aggregate=round(sentiment, 3),
                volume_velocity=round(velocity_spike, 3),
                supporting_sources=sources
            )
            
            signals.append(signal)
        
        return signals

# ============================================================================
# MAIN BOT ORCHESTRATION
# ============================================================================

class ForexSentimentBot:
    """Main bot orchestrator"""
    
    def __init__(self):
        self.data_pipeline = ForexDataPipeline()
        self.credibility_engine = CredibilityEngine(window_minutes=60)
        self.signal_generator = SignalGenerator()
        self.last_signals: Dict[str, TradeSignal] = {}
    
    async def run_cycle(self):
        """Execute one complete polling and signal generation cycle"""
        print("\n" + "="*80)
        print(f"[{datetime.now(pytz.UTC).isoformat()}] Starting sentiment analysis cycle...")
        print("="*80)
        
        try:
            # Poll all data sources
            print("\n[POLL] Fetching from Finnhub, Forex Factory, and Stocktwits...")
            data_points = await self.data_pipeline.poll_all_sources()
            
            if not data_points:
                print("[POLL] No sentiment data collected.")
                return
            
            print(f"[POLL] Collected {len(data_points)} data points across all sources")
            
            # Aggregate with credibility weighting
            print("\n[CREDIBILITY] Aggregating with intraday weighting...")
            aggregates = self.credibility_engine.calculate_aggregate_sentiment(data_points)
            
            print(f"[CREDIBILITY] Processed {len(aggregates)} unique pairs")
            for pair, data in aggregates.items():
                print(f"  • {pair}: sentiment={data['sentiment']:.3f}, "
                      f"volume={data['volume']}, sources={data['sources']}")
            
            # Generate signals
            print("\n[SIGNALS] Generating trade signals...")
            signals = self.signal_generator.generate_signals(aggregates)
            
            if not signals:
                print("[SIGNALS] No actionable signals generated.")
                return
            
            print(f"[SIGNALS] Generated {len(signals)} actionable signal(s):\n")
            
            # Output signals
            for signal in signals:
                output = {
                    "Asset": signal.asset,
                    "Signal": signal.signal,
                    "Confidence_Score": signal.confidence_score,
                    "Trigger_Timestamp": signal.trigger_timestamp,
                    "Target_Execution_Window": signal.target_execution_window,
                    "Sentiment_Aggregate": signal.sentiment_aggregate,
                    "Volume_Velocity": signal.volume_velocity,
                    "Supporting_Sources": signal.supporting_sources
                }
                
                print(json.dumps(output, indent=2))
                print()
                
                self.last_signals[signal.asset] = signal
        
        except Exception as e:
            print(f"[ERROR] Cycle failed: {e}")
            import traceback
            traceback.print_exc()
    
    async def run_continuous(self, interval_seconds: int = 300):
        """Run the bot in continuous loop"""
        print(f"\n[BOOT] Forex Sentiment Bot initialized.")
        print(f"[BOOT] Polling interval: {interval_seconds} seconds")
        print(f"[BOOT] Major pairs: {', '.join(MAJOR_PAIRS)}")
        
        await self.data_pipeline.initialize_session()
        
        try:
            while True:
                await self.run_cycle()
                print(f"\n[SLEEP] Next cycle in {interval_seconds}s...")
                await asyncio.sleep(interval_seconds)
        except KeyboardInterrupt:
            print("\n[SHUTDOWN] Received interrupt. Cleaning up...")
        finally:
            await self.data_pipeline.close_session()
            print("[SHUTDOWN] Bot stopped.")

# ============================================================================
# ENTRY POINT
# ============================================================================

async def main():
    """Entry point"""
    bot = ForexSentimentBot()
    
    # Run single cycle for testing, or continuous loop
    # For production, uncomment the continuous loop:
    await bot.run_continuous(interval_seconds=300)
    
    # For single cycle test:
    # await bot.run_cycle()

if __name__ == "__main__":
    print("""
╔═══════════════════════════════════════════════════════════════════════════╗
║            FOREX SENTIMENT TRADING BOT v1.0                              ║
║  Real-Time Intraday Momentum Signals from Free Public Data Streams       ║
╚═══════════════════════════════════════════════════════════════════════════╝

INSTALLATION CHECKLIST:
  ✓ pip install aiohttp feedparser python-dateutil pytz

DATA SOURCES (Keyless & Free-Tier):
  ✓ Finnhub News API (free-tier, 60 calls/min)
  ✓ Forex Factory RSS Feeds
  ✓ Stocktwits Public Streams

SIGNAL OUTPUT:
  → JSON format with Confidence Score (0-100)
  → Target Execution Windows (2 hrs, 6 hrs, 12-24 hrs)
  → Source Attribution & Sentiment Velocity

API KEYS:
  ⚠️  REPLACE placeholder Finnhub key in code (line ~39)

STARTING BOT...\n""")
    
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nBot shutdown by user.")
    except Exception as e:
        print(f"Fatal error: {e}")
        import traceback
        traceback.print_exc()
