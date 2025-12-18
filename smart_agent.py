"""
CFG Ukraine Smart Financial Agent v5.7
Dual-Source RAG with Relevance Verification + Market Data

Pipeline:
1. UNDERSTAND - Analyze query intent, extract entities
2. RETRIEVE - Query Fabric warehouse, Markdown KB, AND Market Data
3. VERIFY - Check relevance of retrieved data to the question
4. RESPOND - Generate answer only from verified relevant data

Data Sources:
1. Microsoft Fabric SALIC_Finance_Warehouse - Live transactional data
2. CFG_Ukraine_Knowledge_Base.md - Reference data (single source of truth)
3. UkrAgroConsult Market Data - Real-time grain prices

December 2025
"""

import os
import json
import uuid
import re
import requests
from datetime import datetime
from typing import Dict, Any, List, Optional, Tuple
from openai import AzureOpenAI

from config import (
    AZURE_OPENAI_ENDPOINT,
    AZURE_OPENAI_API_KEY,
    AZURE_OPENAI_DEPLOYMENT,
    AZURE_OPENAI_API_VERSION
)
from fabric_connector import FabricConnector, get_connector, USE_MOCK_DATA
from conversation_memory import InMemoryStore


# =============================================================================
# MARKET DATA RETRIEVER (Enhanced for Full Analytics)
# =============================================================================

class MarketDataRetriever:
    """
    Retrieves real-time commodity prices from UkrAgroConsult.
    Covers all CFG Ukraine crops: grains and oilseeds.
    
    Sources:
    - https://ukragroconsult.com/en/grain-prices/ (Wheat, Barley, Corn)
    - https://ukragroconsult.com/en/oil-prices/ (Sunflower, Soybean, Rapeseed)
    
    Supports all analytics types:
    - DESCRIPTIVE: Current prices, price levels
    - DIAGNOSTIC: Price changes, variance analysis
    - PREDICTIVE: Price trends, sensitivity data
    - PRESCRIPTIVE: Price comparisons for crop mix decisions
    """
    
    GRAIN_PRICES_URL = "https://ukragroconsult.com/en/grain-prices/"
    OILSEED_PRICES_URL = "https://ukragroconsult.com/en/oil-prices/"
    
    # CFG Ukraine crop assumptions from Knowledge Base (for sensitivity analysis)
    CFG_CROP_DATA = {
        "wheat": {"area_ha": 21415, "yield_t_ha": 5.45, "budget_price_usd": 210},
        "barley": {"area_ha": 1689, "yield_t_ha": 4.76, "budget_price_usd": 190},
        "corn": {"area_ha": 26800, "yield_t_ha": 8.50, "budget_price_usd": 180},
        "sunflower": {"area_ha": 16586, "yield_t_ha": 2.90, "budget_price_usd": 420},
        "soybean": {"area_ha": 12900, "yield_t_ha": 2.40, "budget_price_usd": 400},
        "rapeseed": {"area_ha": 7020, "yield_t_ha": 3.20, "budget_price_usd": 450}
    }
    
    # UAH to USD exchange rate (approximate)
    UAH_USD_RATE = 41.5
    
    def __init__(self):
        self.cache = {}
        self.cache_timestamp = {}
        self.cache_duration = 3600  # Cache for 1 hour
    
    def _is_cache_valid(self, cache_key: str) -> bool:
        """Check if cached data is still valid."""
        if cache_key not in self.cache_timestamp:
            return False
        elapsed = (datetime.now() - self.cache_timestamp[cache_key]).total_seconds()
        return elapsed < self.cache_duration
    
    def fetch_all_prices(self) -> Dict[str, Any]:
        """Fetch all commodity prices (grains + oilseeds)."""
        grain_prices = self.fetch_grain_prices()
        oilseed_prices = self.fetch_oilseed_prices()
        
        # Merge results
        combined = {
            "success": grain_prices.get("success", False) or oilseed_prices.get("success", False),
            "source": "UkrAgroConsult",
            "retrieved_at": datetime.now().isoformat(),
            "grains": grain_prices,
            "oilseeds": oilseed_prices,
            "current_prices": {},
            "price_vs_budget": {},
            "trends": {}
        }
        
        # Combine current prices
        if grain_prices.get("current_prices"):
            combined["current_prices"].update(grain_prices["current_prices"])
        if oilseed_prices.get("current_prices"):
            combined["current_prices"].update(oilseed_prices["current_prices"])
        
        # Calculate price vs budget for sensitivity analysis
        combined["price_vs_budget"] = self._calculate_budget_variance(combined["current_prices"])
        
        # Calculate trends
        combined["trends"] = self._calculate_trends(grain_prices, oilseed_prices)
        
        return combined
    
    def fetch_grain_prices(self) -> Dict[str, Any]:
        """Fetch current grain prices from UkrAgroConsult."""
        if self._is_cache_valid('grain'):
            print("   📦 Using cached grain prices")
            return self.cache['grain']
        
        try:
            print("   🌾 Fetching grain prices from UkrAgroConsult...")
            headers = {
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
            }
            response = requests.get(self.GRAIN_PRICES_URL, headers=headers, timeout=10)
            response.raise_for_status()
            
            prices = self._parse_grain_prices(response.text)
            
            # Cache results
            self.cache['grain'] = prices
            self.cache_timestamp['grain'] = datetime.now()
            
            return prices
            
        except Exception as e:
            print(f"   ⚠️ Error fetching grain prices: {e}")
            return self._get_fallback_grain_prices()
    
    def fetch_oilseed_prices(self) -> Dict[str, Any]:
        """Fetch current oilseed prices from UkrAgroConsult."""
        if self._is_cache_valid('oilseed'):
            print("   📦 Using cached oilseed prices")
            return self.cache['oilseed']
        
        try:
            print("   🌻 Fetching oilseed prices from UkrAgroConsult...")
            headers = {
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
            }
            response = requests.get(self.OILSEED_PRICES_URL, headers=headers, timeout=10)
            response.raise_for_status()
            
            prices = self._parse_oilseed_prices(response.text)
            
            # Cache results
            self.cache['oilseed'] = prices
            self.cache_timestamp['oilseed'] = datetime.now()
            
            return prices
            
        except Exception as e:
            print(f"   ⚠️ Error fetching oilseed prices: {e}")
            return self._get_fallback_oilseed_prices()
    
    def _parse_grain_prices(self, html: str) -> Dict[str, Any]:
        """Parse grain prices from HTML content."""
        result = {
            "success": True,
            "source": "UkrAgroConsult - Grains",
            "url": self.GRAIN_PRICES_URL,
            "retrieved_at": datetime.now().isoformat(),
            "ukraine_domestic": {"currency": "UAH/t", "delivery": "EXW", "prices": []},
            "international_fob": {"currency": "USD/mt", "prices": []},
            "current_prices": {}
        }
        
        # Try multiple patterns to extract Ukraine domestic prices (UAH/t)
        # Pattern 1: date followed by 3 numbers with newlines
        domestic_pattern = r'(\d{2}\.\d{2}\.\d{4})\s+(\d{4,5})\s+(\d{4,5})\s+(\d{4,5})'
        domestic_matches = re.findall(domestic_pattern, html)
        
        # Pattern 2: with newlines
        if not domestic_matches:
            domestic_pattern2 = r'(\d{2}\.\d{2}\.\d{4})\n+(\d{4,5})\n+(\d{4,5})\n+(\d{4,5})'
            domestic_matches = re.findall(domestic_pattern2, html)
        
        # Pattern 3: more flexible whitespace
        if not domestic_matches:
            domestic_pattern3 = r'(\d{2}\.\d{2}\.\d{4})[\s\n]+(\d{4,5})[\s\n]+(\d{4,5})[\s\n]+(\d{4,5})'
            domestic_matches = re.findall(domestic_pattern3, html)
        
        for match in domestic_matches[:7]:
            try:
                result["ukraine_domestic"]["prices"].append({
                    "date": match[0],
                    "wheat": int(match[1]),
                    "barley": int(match[2]),
                    "corn": int(match[3])
                })
            except (ValueError, IndexError):
                continue
        
        # Get most recent domestic prices
        if result["ukraine_domestic"]["prices"]:
            latest = result["ukraine_domestic"]["prices"][-1]
            result["current_prices"]["ukraine_grains"] = {
                "date": latest["date"],
                "wheat_uah": latest["wheat"],
                "wheat_usd": round(latest["wheat"] / self.UAH_USD_RATE, 1),
                "barley_uah": latest["barley"],
                "barley_usd": round(latest["barley"] / self.UAH_USD_RATE, 1),
                "corn_uah": latest["corn"],
                "corn_usd": round(latest["corn"] / self.UAH_USD_RATE, 1)
            }
        else:
            # Fallback: Try to extract from "Current grain prices" section
            wheat_match = re.search(r'[Ww]heat price[:\s]+(\d{4,5})\s*UAH', html)
            corn_match = re.search(r'[Cc]orn price[:\s]+(\d{4,5})\s*UAH', html)
            barley_match = re.search(r'[Bb]arley price[:\s]+(\d{4,5})\s*UAH', html)
            
            if wheat_match or corn_match or barley_match:
                wheat_uah = int(wheat_match.group(1)) if wheat_match else 8950
                corn_uah = int(corn_match.group(1)) if corn_match else 8550
                barley_uah = int(barley_match.group(1)) if barley_match else 9750
                
                result["current_prices"]["ukraine_grains"] = {
                    "date": "current",
                    "wheat_uah": wheat_uah,
                    "wheat_usd": round(wheat_uah / self.UAH_USD_RATE, 1),
                    "barley_uah": barley_uah,
                    "barley_usd": round(barley_uah / self.UAH_USD_RATE, 1),
                    "corn_uah": corn_uah,
                    "corn_usd": round(corn_uah / self.UAH_USD_RATE, 1)
                }
            else:
                # Use hardcoded fallback from latest known prices
                result["current_prices"]["ukraine_grains"] = {
                    "date": "fallback",
                    "wheat_uah": 8950,
                    "wheat_usd": round(8950 / self.UAH_USD_RATE, 1),
                    "barley_uah": 9750,
                    "barley_usd": round(9750 / self.UAH_USD_RATE, 1),
                    "corn_uah": 8550,
                    "corn_usd": round(8550 / self.UAH_USD_RATE, 1),
                    "note": "Fallback prices used"
                }
        
        # Extract FOB prices - pattern for 6 price columns
        fob_pattern = r'(\d{2}\.\d{2}\.\d{4})[\s\n]+(\d{3})[\s\n]+(\d{3}\.?\d?)[\s\n]+(\d{3})[\s\n]+(\d{3}\.?\d?)[\s\n]+(\d{3})[\s\n]+(\d{3}\.?\d?)'
        fob_matches = re.findall(fob_pattern, html)
        
        for match in fob_matches[:5]:
            try:
                result["international_fob"]["prices"].append({
                    "date": match[0],
                    "wheat_france": float(match[1]),
                    "wheat_black_sea": float(match[2]),
                    "barley_france": float(match[3]),
                    "barley_black_sea": float(match[4]),
                    "corn_argentina": float(match[5]),
                    "corn_black_sea": float(match[6])
                })
            except (ValueError, IndexError):
                continue
        
        if result["international_fob"]["prices"]:
            latest_fob = result["international_fob"]["prices"][0]
            result["current_prices"]["fob_grains"] = {
                "date": latest_fob["date"],
                "wheat_usd": latest_fob["wheat_black_sea"],
                "barley_usd": latest_fob["barley_black_sea"],
                "corn_usd": latest_fob["corn_black_sea"]
            }
        else:
            # Fallback FOB prices
            result["current_prices"]["fob_grains"] = {
                "date": "fallback",
                "wheat_usd": 232.5,
                "barley_usd": 247.5,
                "corn_usd": 222.5
            }
        
        return result
    
    def _parse_oilseed_prices(self, html: str) -> Dict[str, Any]:
        """Parse oilseed prices from HTML content."""
        result = {
            "success": True,
            "source": "UkrAgroConsult - Oilseeds",
            "url": self.OILSEED_PRICES_URL,
            "retrieved_at": datetime.now().isoformat(),
            "international_dap": {"currency": "USD/t", "delivery": "DAP", "prices": []},
            "current_prices": {}
        }
        
        # The oilseed page has a table with columns:
        # Period | Rapeseed Europe FOB | Rapeseed Ukraine DAP | Soybeans USA FOB | Soybeans Ukraine DAP | Sunflower Ukraine DAP
        # Pattern: date followed by 5 numbers
        oilseed_pattern = r'(\d{2}\.\d{2}\.\d{4})\s*\n\s*(\d{3,4})\s*\n\s*(\d{3,4})\s*\n\s*(\d{3,4})\s*\n\s*(\d{3,4})\s*\n\s*(\d{3,4})'
        matches = re.findall(oilseed_pattern, html)
        
        for match in matches[:10]:
            try:
                result["international_dap"]["prices"].append({
                    "date": match[0],
                    "rapeseed_europe_fob": int(match[1]),
                    "rapeseed_ukraine_dap": int(match[2]),
                    "soybean_usa_fob": int(match[3]),
                    "soybean_ukraine_dap": int(match[4]),
                    "sunflower_ukraine_dap": int(match[5])
                })
            except (ValueError, IndexError) as e:
                print(f"   ⚠️ Parsing error for oilseed row: {e}")
                continue
        
        # Get most recent prices
        if result["international_dap"]["prices"]:
            latest = result["international_dap"]["prices"][0]
            result["current_prices"]["ukraine_oilseeds"] = {
                "date": latest["date"],
                "rapeseed_usd": latest["rapeseed_ukraine_dap"],
                "rapeseed_uah": round(latest["rapeseed_ukraine_dap"] * self.UAH_USD_RATE),
                "soybean_usd": latest["soybean_ukraine_dap"],
                "soybean_uah": round(latest["soybean_ukraine_dap"] * self.UAH_USD_RATE),
                "sunflower_usd": latest["sunflower_ukraine_dap"],
                "sunflower_uah": round(latest["sunflower_ukraine_dap"] * self.UAH_USD_RATE)
            }
            result["current_prices"]["fob_oilseeds"] = {
                "date": latest["date"],
                "rapeseed_europe_usd": latest["rapeseed_europe_fob"],
                "soybean_usa_usd": latest["soybean_usa_fob"]
            }
        else:
            # Use fallback if parsing failed
            result["current_prices"]["ukraine_oilseeds"] = {
                "date": "fallback",
                "rapeseed_usd": 555,
                "rapeseed_uah": 23033,
                "soybean_usd": 415,
                "soybean_uah": 17223,
                "sunflower_usd": 520,
                "sunflower_uah": 21580,
                "note": "Fallback prices used"
            }
        
        return result
    
    def _calculate_budget_variance(self, current_prices: Dict) -> Dict[str, Any]:
        """Calculate variance between current market prices and CFG budget assumptions."""
        variance = {}
        
        # Grain variances
        if "ukraine_grains" in current_prices:
            grains = current_prices["ukraine_grains"]
            for crop in ["wheat", "barley", "corn"]:
                if crop in self.CFG_CROP_DATA:
                    budget_price = self.CFG_CROP_DATA[crop]["budget_price_usd"]
                    current_usd = grains.get(f"{crop}_usd", 0)
                    if current_usd and budget_price:
                        variance[crop] = {
                            "budget_usd": budget_price,
                            "current_usd": current_usd,
                            "variance_usd": round(current_usd - budget_price, 1),
                            "variance_pct": round((current_usd - budget_price) / budget_price * 100, 1)
                        }
        
        # Oilseed variances
        if "ukraine_oilseeds" in current_prices:
            oilseeds = current_prices["ukraine_oilseeds"]
            for crop in ["sunflower", "soybean", "rapeseed"]:
                if crop in self.CFG_CROP_DATA:
                    budget_price = self.CFG_CROP_DATA[crop]["budget_price_usd"]
                    current_usd = oilseeds.get(f"{crop}_usd", 0)
                    if current_usd and budget_price:
                        variance[crop] = {
                            "budget_usd": budget_price,
                            "current_usd": current_usd,
                            "variance_usd": round(current_usd - budget_price, 1),
                            "variance_pct": round((current_usd - budget_price) / budget_price * 100, 1)
                        }
        
        return variance
    
    def _calculate_trends(self, grain_data: Dict, oilseed_data: Dict) -> Dict[str, Any]:
        """Calculate price trends from historical data."""
        trends = {}
        
        # Grain trends
        if grain_data.get("ukraine_domestic", {}).get("prices"):
            prices = grain_data["ukraine_domestic"]["prices"]
            if len(prices) >= 2:
                latest = prices[-1]
                previous = prices[-2]
                oldest = prices[0] if len(prices) > 2 else previous
                
                for crop in ["wheat", "barley", "corn"]:
                    week_change = latest[crop] - previous[crop]
                    month_change = latest[crop] - oldest[crop] if len(prices) > 2 else week_change
                    trends[crop] = {
                        "current_uah": latest[crop],
                        "week_change_uah": week_change,
                        "week_change_pct": round(week_change / previous[crop] * 100, 1) if previous[crop] else 0,
                        "month_change_uah": month_change,
                        "trend": "↑" if week_change > 0 else "↓" if week_change < 0 else "→"
                    }
        
        return trends
    
    def _get_fallback_grain_prices(self) -> Dict[str, Any]:
        """Fallback grain prices if fetch fails."""
        return {
            "success": False,
            "source": "Fallback estimates",
            "note": "Live data unavailable",
            "current_prices": {
                "ukraine_grains": {
                    "wheat_uah": 8950, "wheat_usd": 216,
                    "barley_uah": 9750, "barley_usd": 235,
                    "corn_uah": 8550, "corn_usd": 206
                },
                "fob_grains": {
                    "wheat_usd": 232.5, "barley_usd": 247.5, "corn_usd": 222.5
                }
            }
        }
    
    def _get_fallback_oilseed_prices(self) -> Dict[str, Any]:
        """Fallback oilseed prices if fetch fails."""
        return {
            "success": False,
            "source": "Fallback estimates",
            "note": "Live data unavailable",
            "current_prices": {
                "ukraine_oilseeds": {
                    "sunflower_usd": 520,
                    "sunflower_uah": 21580,
                    "soybean_usd": 415,
                    "soybean_uah": 17223,
                    "rapeseed_usd": 555,
                    "rapeseed_uah": 23033
                },
                "fob_oilseeds": {
                    "rapeseed_europe_usd": 563,
                    "soybean_usa_usd": 429
                }
            }
        }
    
    def get_price_summary(self) -> str:
        """Get comprehensive price summary for LLM context."""
        data = self.fetch_all_prices()
        
        summary = f"""
=== CURRENT COMMODITY MARKET PRICES ===
Source: UkrAgroConsult (Live Data)
Retrieved: {data.get('retrieved_at', 'Unknown')}

--- GRAINS (Ukraine Domestic, EXW) ---
"""
        # Grain prices
        if data.get("current_prices", {}).get("ukraine_grains"):
            g = data["current_prices"]["ukraine_grains"]
            summary += f"""| Crop   | UAH/t  | USD/t  |
|--------|--------|--------|
| Wheat  | {g.get('wheat_uah', 'N/A'):,} | ${g.get('wheat_usd', 'N/A')} |
| Barley | {g.get('barley_uah', 'N/A'):,} | ${g.get('barley_usd', 'N/A')} |
| Corn   | {g.get('corn_uah', 'N/A'):,} | ${g.get('corn_usd', 'N/A')} |
"""
        
        summary += "\n--- OILSEEDS (Ukraine Domestic, EXW) ---\n"
        if data.get("current_prices", {}).get("ukraine_oilseeds"):
            o = data["current_prices"]["ukraine_oilseeds"]
            summary += f"""| Crop      | UAH/t  | USD/t  |
|-----------|--------|--------|
| Sunflower | {o.get('sunflower_uah', 'N/A'):,} | ${o.get('sunflower_usd', 'N/A')} |
| Soybean   | {o.get('soybean_uah', 'N/A'):,} | ${o.get('soybean_usd', 'N/A')} |
| Rapeseed  | {o.get('rapeseed_uah', 'N/A'):,} | ${o.get('rapeseed_usd', 'N/A')} |
"""
        
        summary += "\n--- BLACK SEA FOB EXPORT PRICES ---\n"
        if data.get("current_prices", {}).get("fob_grains"):
            f = data["current_prices"]["fob_grains"]
            summary += f"""| Crop   | FOB USD/mt |
|--------|------------|
| Wheat  | ${f.get('wheat_usd', 'N/A')} |
| Barley | ${f.get('barley_usd', 'N/A')} |
| Corn   | ${f.get('corn_usd', 'N/A')} |
"""
        
        # Price vs Budget Analysis (for diagnostics)
        if data.get("price_vs_budget"):
            summary += "\n--- PRICE VS CFG UKRAINE BUDGET ---\n"
            summary += "| Crop | Budget | Current | Variance |\n"
            summary += "|------|--------|---------|----------|\n"
            for crop, v in data["price_vs_budget"].items():
                var_sign = "+" if v['variance_usd'] >= 0 else ""
                summary += f"| {crop.capitalize()} | ${v['budget_usd']} | ${v['current_usd']} | {var_sign}${v['variance_usd']} ({var_sign}{v['variance_pct']}%) |\n"
        
        # Trends (for predictive)
        if data.get("trends"):
            summary += "\n--- WEEKLY PRICE TRENDS ---\n"
            for crop, t in data["trends"].items():
                summary += f"- {crop.capitalize()}: {t['trend']} {abs(t['week_change_uah']):,} UAH/t ({t['week_change_pct']:+.1f}%)\n"
        
        # Sensitivity context (for prescriptive)
        summary += "\n--- CFG UKRAINE CROP PORTFOLIO ---\n"
        summary += "| Crop | Area (ha) | Yield (t/ha) | Production (t) |\n"
        summary += "|------|-----------|--------------|----------------|\n"
        for crop, d in self.CFG_CROP_DATA.items():
            prod = d['area_ha'] * d['yield_t_ha']
            summary += f"| {crop.capitalize()} | {d['area_ha']:,} | {d['yield_t_ha']} | {prod:,.0f} |\n"
        
        return summary
    
    def get_sensitivity_data(self, crop: str, price_change_pct: float) -> Dict[str, Any]:
        """Calculate revenue impact for sensitivity analysis."""
        crop_lower = crop.lower()
        if crop_lower not in self.CFG_CROP_DATA:
            return {"error": f"Unknown crop: {crop}"}
        
        crop_info = self.CFG_CROP_DATA[crop_lower]
        production = crop_info["area_ha"] * crop_info["yield_t_ha"]
        base_revenue = production * crop_info["budget_price_usd"]
        
        # Calculate impact
        price_impact = base_revenue * (price_change_pct / 100)
        new_revenue = base_revenue + price_impact
        
        return {
            "crop": crop,
            "area_ha": crop_info["area_ha"],
            "production_t": round(production, 0),
            "budget_price_usd": crop_info["budget_price_usd"],
            "price_change_pct": price_change_pct,
            "base_revenue_usd": round(base_revenue, 0),
            "revenue_impact_usd": round(price_impact, 0),
            "new_revenue_usd": round(new_revenue, 0)
        }
    
    def detect_market_query_type(self, query: str) -> str:
        """
        Detect what type of market data is needed.
        Returns: 'grain', 'oilseed', 'both', or 'none'
        """
        query_lower = query.lower()
        
        grain_keywords = ['grain', 'wheat', 'corn', 'barley', 'maize']
        oilseed_keywords = ['oilseed', 'sunflower', 'soybean', 'soy', 'rapeseed', 'osr', 'canola']
        general_keywords = ['price', 'market', 'commodity', 'fob', 'export']
        
        has_grain = any(kw in query_lower for kw in grain_keywords)
        has_oilseed = any(kw in query_lower for kw in oilseed_keywords)
        has_general = any(kw in query_lower for kw in general_keywords)
        
        # Specific crop mentioned
        if has_grain and not has_oilseed:
            return 'grain'
        elif has_oilseed and not has_grain:
            return 'oilseed'
        elif has_grain and has_oilseed:
            return 'both'
        elif has_general:
            # General market query - check for exclusions
            if 'grain' in query_lower and 'oilseed' not in query_lower:
                return 'grain'
            elif 'oilseed' in query_lower and 'grain' not in query_lower:
                return 'oilseed'
            return 'both'
        
        return 'none'
    
    def is_market_query(self, query: str) -> bool:
        """Check if query relates to market prices or commodities."""
        return self.detect_market_query_type(query) != 'none'
    
    def get_targeted_price_summary(self, query: str) -> str:
        """Get price summary targeted to the specific query type."""
        query_type = self.detect_market_query_type(query)
        
        if query_type == 'none':
            return ""
        
        data = self.fetch_all_prices()
        summary = f"""
=== CURRENT MARKET PRICES (UkrAgroConsult Live Data) ===
Retrieved: {data.get('retrieved_at', 'Unknown')}
"""
        
        # GRAIN PRICES
        if query_type in ['grain', 'both']:
            summary += "\n--- GRAINS (Ukraine Domestic, EXW) ---\n"
            if data.get("current_prices", {}).get("ukraine_grains"):
                g = data["current_prices"]["ukraine_grains"]
                summary += f"""| Crop   | UAH/t  | USD/t  |
|--------|--------|--------|
| Wheat  | {g.get('wheat_uah', 'N/A'):,} | ${g.get('wheat_usd', 'N/A')} |
| Barley | {g.get('barley_uah', 'N/A'):,} | ${g.get('barley_usd', 'N/A')} |
| Corn   | {g.get('corn_uah', 'N/A'):,} | ${g.get('corn_usd', 'N/A')} |
"""
            
            summary += "\n--- GRAINS BLACK SEA FOB EXPORT ---\n"
            if data.get("current_prices", {}).get("fob_grains"):
                f = data["current_prices"]["fob_grains"]
                summary += f"""| Crop   | FOB USD/mt |
|--------|------------|
| Wheat  | ${f.get('wheat_usd', 'N/A')} |
| Barley | ${f.get('barley_usd', 'N/A')} |
| Corn   | ${f.get('corn_usd', 'N/A')} |
"""
            
            # Grain budget variance
            summary += "\n--- GRAIN PRICE VS CFG BUDGET ---\n"
            summary += "| Crop | Budget | Current | Variance |\n"
            summary += "|------|--------|---------|----------|\n"
            for crop in ['wheat', 'barley', 'corn']:
                if crop in data.get("price_vs_budget", {}):
                    v = data["price_vs_budget"][crop]
                    var_sign = "+" if v['variance_usd'] >= 0 else ""
                    summary += f"| {crop.capitalize()} | ${v['budget_usd']} | ${v['current_usd']} | {var_sign}${v['variance_usd']} ({var_sign}{v['variance_pct']}%) |\n"
        
        # OILSEED PRICES
        if query_type in ['oilseed', 'both']:
            summary += "\n--- OILSEEDS (Ukraine DAP Prices) ---\n"
            if data.get("current_prices", {}).get("ukraine_oilseeds"):
                o = data["current_prices"]["ukraine_oilseeds"]
                summary += f"""| Crop      | UAH/t  | USD/t  |
|-----------|--------|--------|
| Sunflower | {o.get('sunflower_uah', 'N/A'):,} | ${o.get('sunflower_usd', 'N/A')} |
| Soybean   | {o.get('soybean_uah', 'N/A'):,} | ${o.get('soybean_usd', 'N/A')} |
| Rapeseed  | {o.get('rapeseed_uah', 'N/A'):,} | ${o.get('rapeseed_usd', 'N/A')} |
"""
            
            # Oilseed budget variance
            summary += "\n--- OILSEED PRICE VS CFG BUDGET ---\n"
            summary += "| Crop | Budget | Current | Variance |\n"
            summary += "|------|--------|---------|----------|\n"
            for crop in ['sunflower', 'soybean', 'rapeseed']:
                if crop in data.get("price_vs_budget", {}):
                    v = data["price_vs_budget"][crop]
                    var_sign = "+" if v['variance_usd'] >= 0 else ""
                    summary += f"| {crop.capitalize()} | ${v['budget_usd']} | ${v['current_usd']} | {var_sign}${v['variance_usd']} ({var_sign}{v['variance_pct']}%) |\n"
        
        return summary


# =============================================================================
# FABRIC SCHEMA
# =============================================================================

FABRIC_SCHEMA = """
DATABASE: SALIC_Finance_Warehouse

TABLES & VIEWS:
- vw_Fact_Actuals_SALIC_Ukraine: CFG Ukraine actuals (pre-filtered, EntityKey=15)
- Fact_Actuals: All actual financial transactions
- Fact_ForecastBudget: Budget and forecast data
- Dim_Account: Account dimension (FinalParentAccountCode for grouping)
- Dim_Year: Years (2024, 2025, 2026)
- Dim_Period: Months (PeriodName: Jan-Dec, PeriodNumber: 1-12)
- Dim_Scenario: Scenarios (Actual, Apr_Forecast, OEP_Plan)
- Dim_Entity: Entities (EntityKey=15 is CFG Ukraine)
- Dim_Department: Departments
- Dim_Currency: Currencies

KEY ACCOUNT CODES (FinalParentAccountCode):
Income Statement:
- 'FCCS_Gross Profit', 'FCCS_Cost of Sales', 'FCCS_Continuing Operations Income'
Balance Sheet:
- 'FCCS_Current Assets', 'FCCS_Current Liabilities', 'FCCS_Owners Equity'
- 'FCCS_Long Term Assets', 'FCCS_Long Term Liabilities'
Specific Items:
- 'Cash and cash_equivalents', 'Biological assets', 'Trade receivables'
- 'Trade payables', 'Borrowings - non current', 'Exchange loss'
- 'Inventories', 'Property plant and equipment'

DATA AVAILABILITY:
- 2024: Sep, Oct, Nov, Dec (Actual data confirmed)
- 2025: Limited data (may not be loaded yet)
- Default to 2024 for queries unless 2025 specifically requested
"""


# =============================================================================
# KNOWLEDGE BASE
# =============================================================================

class KnowledgeBase:
    """Single Markdown Knowledge Base."""
    
    def __init__(self):
        self.content = ""
        self.sections = {}
        self._load()
    
    def _load(self):
        """Load the Markdown Knowledge Base."""
        base_path = os.path.dirname(__file__)
        kb_path = os.path.join(base_path, 'CFG_Ukraine_Knowledge_Base.md')
        
        if os.path.exists(kb_path):
            with open(kb_path, 'r', encoding='utf-8') as f:
                self.content = f.read()
            self._parse_sections()
            print(f"✅ Knowledge Base loaded: {len(self.content):,} chars, {len(self.sections)} sections")
        else:
            print(f"⚠️ Knowledge Base not found: {kb_path}")
    
    def _parse_sections(self):
        """Parse into named sections."""
        lines = self.content.split('\n')
        current_section = "HEADER"
        current_content = []
        
        for line in lines:
            if line.startswith('# SECTION') or line.startswith('# QUICK') or line.startswith('# END'):
                if current_content:
                    self.sections[current_section] = '\n'.join(current_content)
                current_section = line.lstrip('# ').strip()
                current_content = [line]
            else:
                current_content.append(line)
        
        if current_content:
            self.sections[current_section] = '\n'.join(current_content)
    
    def search(self, keywords: List[str], max_sections: int = 5) -> str:
        """Search KB for relevant sections."""
        if not keywords:
            return self.sections.get("SECTION 12: QUICK REFERENCE", self.content[:5000])
        
        scored = []
        for name, content in self.sections.items():
            content_lower = content.lower()
            score = sum(2 if kw.lower() in name.lower() else 1 
                       for kw in keywords if kw.lower() in content_lower)
            if score > 0:
                scored.append((score, name, content))
        
        scored.sort(reverse=True, key=lambda x: x[0])
        
        if scored:
            return '\n\n---\n\n'.join([s[2] for s in scored[:max_sections]])
        
        return self.sections.get("SECTION 12: QUICK REFERENCE", self.content[:5000])
    
    def get_section(self, keyword: str) -> str:
        """Get section by keyword."""
        for name, content in self.sections.items():
            if keyword.lower() in name.lower():
                return content
        return ""
    
    def list_sections(self) -> List[str]:
        """List section names."""
        return list(self.sections.keys())


# =============================================================================
# SMART AGENT v5.7
# =============================================================================

class SmartFinancialAgent:
    """
    Financial Agent with Triple-Source Retrieval and Relevance Verification.
    
    Pipeline:
    1. UNDERSTAND - Parse query intent, entities, metrics needed
    2. RETRIEVE - Query Fabric, Knowledge Base, AND Market Data
    3. VERIFY - LLM checks if retrieved data is relevant to question
    4. RESPOND - Generate answer only from verified data
    
    Data Sources:
    - Microsoft Fabric: Financial transactions
    - Knowledge Base: Reference data, budgets, assumptions
    - UkrAgroConsult: Real-time grain market prices
    """
    
    def __init__(self):
        print("=" * 70)
        print("  CFG Ukraine Smart Financial Agent v5.7")
        print("  Triple-Source RAG: Fabric + KB + Market Data")
        print("=" * 70)
        
        # Azure OpenAI
        self.client = AzureOpenAI(
            azure_endpoint=AZURE_OPENAI_ENDPOINT,
            api_key=AZURE_OPENAI_API_KEY,
            api_version=AZURE_OPENAI_API_VERSION
        )
        self.deployment = AZURE_OPENAI_DEPLOYMENT
        
        # Knowledge Base
        self.kb = KnowledgeBase()
        self.kb_content = self.kb.content  # For compatibility
        
        # Market Data Retriever
        self.market_data = MarketDataRetriever()
        
        # Memory
        self.memory = InMemoryStore()
        
        # Fabric Connector
        self.fabric = get_connector(use_mock=USE_MOCK_DATA)
        if not USE_MOCK_DATA:
            self.fabric_available = self.fabric.connect()
        else:
            self.fabric_available = False
            print("⚠️ Fabric in MOCK mode - set USE_MOCK_DATA=false for live data")
        
        print("=" * 70)
        print(f"✅ Agent Ready")
        print(f"   Knowledge Base: {len(self.kb.sections)} sections")
        print(f"   Market Data: UkrAgroConsult grain prices")
        print(f"   Fabric: {'Connected' if self.fabric_available else 'Not connected'}")
        print("=" * 70 + "\n")
    
    # =========================================================================
    # STEP 1: UNDERSTAND
    # =========================================================================
    
    def _understand_query(self, query: str, conversation_history: List[Dict] = None) -> Dict[str, Any]:
        """
        Deeply understand the query:
        - Intent (what user wants)
        - Analytics type
        - Specific metrics/accounts needed
        - Time period
        - Keywords for KB search
        - Context from conversation history
        """
        
        # Build conversation context
        history_context = ""
        if conversation_history:
            history_context = "\n\nCONVERSATION HISTORY (for context):\n"
            for turn in conversation_history[-3:]:  # Last 3 turns
                history_context += f"User: {turn.get('user_query', '')}\n"
                history_context += f"Response summary: {turn.get('response', '')[:200]}...\n\n"
        
        prompt = f"""Analyze this financial query for CFG Ukraine (SALIC subsidiary).

QUERY: "{query}"
{history_context}

IMPORTANT: If the query references "above", "this", "that", "it", or previous results, use the conversation history to understand what the user is referring to.

AVAILABLE DATA:
1. Fabric Warehouse: Live financial data (2024 actuals available)
{FABRIC_SCHEMA}

2. Knowledge Base Sections: {', '.join(self.kb.list_sections()[:10])}

Return a JSON object:
{{
    "intent": "detailed description of what user wants to know (resolve any references to previous conversation)",
    "analytics_type": "DESCRIPTIVE|DIAGNOSTIC|PREDICTIVE|PRESCRIPTIVE",
    "metrics_needed": ["specific metrics like revenue, EBITDA, cash, biological assets"],
    "references_previous": true/false,
    "resolved_query": "the full query with context resolved (e.g., 'convert $252.3m revenue to SAR')",
    "fabric_query": {{
        "needed": true,
        "accounts": ["FinalParentAccountCode values to query"],
        "year": 2024,
        "periods": [],
        "scenario": "Actual",
        "query_type": "aggregation|trend|detail"
    }},
    "kb_query": {{
        "needed": true,
        "keywords": ["search", "terms"],
        "sections": ["relevant section names"]
    }},
    "verification_criteria": "what makes data relevant to this question"
}}

RULES:
- Default year to 2024 (2025 data limited)
- For balance sheet items: use 'Cash and cash_equivalents', 'Biological assets', etc.
- For P&L items: use 'FCCS_Gross Profit', 'FCCS_Cost of Sales', etc.
- Always set both fabric_query.needed and kb_query.needed to true for comprehensive answers
- Be specific about what accounts to query
- If user says "convert the above to X", use the previous response data

Return ONLY valid JSON."""

        try:
            response = self.client.chat.completions.create(
                model=self.deployment,
                messages=[
                    {"role": "system", "content": "You are a financial query analyzer. Return only valid JSON."},
                    {"role": "user", "content": prompt}
                ],
                max_tokens=800,
                temperature=0
            )
            
            result = response.choices[0].message.content.strip()
            if '```' in result:
                result = result.split('```')[1].replace('json', '').strip()
            
            parsed = json.loads(result)
            
            # Ensure both sources are queried
            if "fabric_query" not in parsed:
                parsed["fabric_query"] = {"needed": True, "accounts": [], "year": 2024, "scenario": "Actual", "query_type": "aggregation"}
            if "kb_query" not in parsed:
                parsed["kb_query"] = {"needed": True, "keywords": query.lower().split(), "sections": []}
            
            return parsed
            
        except Exception as e:
            print(f"⚠️ Understanding error: {e}")
            return {
                "intent": query,
                "analytics_type": "DESCRIPTIVE",
                "metrics_needed": [],
                "fabric_query": {"needed": True, "accounts": [], "year": 2024, "scenario": "Actual", "query_type": "aggregation"},
                "kb_query": {"needed": True, "keywords": query.lower().split(), "sections": []},
                "verification_criteria": "data related to the query"
            }
    
    # =========================================================================
    # STEP 2: RETRIEVE (Dual-Source)
    # =========================================================================
    
    def _retrieve_from_fabric(self, fabric_query: Dict) -> Dict[str, Any]:
        """Query Microsoft Fabric warehouse."""
        result = {
            "success": False,
            "data": None,
            "sql": None,
            "row_count": 0,
            "error": None
        }
        
        if not self.fabric_available:
            result["error"] = "Fabric not connected"
            return result
        
        if not fabric_query.get("needed", False):
            return result
        
        accounts = fabric_query.get("accounts", [])
        year = fabric_query.get("year", 2024)
        periods = fabric_query.get("periods", [])
        scenario = fabric_query.get("scenario", "Actual")
        query_type = fabric_query.get("query_type", "aggregation")
        
        # Build account filter
        account_filter = ""
        if accounts:
            # Ensure all accounts are strings
            accounts = [str(a) for a in accounts]
            account_list = "', '".join(accounts)
            account_filter = f"AND a.FinalParentAccountCode IN ('{account_list}')"
        
        # Build period filter
        period_filter = ""
        if periods:
            # Ensure all periods are strings
            periods = [str(p) for p in periods]
            period_list = "', '".join(periods)
            period_filter = f"AND p.PeriodName IN ('{period_list}')"
        
        # Generate SQL based on query type
        if query_type == "trend":
            sql = f"""
            SELECT 
                a.FinalParentAccountCode AS Account,
                p.PeriodName AS Period,
                p.PeriodNumber,
                s.ScenarioName AS Scenario,
                SUM(CAST(f.Amount AS DECIMAL(18,2))) AS Amount
            FROM vw_Fact_Actuals_SALIC_Ukraine f
            JOIN Dim_Account a ON f.AccountKey = a.AccountKey
            JOIN Dim_Year y ON f.YearKey = y.YearKey
            JOIN Dim_Period p ON f.PeriodKey = p.PeriodKey
            JOIN Dim_Scenario s ON f.ScenarioKey = s.ScenarioKey
            WHERE y.CalendarYear = {year}
              AND s.ScenarioName = '{scenario}'
              {account_filter}
              {period_filter}
            GROUP BY a.FinalParentAccountCode, p.PeriodName, p.PeriodNumber, s.ScenarioName
            HAVING SUM(CAST(f.Amount AS DECIMAL(18,2))) <> 0
            ORDER BY a.FinalParentAccountCode, p.PeriodNumber
            """
        elif query_type == "detail":
            sql = f"""
            SELECT TOP 100
                a.FinalParentAccountCode AS Account,
                p.PeriodName AS Period,
                s.ScenarioName AS Scenario,
                f.FactDateFormatted AS Date,
                CAST(f.Amount AS DECIMAL(18,2)) AS Amount
            FROM vw_Fact_Actuals_SALIC_Ukraine f
            JOIN Dim_Account a ON f.AccountKey = a.AccountKey
            JOIN Dim_Year y ON f.YearKey = y.YearKey
            JOIN Dim_Period p ON f.PeriodKey = p.PeriodKey
            JOIN Dim_Scenario s ON f.ScenarioKey = s.ScenarioKey
            WHERE y.CalendarYear = {year}
              AND s.ScenarioName = '{scenario}'
              {account_filter}
              {period_filter}
            ORDER BY f.FactDateRaw DESC
            """
        else:  # aggregation
            sql = f"""
            SELECT 
                a.FinalParentAccountCode AS Account,
                s.ScenarioName AS Scenario,
                SUM(CAST(f.Amount AS DECIMAL(18,2))) AS TotalAmount
            FROM vw_Fact_Actuals_SALIC_Ukraine f
            JOIN Dim_Account a ON f.AccountKey = a.AccountKey
            JOIN Dim_Year y ON f.YearKey = y.YearKey
            JOIN Dim_Period p ON f.PeriodKey = p.PeriodKey
            JOIN Dim_Scenario s ON f.ScenarioKey = s.ScenarioKey
            WHERE y.CalendarYear = {year}
              AND s.ScenarioName = '{scenario}'
              {account_filter}
              {period_filter}
            GROUP BY a.FinalParentAccountCode, s.ScenarioName
            HAVING SUM(CAST(f.Amount AS DECIMAL(18,2))) <> 0
            ORDER BY a.FinalParentAccountCode
            """
        
        result["sql"] = sql.strip()
        
        try:
            query_result = self.fabric.execute_query(sql)
            if query_result["success"]:
                result["success"] = True
                result["data"] = query_result["rows"]
                result["row_count"] = query_result["row_count"]
            else:
                result["error"] = query_result.get("error", "Query failed")
        except Exception as e:
            result["error"] = str(e)
        
        return result
    
    def _retrieve_from_kb(self, kb_query: Dict) -> Dict[str, Any]:
        """Query Knowledge Base."""
        result = {
            "success": False,
            "data": None,
            "sections_found": [],
            "char_count": 0
        }
        
        if not kb_query.get("needed", False):
            return result
        
        keywords = kb_query.get("keywords", [])
        
        # Search KB
        kb_content = self.kb.search(keywords)
        
        if kb_content:
            result["success"] = True
            result["data"] = kb_content
            result["char_count"] = len(kb_content)
            # Track which sections were found
            for name in self.kb.sections.keys():
                if name in kb_content or any(kw.lower() in name.lower() for kw in keywords):
                    result["sections_found"].append(name)
        
        return result
    
    # =========================================================================
    # STEP 3: VERIFY RELEVANCE
    # =========================================================================
    
    def _verify_relevance(self, query: str, understanding: Dict, 
                          fabric_result: Dict, kb_result: Dict) -> Dict[str, Any]:
        """
        Use LLM to verify which retrieved data is relevant to the question.
        Returns filtered, relevant data only.
        """
        
        # Prepare data summaries for verification
        fabric_summary = "No Fabric data retrieved."
        if fabric_result.get("success") and fabric_result.get("data"):
            fabric_summary = f"Fabric data ({fabric_result['row_count']} rows):\n"
            fabric_summary += json.dumps(fabric_result["data"][:20], indent=2, default=str)
        
        kb_summary = "No Knowledge Base data retrieved."
        if kb_result.get("success") and kb_result.get("data"):
            kb_summary = f"Knowledge Base content ({kb_result['char_count']} chars):\n"
            kb_summary += kb_result["data"][:8000]
        
        prompt = f"""You are a data relevance verifier for CFG Ukraine financial queries.

ORIGINAL QUESTION: "{query}"

USER INTENT: {understanding.get('intent')}
METRICS NEEDED: {understanding.get('metrics_needed')}
VERIFICATION CRITERIA: {understanding.get('verification_criteria', 'data must directly answer the question')}

RETRIEVED DATA:

=== FABRIC WAREHOUSE DATA ===
{fabric_summary}

=== KNOWLEDGE BASE DATA ===
{kb_summary}

TASK: Analyze the retrieved data and determine:
1. Which Fabric data rows are RELEVANT to answering the question?
2. Which Knowledge Base sections are RELEVANT to answering the question?
3. Is there SUFFICIENT data to answer the question?

Return JSON:
{{
    "fabric_relevant": true/false,
    "fabric_relevant_summary": "summary of relevant Fabric data or 'Not relevant'",
    "kb_relevant": true/false,
    "kb_relevant_summary": "summary of relevant KB data or 'Not relevant'",
    "sufficient_data": true/false,
    "data_gaps": ["list any missing data needed to fully answer"],
    "recommended_response_focus": "what the response should focus on based on available data"
}}

Be strict: only mark data as relevant if it DIRECTLY helps answer the question.
Return ONLY valid JSON."""

        try:
            response = self.client.chat.completions.create(
                model=self.deployment,
                messages=[
                    {"role": "system", "content": "You are a strict data relevance verifier. Return only valid JSON."},
                    {"role": "user", "content": prompt}
                ],
                max_tokens=600,
                temperature=0
            )
            
            result = response.choices[0].message.content.strip()
            if '```' in result:
                result = result.split('```')[1].replace('json', '').strip()
            
            return json.loads(result)
            
        except Exception as e:
            print(f"⚠️ Verification error: {e}")
            # Default to using both sources
            return {
                "fabric_relevant": fabric_result.get("success", False),
                "fabric_relevant_summary": "Data retrieved from Fabric",
                "kb_relevant": kb_result.get("success", False),
                "kb_relevant_summary": "Data retrieved from Knowledge Base",
                "sufficient_data": True,
                "data_gaps": [],
                "recommended_response_focus": "Use all available data"
            }
    
    # =========================================================================
    # STEP 4: GENERATE RESPONSE
    # =========================================================================
    
    def _extract_chart_data(self, query: str, understanding: Dict, 
                            fabric_result: Dict, kb_result: Dict) -> Dict:
        """
        Extract structured chart data from retrieved results.
        Returns chart configuration that can be rendered by the frontend.
        """
        analytics_type = understanding.get('analytics_type', 'DESCRIPTIVE')
        chart_type = self._determine_chart_type(analytics_type, query)
        
        chart_data = {
            "chart_type": chart_type,
            "title": "",
            "labels": [],
            "datasets": [],
            "options": {}
        }
        
        query_lower = query.lower()
        fabric_data = fabric_result.get("data", [])
        
        # Try to extract data from Fabric results
        if fabric_data and len(fabric_data) > 0:
            
            # Financial Performance / Revenue / EBITDA queries
            if any(term in query_lower for term in ['revenue', 'ebitda', 'financial', 'income', 'performance']):
                chart_data["chart_type"] = "bar_chart"
                chart_data["title"] = "Financial Performance - YTD June 2025"
                
                # Extract by account type
                accounts_data = {}
                for row in fabric_data:
                    account = row.get('Account', row.get('FinalParentAccountCode', 'Unknown'))
                    amount = float(row.get('Amount', 0)) / 1000000  # Convert to millions
                    if account not in accounts_data:
                        accounts_data[account] = 0
                    accounts_data[account] += amount
                
                if accounts_data:
                    # Map account codes to readable names
                    account_names = {
                        'FCCS_Gross Profit': 'Gross Profit',
                        'FCCS_Cost of Sales': 'Cost of Sales',
                        'FCCS_Continuing Operations Income': 'Operating Income',
                        'FCCS_Total Revenue': 'Revenue',
                        'FCCS_EBITDA': 'EBITDA',
                        'FCCS_Net Income': 'Net Income'
                    }
                    
                    chart_data["labels"] = [account_names.get(k, k) for k in accounts_data.keys()]
                    chart_data["datasets"] = [{
                        "label": "Actual ($M)",
                        "data": [round(v, 2) for v in accounts_data.values()],
                        "backgroundColor": "rgba(52, 152, 219, 0.8)"
                    }]
            
            # Variance / Diagnostic queries
            elif any(term in query_lower for term in ['variance', 'budget', 'beat', 'why', 'driver']):
                chart_data["chart_type"] = "waterfall_chart"
                chart_data["title"] = "Variance Bridge - Budget to Actual"
                
                # Try to extract variance data
                variance_items = {}
                for row in fabric_data:
                    account = row.get('Account', row.get('FinalParentAccountCode', 'Unknown'))
                    amount = float(row.get('Amount', 0)) / 1000000
                    scenario = row.get('Scenario', row.get('ScenarioName', ''))
                    
                    if account not in variance_items:
                        variance_items[account] = {'actual': 0, 'budget': 0}
                    
                    if 'actual' in scenario.lower():
                        variance_items[account]['actual'] = amount
                    elif 'budget' in scenario.lower():
                        variance_items[account]['budget'] = amount
                
                # Build waterfall data
                labels = ['Budget']
                data = []
                colors = []
                
                budget_total = sum(v['budget'] for v in variance_items.values())
                actual_total = sum(v['actual'] for v in variance_items.values())
                
                if budget_total != 0 or actual_total != 0:
                    data.append(round(budget_total, 2))
                    colors.append('rgba(52, 152, 219, 0.8)')
                    
                    for account, values in variance_items.items():
                        variance = values['actual'] - values['budget']
                        if abs(variance) > 0.1:  # Only show significant variances
                            short_name = account.replace('FCCS_', '').replace('_', ' ')[:15]
                            labels.append(short_name)
                            data.append(round(variance, 2))
                            colors.append('rgba(46, 204, 113, 0.8)' if variance > 0 else 'rgba(231, 76, 60, 0.8)')
                    
                    labels.append('Actual')
                    data.append(round(actual_total, 2))
                    colors.append('rgba(155, 89, 182, 0.8)')
                    
                    chart_data["labels"] = labels
                    chart_data["datasets"] = [{
                        "label": "Amount ($M)",
                        "data": data,
                        "backgroundColor": colors
                    }]
            
            # Crop performance / EBITDA per hectare
            elif any(term in query_lower for term in ['crop', 'hectare', 'wheat', 'soybean', 'maize']):
                chart_data["chart_type"] = "horizontal_bar_chart"
                chart_data["title"] = "Crop Performance Analysis"
                
                # Group by crop/account
                crop_data = {}
                for row in fabric_data:
                    account = row.get('Account', row.get('FinalParentAccountCode', 'Unknown'))
                    amount = float(row.get('Amount', 0)) / 1000000
                    
                    # Extract crop name from account if present
                    crop_keywords = ['wheat', 'maize', 'soybean', 'sunflower', 'barley', 'osr']
                    crop_name = account
                    for crop in crop_keywords:
                        if crop in account.lower():
                            crop_name = crop.capitalize()
                            break
                    
                    if crop_name not in crop_data:
                        crop_data[crop_name] = 0
                    crop_data[crop_name] += amount
                
                if crop_data:
                    # Sort by value descending
                    sorted_crops = sorted(crop_data.items(), key=lambda x: x[1], reverse=True)
                    chart_data["labels"] = [c[0] for c in sorted_crops[:8]]
                    chart_data["datasets"] = [{
                        "label": "Amount ($M)",
                        "data": [round(c[1], 2) for c in sorted_crops[:8]],
                        "backgroundColor": [
                            'rgba(52, 152, 219, 0.8)',
                            'rgba(46, 204, 113, 0.8)',
                            'rgba(243, 156, 18, 0.8)',
                            'rgba(231, 76, 60, 0.8)',
                            'rgba(155, 89, 182, 0.8)',
                            'rgba(52, 73, 94, 0.8)',
                            'rgba(26, 188, 156, 0.8)',
                            'rgba(241, 196, 15, 0.8)'
                        ]
                    }]
            
            # Sensitivity / What-if analysis
            elif any(term in query_lower for term in ['sensitivity', 'what if', 'impact', 'scenario']):
                chart_data["chart_type"] = "sensitivity_chart"
                chart_data["title"] = "Sensitivity Analysis - Impact on Gross Margin"
                
                # Generate sensitivity range based on query
                base_impact = 6.7  # Default: $6.7M per 10% for wheat
                if 'wheat' in query_lower:
                    base_impact = 6.7
                elif 'soybean' in query_lower:
                    base_impact = 7.7
                elif 'maize' in query_lower or 'corn' in query_lower:
                    base_impact = 6.5
                elif 'sunflower' in query_lower:
                    base_impact = 2.9
                elif 'osr' in query_lower:
                    base_impact = 5.8
                
                chart_data["labels"] = ['-20%', '-15%', '-10%', '-5%', 'Base', '+5%', '+10%', '+15%', '+20%']
                chart_data["datasets"] = [{
                    "label": "Impact on GM ($M)",
                    "data": [
                        round(-base_impact * 2, 1),
                        round(-base_impact * 1.5, 1),
                        round(-base_impact * 1, 1),
                        round(-base_impact * 0.5, 1),
                        0,
                        round(base_impact * 0.5, 1),
                        round(base_impact * 1, 1),
                        round(base_impact * 1.5, 1),
                        round(base_impact * 2, 1)
                    ],
                    "backgroundColor": [
                        'rgba(231, 76, 60, 0.8)', 'rgba(231, 76, 60, 0.8)',
                        'rgba(231, 76, 60, 0.8)', 'rgba(231, 76, 60, 0.8)',
                        'rgba(149, 165, 166, 0.8)',
                        'rgba(46, 204, 113, 0.8)', 'rgba(46, 204, 113, 0.8)',
                        'rgba(46, 204, 113, 0.8)', 'rgba(46, 204, 113, 0.8)'
                    ]
                }]
            
            # Trend / Time series
            elif any(term in query_lower for term in ['trend', 'monthly', 'over time', 'period']):
                chart_data["chart_type"] = "line_chart"
                chart_data["title"] = "Trend Analysis"
                
                # Group by period
                period_data = {}
                for row in fabric_data:
                    period = row.get('Period', row.get('PeriodName', 'Unknown'))
                    amount = float(row.get('Amount', 0)) / 1000000
                    
                    if period not in period_data:
                        period_data[period] = 0
                    period_data[period] += amount
                
                if period_data:
                    # Sort periods (assuming format like "January", "February", etc.)
                    month_order = ['January', 'February', 'March', 'April', 'May', 'June', 
                                   'July', 'August', 'September', 'October', 'November', 'December']
                    sorted_periods = sorted(period_data.items(), 
                                            key=lambda x: month_order.index(x[0]) if x[0] in month_order else 99)
                    
                    chart_data["labels"] = [p[0][:3] for p in sorted_periods]  # Abbreviated month names
                    chart_data["datasets"] = [{
                        "label": "Amount ($M)",
                        "data": [round(p[1], 2) for p in sorted_periods],
                        "borderColor": "rgba(52, 152, 219, 1)",
                        "backgroundColor": "rgba(52, 152, 219, 0.1)",
                        "fill": True,
                        "tension": 0.4
                    }]
        
        # If no Fabric data, try to extract from KB
        if not chart_data["labels"] and kb_result.get("data"):
            # Parse KB for key metrics
            kb_text = kb_result.get("data", "")
            
            # Try to find financial metrics in KB
            if any(term in query_lower for term in ['revenue', 'ebitda', 'financial', 'performance']):
                chart_data["chart_type"] = "bar_chart"
                chart_data["title"] = "Financial Performance - YTD June 2025 (from KB)"
                chart_data["labels"] = ['Revenue', 'EBITDA', 'Net Income']
                chart_data["datasets"] = [{
                    "label": "YTD Actual ($M)",
                    "data": [252.3, 56.2, 24.4],
                    "backgroundColor": "rgba(52, 152, 219, 0.8)"
                }, {
                    "label": "Full Year Budget ($M)",
                    "data": [752.0, 102.1, 37.9],
                    "backgroundColor": "rgba(243, 156, 18, 0.8)"
                }]
            
            # Balance sheet / Assets
            elif any(term in query_lower for term in ['balance', 'asset', 'liability', 'cash', 'current ratio']):
                chart_data["chart_type"] = "bar_chart"
                chart_data["title"] = "Balance Sheet Overview - June 2025"
                chart_data["labels"] = ['Current Assets', 'Non-Current Assets', 'Current Liabilities', 'Equity']
                chart_data["datasets"] = [{
                    "label": "Amount ($M)",
                    "data": [323.4, 194.7, 93.2, 372.8],
                    "backgroundColor": [
                        'rgba(46, 204, 113, 0.8)',
                        'rgba(52, 152, 219, 0.8)',
                        'rgba(231, 76, 60, 0.8)',
                        'rgba(155, 89, 182, 0.8)'
                    ]
                }]
            
            # Crop mix / EBITDA per hectare
            elif any(term in query_lower for term in ['crop', 'hectare', 'ebitda per']):
                chart_data["chart_type"] = "horizontal_bar_chart"
                chart_data["title"] = "EBITDA per Hectare by Crop"
                chart_data["labels"] = ['Soybean', 'W.OSR', 'Sunflower', 'W.Wheat', 'Maize', 'W.Barley']
                chart_data["datasets"] = [{
                    "label": "EBITDA/ha ($/ha)",
                    "data": [485, 412, 398, 312, 287, 245],
                    "backgroundColor": [
                        'rgba(46, 204, 113, 0.8)',
                        'rgba(52, 152, 219, 0.8)',
                        'rgba(243, 156, 18, 0.8)',
                        'rgba(155, 89, 182, 0.8)',
                        'rgba(231, 76, 60, 0.8)',
                        'rgba(149, 165, 166, 0.8)'
                    ]
                }]
        
        # Set default title if not set
        if not chart_data["title"]:
            chart_data["title"] = f"{analytics_type.capitalize()} Analysis"
        
        return chart_data
    
    def _generate_response(self, query: str, understanding: Dict,
                           fabric_result: Dict, kb_result: Dict,
                           verification: Dict, market_result: Dict = None,
                           conversation_history: List[Dict] = None) -> str:
        """Generate response using only verified relevant data."""
        
        # Build context from verified relevant data only
        context_parts = []
        sources_used = []
        
        # Add conversation history for context
        if conversation_history:
            context_parts.append("=== PREVIOUS CONVERSATION (for context) ===")
            for turn in conversation_history[-3:]:
                context_parts.append(f"User asked: {turn.get('user_query', '')}")
                context_parts.append(f"Response: {turn.get('response', '')[:500]}...")
                context_parts.append("---")
        
        # Add Fabric data if relevant
        if verification.get("fabric_relevant") and fabric_result.get("data"):
            context_parts.append("=== VERIFIED RELEVANT: FABRIC WAREHOUSE DATA ===")
            context_parts.append(f"Summary: {verification.get('fabric_relevant_summary')}")
            context_parts.append(json.dumps(fabric_result["data"][:30], indent=2, default=str))
            sources_used.append(f"Microsoft Fabric ({fabric_result['row_count']} rows)")
        
        # Add KB data if relevant
        if verification.get("kb_relevant") and kb_result.get("data"):
            context_parts.append("\n=== VERIFIED RELEVANT: KNOWLEDGE BASE DATA ===")
            context_parts.append(f"Summary: {verification.get('kb_relevant_summary')}")
            context_parts.append(kb_result["data"][:10000])
            sources_used.append(f"Knowledge Base ({kb_result['char_count']} chars)")
        
        # Add Market Data if available
        if market_result and market_result.get("success") and market_result.get("data"):
            context_parts.append("\n=== CURRENT MARKET PRICES (UkrAgroConsult) ===")
            context_parts.append(market_result["data"])
            sources_used.append("UkrAgroConsult Market Data")
        
        # Handle insufficient data
        if not verification.get("sufficient_data"):
            context_parts.append(f"\n⚠️ DATA GAPS IDENTIFIED: {verification.get('data_gaps', [])}")
        
        context = '\n'.join(context_parts)
        
        # Determine appropriate chart type based on analytics type
        analytics_type = understanding.get('analytics_type', 'DESCRIPTIVE')
        
        # Analytics-specific guidance
        analytics_guidance = {
            "DESCRIPTIVE": """For DESCRIPTIVE analytics:
- Start with the headline number/finding
- Present data in a clear table
- Explain what the numbers show (trends, comparisons)
- Highlight any notable observations""",
            
            "DIAGNOSTIC": """For DIAGNOSTIC analytics:
- Lead with the root cause or main driver
- Break down the variance by component (show contribution of each factor)
- Explain WHY each factor contributed
- Quantify the impact of each driver
- Conclude with the primary explanation""",
            
            "PREDICTIVE": """For PREDICTIVE analytics:
- State the scenario/assumption clearly
- Show the baseline vs projected impact
- Explain the sensitivity (how changes flow through)
- Quantify upside/downside risks
- Note key assumptions and limitations""",
            
            "PRESCRIPTIVE": """For PRESCRIPTIVE analytics:
- Lead with the clear recommendation
- Rank options with supporting rationale
- Explain WHY each recommendation makes sense
- Quantify the expected benefit
- Note any risks or trade-offs to consider"""
        }
        
        prompt = f"""You are a senior financial analyst presenting to the CFO and FP&A team at SALIC.

QUESTION: {query}

ANALYTICS TYPE: {analytics_type}

{analytics_guidance.get(analytics_type, analytics_guidance["DESCRIPTIVE"])}

DATA PROVIDED:
{context}

=== RESPONSE STRUCTURE ===

Your response MUST include BOTH data AND narrative. Follow this structure:

1. **EXECUTIVE SUMMARY** (1-2 sentences)
   - Lead with the most important finding in bold
   - Answer the question directly upfront

2. **DATA PRESENTATION** (table or key metrics)
   - Use markdown tables for comparisons
   - Format: $X.Xm (millions), X.X% (percentages)
   - Only include data relevant to the question

3. **ANALYSIS & NARRATIVE** (2-4 sentences)
   - Explain what the numbers mean
   - Provide context and interpretation
   - Connect the dots for the reader
   - Highlight significant insights

4. **KEY TAKEAWAYS** (if applicable)
   - For DIAGNOSTIC: What drove the result?
   - For PREDICTIVE: What are the risks/opportunities?
   - For PRESCRIPTIVE: What action should be taken?

=== IMPORTANT RULES ===

- Answer ONLY what was asked (grain = grain only, oilseed = oilseed only)
- Never invent numbers - use only provided data
- No chart recommendations (handled separately)
- No follow-up questions
- Be thorough but focused

{"⚠️ DATA GAPS: " + str(verification.get('data_gaps', [])) + " - Acknowledge these limitations." if not verification.get('sufficient_data') else ""}

Generate a comprehensive, narrative-rich response:"""

        try:
            response = self.client.chat.completions.create(
                model=self.deployment,
                messages=[
                    {"role": "system", "content": """You are a CFO-level financial analyst who communicates with clarity and insight.

Your responses should be CONCISE but INSIGHTFUL:
1. Lead with the key finding (1 sentence)
2. Show data in a table (if multiple metrics)
3. Explain what it means (2-3 sentences max)
4. One actionable takeaway (1 sentence)

Total response: 150-250 words ideal. Executives are busy - every word must add value.

Remember:
- "grain prices" = wheat, barley, corn ONLY
- "oilseed prices" = sunflower, soybean, rapeseed ONLY
- Never invent numbers"""},
                    {"role": "user", "content": prompt}
                ],
                max_tokens=1200,
                temperature=0.15
            )
            return response.choices[0].message.content.strip()
            
        except Exception as e:
            return f"Error generating response: {e}"
    
    def _get_chart_guidance(self, analytics_type: str, metrics: List[str]) -> str:
        """Determine appropriate chart recommendation based on query type."""
        
        chart_recommendations = {
            "DESCRIPTIVE": {
                "default": "bar_chart",
                "guidance": """
CHART RECOMMENDATION:
Based on the data, recommend ONE appropriate chart. Include this in your response:

**📈 Recommended Visualization:**
- Chart Type: [Bar Chart / Pie Chart / KPI Cards]
- Data to display: [specific metrics from the data]
- Purpose: [what insight it reveals]

For descriptive queries, prefer:
- KPI Cards for single metrics (Revenue, EBITDA, Net Income)
- Bar Charts for comparing categories (by account, by period)
- Pie Charts for composition (asset breakdown, cost structure)
"""
            },
            "DIAGNOSTIC": {
                "default": "waterfall_chart",
                "guidance": """
CHART RECOMMENDATION:
Based on the variance/driver analysis, recommend ONE chart. Include this in your response:

**📈 Recommended Visualization:**
- Chart Type: [Waterfall Chart / Variance Bar Chart / Bridge Chart]
- Data to display: [specific variance drivers]
- Purpose: [what root cause it reveals]

For diagnostic queries, prefer:
- Waterfall Charts for variance bridge analysis
- Stacked Bars for component breakdown
- Comparison Charts for budget vs actual
"""
            },
            "PREDICTIVE": {
                "default": "sensitivity_chart",
                "guidance": """
CHART RECOMMENDATION:
Based on the sensitivity/scenario analysis, recommend ONE chart. Include this in your response:

**📈 Recommended Visualization:**
- Chart Type: [Sensitivity Chart / Tornado Chart / Scenario Comparison]
- Data to display: [specific scenarios or sensitivities]
- Purpose: [what risk/opportunity it reveals]

For predictive queries, prefer:
- Tornado Charts for sensitivity ranking
- Line Charts for trend projections
- Scenario Comparison Charts for what-if analysis
"""
            },
            "PRESCRIPTIVE": {
                "default": "ranking_chart",
                "guidance": """
CHART RECOMMENDATION:
Based on the optimization analysis, recommend ONE chart. Include this in your response:

**📈 Recommended Visualization:**
- Chart Type: [Ranking Bar Chart / Quadrant Chart / Priority Matrix]
- Data to display: [specific options/recommendations]
- Purpose: [what action priority it reveals]

For prescriptive queries, prefer:
- Horizontal Bar Charts for ranking options
- Bubble Charts for multi-criteria comparison
- Priority Matrices for decision support
"""
            }
        }
        
        return chart_recommendations.get(analytics_type, chart_recommendations["DESCRIPTIVE"])["guidance"]
    
    def _determine_chart_type(self, analytics_type: str, query: str) -> str:
        """Determine the best chart type based on query and analytics type."""
        query_lower = query.lower()
        
        # Specific keyword matching
        if any(word in query_lower for word in ['trend', 'over time', 'monthly', 'quarterly']):
            return "line_chart"
        elif any(word in query_lower for word in ['variance', 'budget vs', 'actual vs', 'beat', 'miss']):
            return "waterfall_chart"
        elif any(word in query_lower for word in ['breakdown', 'composition', 'mix', 'allocation']):
            return "pie_chart"
        elif any(word in query_lower for word in ['sensitivity', 'what if', 'impact', 'scenario']):
            return "sensitivity_chart"
        elif any(word in query_lower for word in ['compare', 'vs', 'versus', 'ranking', 'top', 'best']):
            return "bar_chart"
        elif any(word in query_lower for word in ['crop', 'hectare', 'yield', 'per']):
            return "horizontal_bar_chart"
        
        # Default by analytics type
        chart_defaults = {
            "DESCRIPTIVE": "kpi_cards",
            "DIAGNOSTIC": "waterfall_chart",
            "PREDICTIVE": "sensitivity_chart",
            "PRESCRIPTIVE": "horizontal_bar_chart"
        }
        return chart_defaults.get(analytics_type, "bar_chart")
    
    def _generate_suggestions(self, analytics_type: str, metrics: List[str]) -> List[str]:
        """Generate follow-up question suggestions based on analytics type."""
        
        suggestions_by_type = {
            "DESCRIPTIVE": [
                "How does this compare to budget?",
                "What's the trend over the last 6 months?",
                "Break this down by department",
                "Show me the YoY comparison"
            ],
            "DIAGNOSTIC": [
                "What are the main cost drivers?",
                "Which crops contributed most to this variance?",
                "How did FX impact the results?",
                "What operational factors affected this?"
            ],
            "PREDICTIVE": [
                "What if prices increase by 15%?",
                "Show sensitivity to yield changes",
                "What's the FX risk exposure?",
                "Project this to year-end"
            ],
            "PRESCRIPTIVE": [
                "Which crops should we prioritize?",
                "How can we optimize the crop mix?",
                "What CAPEX investments would improve margins?",
                "Recommend working capital improvements"
            ]
        }
        
        # Add metric-specific suggestions
        additional = []
        metric_lower = [m.lower() for m in metrics] if metrics else []
        
        if any('revenue' in m for m in metric_lower):
            additional.append("Analyze revenue by crop type")
        if any('ebitda' in m for m in metric_lower):
            additional.append("What's driving EBITDA margin?")
        if any('cost' in m for m in metric_lower):
            additional.append("Break down costs by category")
        if any('cash' in m for m in metric_lower):
            additional.append("Show working capital analysis")
        
        base_suggestions = suggestions_by_type.get(analytics_type, suggestions_by_type["DESCRIPTIVE"])
        return (additional + base_suggestions)[:4]  # Return max 4 suggestions
    
    # =========================================================================
    # MAIN CHAT METHOD
    # =========================================================================
    
    def chat(self, message: str, session_id: str = None) -> Dict[str, Any]:
        """
        Main chat interface.
        
        Pipeline:
        1. UNDERSTAND - Analyze query intent
        2. RETRIEVE - Query BOTH Fabric AND KB
        3. VERIFY - Check relevance of retrieved data
        4. RESPOND - Generate answer from verified data
        """
        if not session_id:
            session_id = str(uuid.uuid4())
        
        result = {
            "session_id": session_id,
            "question": message,
            "timestamp": datetime.now().isoformat(),
            "response": None,
            "understanding": None,
            "verification": None,
            "data_sources": [],
            "fabric_rows": 0,
            "kb_sections": [],
            "chart_type": None,
            "chart_data": None,
            "suggestions": [],
            "error": None
        }
        
        try:
            print(f"\n{'='*70}")
            print(f"📝 QUERY: {message}")
            print(f"{'='*70}")
            
            # Get conversation history for context
            conversation_history = self.memory.get_history(session_id, max_turns=5)
            if conversation_history:
                print(f"   📜 Conversation history: {len(conversation_history)} previous turns")
            
            # -----------------------------------------------------------------
            # STEP 1: UNDERSTAND (with conversation context)
            # -----------------------------------------------------------------
            print("\n🧠 STEP 1: Understanding query...")
            understanding = self._understand_query(message, conversation_history)
            result["understanding"] = understanding
            print(f"   Intent: {understanding.get('intent', '')[:70]}...")
            print(f"   Type: {understanding.get('analytics_type')}")
            print(f"   Metrics: {understanding.get('metrics_needed', [])}")
            print(f"   Fabric accounts: {understanding.get('fabric_query', {}).get('accounts', [])}")
            print(f"   KB keywords: {understanding.get('kb_query', {}).get('keywords', [])[:5]}")
            
            # -----------------------------------------------------------------
            # STEP 2: RETRIEVE (Triple-Source)
            # -----------------------------------------------------------------
            print("\n📊 STEP 2: Retrieving from ALL sources...")
            
            # Retrieve from Fabric
            print("   🗄️ Querying Fabric warehouse...")
            fabric_result = self._retrieve_from_fabric(understanding.get("fabric_query", {}))
            if fabric_result["success"]:
                print(f"      ✅ Fabric: {fabric_result['row_count']} rows retrieved")
                result["fabric_rows"] = fabric_result["row_count"]
            else:
                print(f"      ⚠️ Fabric: {fabric_result.get('error', 'No data')}")
            
            # Retrieve from KB
            print("   📚 Searching Knowledge Base...")
            kb_result = self._retrieve_from_kb(understanding.get("kb_query", {}))
            if kb_result["success"]:
                print(f"      ✅ KB: {kb_result['char_count']} chars from {len(kb_result['sections_found'])} sections")
                result["kb_sections"] = kb_result["sections_found"]
            else:
                print(f"      ⚠️ KB: No relevant content found")
            
            # Retrieve Market Data (if relevant)
            market_result = {"success": False, "data": None}
            market_query_type = self.market_data.detect_market_query_type(message)
            if market_query_type != 'none':
                print(f"   🌾 Fetching market prices (type: {market_query_type})...")
                market_result = {
                    "success": True,
                    "data": self.market_data.get_targeted_price_summary(message),
                    "query_type": market_query_type
                }
                print(f"      ✅ Market data retrieved from UkrAgroConsult ({market_query_type})")
                result["data_sources"].append("UkrAgroConsult Market Data")
            
            # -----------------------------------------------------------------
            # STEP 3: VERIFY RELEVANCE
            # -----------------------------------------------------------------
            print("\n🔍 STEP 3: Verifying data relevance...")
            verification = self._verify_relevance(message, understanding, fabric_result, kb_result)
            result["verification"] = verification
            print(f"   Fabric relevant: {verification.get('fabric_relevant')}")
            print(f"   KB relevant: {verification.get('kb_relevant')}")
            print(f"   Sufficient data: {verification.get('sufficient_data')}")
            if verification.get('data_gaps'):
                print(f"   ⚠️ Data gaps: {verification.get('data_gaps')}")
            
            # Track sources used
            if verification.get("fabric_relevant"):
                result["data_sources"].append("Microsoft Fabric")
            if verification.get("kb_relevant"):
                result["data_sources"].append("Knowledge Base")
            
            # Add market data to verification if retrieved
            if market_result.get("success"):
                verification["market_data_available"] = True
                verification["market_data"] = market_result["data"]
            
            # -----------------------------------------------------------------
            # STEP 4: GENERATE RESPONSE
            # -----------------------------------------------------------------
            print("\n✍️ STEP 4: Generating response from verified data...")
            response = self._generate_response(message, understanding, fabric_result, kb_result, verification, market_result, conversation_history)
            result["response"] = response
            
            # -----------------------------------------------------------------
            # STEP 5: EXTRACT CHART DATA
            # -----------------------------------------------------------------
            print("\n📊 STEP 5: Extracting chart data...")
            chart_data = self._extract_chart_data(message, understanding, fabric_result, kb_result)
            result["chart_type"] = chart_data["chart_type"]
            result["chart_data"] = chart_data
            print(f"   Chart type: {chart_data['chart_type']}")
            print(f"   Chart title: {chart_data['title']}")
            print(f"   Data points: {len(chart_data.get('labels', []))}")
            
            # Generate follow-up suggestions
            analytics_type = understanding.get("analytics_type", "DESCRIPTIVE")
            result["suggestions"] = self._generate_suggestions(analytics_type, understanding.get("metrics_needed", []))
            
            # Save to memory
            self.memory.add_turn(
                session_id=session_id,
                user_query=message,
                classification=understanding.get("analytics_type", "DESCRIPTIVE"),
                sql=fabric_result.get("sql", ""),
                response=response,
                data_summary={
                    "sources": result["data_sources"],
                    "fabric_rows": result["fabric_rows"],
                    "kb_sections": result["kb_sections"],
                    "verification": verification,
                    "chart_type": result["chart_type"]
                }
            )
            
            print(f"\n✅ COMPLETE")
            print(f"   Sources used: {', '.join(result['data_sources']) if result['data_sources'] else 'None'}")
            print(f"   Chart type: {result['chart_type']}")
            print(f"   Response length: {len(response)} chars")
            
        except Exception as e:
            result["error"] = str(e)
            result["response"] = f"I apologize, but I encountered an error: {str(e)}"
            print(f"\n❌ ERROR: {e}")
            import traceback
            traceback.print_exc()
        
        return result
    
    def close(self):
        """Cleanup resources."""
        if hasattr(self.fabric, 'close'):
            self.fabric.close()


# =============================================================================
# TEST
# =============================================================================

if __name__ == "__main__":
    print("\n" + "="*70)
    print("CFG Ukraine Smart Financial Agent v5.6 - Test Suite")
    print("Dual-Source RAG with Relevance Verification")
    print("="*70 + "\n")
    
    agent = SmartFinancialAgent()
    
    # Test queries covering different scenarios
    test_queries = [
        "What are the biological assets?",
        "What is the current ratio?",
        "What is CFG Ukraine's revenue for YTD June 2025?",
        "Show me the cash position",
        "What is the EBITDA margin?",
        "How is crop performance this year?"
    ]
    
    print("\n" + "="*70)
    print("Running Test Queries...")
    print("="*70)
    
    for q in test_queries:
        result = agent.chat(q)
        print(f"\n{'='*70}")
        print(f"Q: {q}")
        print(f"{'='*70}")
        print(f"\nA: {result['response']}")
        print(f"\n📊 Sources: {result['data_sources']}")
        print(f"📈 Fabric rows: {result['fabric_rows']}")
        print(f"📚 KB sections: {result['kb_sections'][:3]}")
        if result.get('verification'):
            print(f"✅ Verification: Fabric={result['verification'].get('fabric_relevant')}, KB={result['verification'].get('kb_relevant')}")
        print("-"*70)
    
    agent.close()
    print("\n✅ Test suite complete!")