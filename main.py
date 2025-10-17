import requests
import sqlite3
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from datetime import datetime, timedelta
import time
import json
from typing import Dict, List, Optional


class CryptoDataETL:
    def __init__(self, db_path: str = "crypto_data.db"):

        self.db_path = db_path
        self.base_url = "https://api.coingecko.com/api/v3"
        self.coins = ["bitcoin", "ethereum"]
        self.init_database()

    def init_database(self):
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS crypto_prices (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                coin_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                name TEXT NOT NULL,
                current_price REAL NOT NULL,
                market_cap REAL,
                volume_24h REAL,
                price_change_24h REAL,
                price_change_percentage_24h REAL,
                timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS price_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                coin_id TEXT NOT NULL,
                price REAL NOT NULL,
                market_cap REAL,
                volume REAL,
                date DATE NOT NULL,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(coin_id, date)
            )
        """)

        conn.commit()
        conn.close()
        print(f"✅ Database initialized: {self.db_path}")

    def extract_current_prices(self) -> Optional[List[Dict]]:
        try:
            url = f"{self.base_url}/simple/price"
            params = {
                'ids': ','.join(self.coins),
                'vs_currencies': 'usd',
                'include_market_cap': 'true',
                'include_24hr_vol': 'true',
                'include_24hr_change': 'true',
                'include_last_updated_at': 'true'
            }

            print("🔄 Fetching current prices from CoinGecko API...")
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()

            data = response.json()
            print(f"✅ Successfully fetched data for {len(data)} coins")
            return data

        except requests.RequestException as e:
            print(f"❌ Error fetching current prices: {e}")
            return None
        except json.JSONDecodeError as e:
            print(f"❌ Error parsing JSON response: {e}")
            return None

    def extract_historical_data(self, coin_id: str, days: int = 7) -> Optional[Dict]:
        try:
            url = f"{self.base_url}/coins/{coin_id}/market_chart"
            params = {
                'vs_currency': 'usd',
                'days': days,
                'interval': 'daily'
            }

            print(f"🔄 Fetching {days}-day history for {coin_id}...")
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()

            data = response.json()
            return data

        except requests.RequestException as e:
            print(f"❌ Error fetching historical data for {coin_id}: {e}")
            return None
        except json.JSONDecodeError as e:
            print(f"❌ Error parsing JSON response: {e}")
            return None

    def transform_current_data(self, raw_data: Dict) -> List[Dict]:
        transformed_data = []

        coin_info = {
            'bitcoin': {'symbol': 'BTC', 'name': 'Bitcoin'},
            'ethereum': {'symbol': 'ETH', 'name': 'Ethereum'}
        }

        for coin_id, price_data in raw_data.items():
            if coin_id in coin_info:
                transformed_record = {
                    'coin_id': coin_id,
                    'symbol': coin_info[coin_id]['symbol'],
                    'name': coin_info[coin_id]['name'],
                    'current_price': price_data['usd'],
                    'market_cap': price_data.get('usd_market_cap'),
                    'volume_24h': price_data.get('usd_24h_vol'),
                    'price_change_24h': price_data.get('usd_24h_change'),
                    'price_change_percentage_24h': price_data.get('usd_24h_change'),
                    'timestamp': datetime.now().isoformat()
                }
                transformed_data.append(transformed_record)

        print(f"✅ Transformed {len(transformed_data)} current price records")
        return transformed_data

    def transform_historical_data(self, coin_id: str, raw_data: Dict) -> List[Dict]:
        transformed_data = []

        prices = raw_data.get('prices', [])
        market_caps = raw_data.get('market_caps', [])
        volumes = raw_data.get('total_volumes', [])

        for i, (timestamp, price) in enumerate(prices):
            date = datetime.fromtimestamp(timestamp / 1000).date()

            record = {
                'coin_id': coin_id,
                'price': price,
                'market_cap': market_caps[i][1] if i < len(market_caps) else None,
                'volume': volumes[i][1] if i < len(volumes) else None,
                'date': date.isoformat()
            }
            transformed_data.append(record)

        print(f"✅ Transformed {len(transformed_data)} historical records for {coin_id}")
        return transformed_data

    def load_current_prices(self, data: List[Dict]):
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()

        for record in data:
            cursor.execute("""
                INSERT INTO crypto_prices (
                    coin_id, symbol, name, current_price, market_cap, 
                    volume_24h, price_change_24h, price_change_percentage_24h, timestamp
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                record['coin_id'], record['symbol'], record['name'],
                record['current_price'], record['market_cap'],
                record['volume_24h'], record['price_change_24h'],
                record['price_change_percentage_24h'], record['timestamp']
            ))

        conn.commit()
        conn.close()
        print(f"✅ Loaded {len(data)} current price records to database")

    def load_historical_data(self, data: List[Dict]):
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()

        for record in data:
            cursor.execute("""
                INSERT OR REPLACE INTO price_history (
                    coin_id, price, market_cap, volume, date
                ) VALUES (?, ?, ?, ?, ?)
            """, (
                record['coin_id'], record['price'], record['market_cap'],
                record['volume'], record['date']
            ))

        conn.commit()
        conn.close()
        print(f"✅ Loaded {len(data)} historical records to database")

    def run_etl_pipeline(self):

        print("🚀 Starting Crypto Data ETL Pipeline...")
        print("=" * 50)
        current_data = self.extract_current_prices()
        if current_data:
            transformed_current = self.transform_current_data(current_data)
            self.load_current_prices(transformed_current)

        for coin_id in self.coins:
            historical_data = self.extract_historical_data(coin_id, days=7)
            if historical_data:
                transformed_historical = self.transform_historical_data(coin_id, historical_data)
                self.load_historical_data(transformed_historical)

            time.sleep(1)

        print("=" * 50)
        print("✅ ETL Pipeline completed successfully!")

    def analyze_trends(self) -> pd.DataFrame:
        conn = sqlite3.connect(self.db_path)

        query = """
            SELECT 
                coin_id,
                date,
                price,
                LAG(price) OVER (PARTITION BY coin_id ORDER BY date) as prev_price,
                volume,
                market_cap
            FROM price_history 
            WHERE date >= date('now', '-7 days')
            ORDER BY coin_id, date
        """

        df = pd.read_sql_query(query, conn)
        conn.close()
        df['price_change'] = df['price'] - df['prev_price']
        df['price_change_pct'] = (df['price_change'] / df['prev_price']) * 100
        df['date'] = pd.to_datetime(df['date'])

        return df

    def create_visualizations(self):
        df = self.analyze_trends()

        if df.empty:
            print("❌ No data available for visualization")
            return
        fig, axes = plt.subplots(2, 2, figsize=(15, 12))
        fig.suptitle('Crypto Price Analysis - Last 7 Days', fontsize=16, fontweight='bold')

        coins = df['coin_id'].unique()
        colors = ['#FF6B35', '#004E89']  # Bitcoin: Orange, Ethereum: Blue

        for i, coin in enumerate(coins):
            coin_data = df[df['coin_id'] == coin].copy()

            if coin_data.empty:
                continue
            axes[i, 0].plot(coin_data['date'], coin_data['price'],
                            color=colors[i], linewidth=2, marker='o', markersize=4)
            axes[i, 0].set_title(f'{coin.title()} Price Trend', fontweight='bold')
            axes[i, 0].set_xlabel('Date')
            axes[i, 0].set_ylabel('Price (USD)')
            axes[i, 0].grid(True, alpha=0.3)
            axes[i, 0].xaxis.set_major_formatter(mdates.DateFormatter('%m-%d'))
            axes[i, 1].bar(coin_data['date'], coin_data['price_change_pct'],
                           color=colors[i], alpha=0.7)
            axes[i, 1].set_title(f'{coin.title()} Daily Change (%)', fontweight='bold')
            axes[i, 1].set_xlabel('Date')
            axes[i, 1].set_ylabel('Change (%)')
            axes[i, 1].grid(True, alpha=0.3)
            axes[i, 1].xaxis.set_major_formatter(mdates.DateFormatter('%m-%d'))
            axes[i, 1].axhline(y=0, color='black', linestyle='-', alpha=0.3)

        plt.tight_layout()
        plt.show()
        print("\n📊 PRICE ANALYSIS SUMMARY")
        print("=" * 50)

        for coin in coins:
            coin_data = df[df['coin_id'] == coin]
            if not coin_data.empty:
                latest_price = coin_data['price'].iloc[-1]
                price_change_7d = coin_data['price'].iloc[-1] - coin_data['price'].iloc[0]
                price_change_7d_pct = (price_change_7d / coin_data['price'].iloc[0]) * 100

                print(f"\n{coin.upper()}:")
                print(f"  Current Price: ${latest_price:,.2f}")
                print(f"  7-Day Change: ${price_change_7d:,.2f} ({price_change_7d_pct:+.2f}%)")
                print(f"  Highest: ${coin_data['price'].max():,.2f}")
                print(f"  Lowest: ${coin_data['price'].min():,.2f}")
                print(f"  Average: ${coin_data['price'].mean():,.2f}")

    def get_database_stats(self):

        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM crypto_prices")
        current_count = cursor.fetchone()[0]

        cursor.execute("SELECT COUNT(*) FROM price_history")
        history_count = cursor.fetchone()[0]

        cursor.execute("""
            SELECT coin_id, current_price, timestamp 
            FROM crypto_prices 
            ORDER BY created_at DESC 
            LIMIT 2
        """)
        latest_prices = cursor.fetchall()

        conn.close()

        print("\n📈 DATABASE STATISTICS")
        print("=" * 50)
        print(f"Current Price Records: {current_count}")
        print(f"Historical Records: {history_count}")
        print(f"Total Records: {current_count + history_count}")

        if latest_prices:
            print(f"\nLatest Prices:")
            for coin, price, timestamp in latest_prices:
                print(f"  {coin.upper()}: ${price:,.2f} (at {timestamp[:19]})")


def main():

    print("🚀 CRYPTO DATA ETL PIPELINE")
    print("=" * 50)
    print("Thu thập dữ liệu BTC & ETH từ CoinGecko API")
    print("Phân tích xu hướng giá 7 ngày gần nhất")
    print("=" * 50)

    etl = CryptoDataETL()

    try:
        etl.run_etl_pipeline()
        etl.get_database_stats()
        print("\n🔍 Creating visualizations...")
        etl.create_visualizations()

    except Exception as e:
        print(f"❌ Error in ETL pipeline: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    main()