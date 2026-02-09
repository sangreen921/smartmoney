# monitor_service.py — 后台监控服务（多交易员智能调度）
#
# 功能：
#   1. 操作记录：30 秒/次 抓取
#   2. 持仓数据：检测到新操作时同步更新
#   3. 基础信息：1 小时/次 更新
#   4. 随机调度：避免高并发反爬
#
# 运行方式：
#   python3 monitor_service.py

import asyncio
import json
import sqlite3
import random
import time
from datetime import datetime, timedelta
from playwright.async_api import async_playwright
from urllib.parse import urlparse, parse_qs, urlencode, urlunparse
import os
import requests


# ============================================================
# 配置
# ============================================================
DB_NAME = "smartmoney_v2.db"
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
USER_DATA_DIR = os.path.join(BASE_DIR, "binance_user_data")

# 更新频率
TRADE_UPDATE_INTERVAL = 30      # 操作记录：30秒
PROFILE_UPDATE_INTERVAL = 3600  # 基础信息：1小时
POSITION_CHECK_DELAY = 5        # 检测到新交易后等待5秒再抓持仓

# 并发控制
MAX_CONCURRENT_REQUESTS = 1     # 同时最多1个交易员抓取
REQUEST_JITTER_MIN = 2          # 随机延迟2-8秒
REQUEST_JITTER_MAX = 8


# ============================================================
# 数据库操作
# ============================================================

def get_all_traders():
    """获取所有监控中的交易员"""
    conn = sqlite3.connect(DB_NAME)
    conn.row_factory = sqlite3.Row
    traders = conn.execute("SELECT * FROM traders").fetchall()
    conn.close()
    return [dict(t) for t in traders]


def update_trader_profile(trader_id, data):
    """更新交易员基础信息"""
    conn = sqlite3.connect(DB_NAME)
    conn.execute("""
    UPDATE traders SET
        trader_name = ?,
        roi = ?,
        pnl = ?,
        um_margin_balance = ?,
        cm_margin_balance = ?,
        win_rate = ?,
        max_drawdown = ?,
        subscribers = ?,
        days_active = ?,
        net_transfer = ?,
        last_update = ?
    WHERE top_trader_id = ?
    """, (
        data.get("trader_name"),
        data.get("roi"),
        data.get("pnl"),
        data.get("um_margin_balance"),
        data.get("cm_margin_balance"),
        data.get("win_rate"),
        data.get("max_drawdown"),
        data.get("subscribers"),
        data.get("days_active"),
        data.get("net_transfer"),
        data.get("last_update"),
        trader_id
    ))
    conn.commit()
    conn.close()


def insert_trades(trader_id, trades):
    """插入交易记录（去重）"""
    if not trades:
        return 0
    
    conn = sqlite3.connect(DB_NAME)
    inserted = 0
    
    # 调试：打印第一条数据看结构
    if trades:
        print(f"   [DEBUG] 交易记录示例: {json.dumps(trades[0], indent=2, ensure_ascii=False)}")
    
    for trade in trades:
        # 提取时间戳（多种可能的字段名）
        timestamp = trade.get("time") or trade.get("timestamp") or trade.get("tradeTime") or trade.get("updateTime")
        
        if timestamp:
            try:
                # 可能是毫秒或秒，自动判断
                if timestamp > 10000000000:  # 毫秒
                    trade_time = datetime.utcfromtimestamp(timestamp / 1000).strftime("%Y-%m-%d %H:%M:%S")
                else:  # 秒
                    trade_time = datetime.utcfromtimestamp(timestamp).strftime("%Y-%m-%d %H:%M:%S")
            except Exception as e:
                print(f"   [WARN] 时间戳转换失败: {timestamp}, error: {e}")
                trade_time = None
        else:
            trade_time = None
        
        # 提取其他字段
        symbol = trade.get("symbol") or trade.get("s") or ""
        side = trade.get("side") or trade.get("S") or ""
        
        # 价格和数量
        def safe_float(value, default=0.0):
            if value is None or value == "":
                return default
            try:
                return float(value)
            except (ValueError, TypeError):
                return default
        
        price = safe_float(
            trade.get("price") or trade.get("p") or trade.get("avgPrice") or 
            trade.get("fillPrice") or trade.get("executedPrice")
        )
        
        amount = safe_float(
            trade.get("amount") or trade.get("qty") or trade.get("quantity") or 
            trade.get("q") or trade.get("executedQty") or trade.get("size")
        )
        
        value = safe_float(
            trade.get("executedQuoteQty") 
        )

        try:
            conn.execute("""
            INSERT INTO trade_records (
                top_trader_id, symbol, side, price, amount, timestamp, trade_time
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (
                trader_id,
                symbol,
                side,
                price,
                amount,
                timestamp,
                trade_time
            ))
            inserted += 1
        except sqlite3.IntegrityError:
            pass  # 重复跳过
    
    conn.commit()
    conn.close()
    
    print(f"   [DEBUG] 交易记录：新增 {inserted} 条，跳过 {len(trades) - inserted} 条")
    return inserted


def update_positions(trader_id, positions):
    """更新当前持仓"""
    if not positions:
        return
    
    conn = sqlite3.connect(DB_NAME)
    snapshot_time = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    
    # 清空旧持仓
    conn.execute("DELETE FROM positions_current WHERE top_trader_id = ?", (trader_id,))
    
    # 调试：打印第一条完整数据看结构
    if positions:
        print(f"   [DEBUG] 持仓数据示例: {json.dumps(positions[0], indent=2, ensure_ascii=False)}")
    
    # 插入新持仓
    for pos in positions:
        # 提取字段（尝试多种可能的字段名）
        symbol = pos.get("symbol") or pos.get("s") or ""
        side = pos.get("positionSide") or pos.get("ps") or pos.get("side") or ""
        
        # 数值字段：确保转换为 float
        def safe_float(value, default=0.0):
            if value is None or value == "":
                return default
            try:
                return float(value)
            except (ValueError, TypeError):
                return default
        
        def safe_int(value, default=0):
            if value is None or value == "":
                return default
            try:
                return int(value)
            except (ValueError, TypeError):
                return default
        
        leverage = safe_int(
            pos.get("leverage") or pos.get("l") or pos.get("leverageRatio")
        )
        
        entry_price = safe_float(
            pos.get("entryPrice") or pos.get("ep") or pos.get("avgPrice") or pos.get("averagePrice")
        )
        
        mark_price = safe_float(
            pos.get("markPrice") or pos.get("mp") or pos.get("currentPrice")
        )
        
        position_amount = safe_float(
            pos.get("positionAmount") or pos.get("pa") or pos.get("positionAmt") or 
            pos.get("amount") or pos.get("qty") or pos.get("quantity")
        )
        
        position_value = safe_float(
            pos.get("positionValue") or pos.get("notional") or pos.get("notionalValue") or
            pos.get("positionInitialMargin")
        )
        
        unrealized_pnl = safe_float(
            pos.get("unrealizedProfit") or pos.get("unRealizedProfit") or 
            pos.get("pnl") or pos.get("unrealizedPnl") or pos.get("profit")
        )
        
        roe = safe_float(
            pos.get("roe") or pos.get("roi") or pos.get("returnRate")
        )
        
        # 如果 position_value 为 0，尝试计算：position_amount * mark_price
        if position_value == 0 and position_amount > 0 and mark_price > 0:
            position_value = position_amount * mark_price
        
        conn.execute("""
        INSERT INTO positions_current (
            top_trader_id, symbol, side, leverage, entry_price,
            mark_price, position_amount, position_value, unrealized_pnl, roe, last_update
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            trader_id,
            symbol,
            side,
            leverage,
            entry_price,
            mark_price,
            position_amount,
            position_value,
            unrealized_pnl,
            roe,
            snapshot_time
        ))
    
    conn.commit()
    conn.close()
    
    print(f"   [DEBUG] 成功更新 {len(positions)} 个持仓")


def get_last_trade_count(trader_id):
    """获取上次抓取的交易记录数量"""
    conn = sqlite3.connect(DB_NAME)
    count = conn.execute(
        "SELECT COUNT(*) FROM trade_records WHERE top_trader_id = ?",
        (trader_id,)
    ).fetchone()[0]
    conn.close()
    return count


# ============================================================
# 抓取逻辑（使用 Playwright）
# ============================================================

class TraderScraper:
    """交易员数据抓取器（共享浏览器实例）"""
    
    def __init__(self):
        self.playwright = None
        self.context = None
        self.page = None
    
    async def init(self):
        """初始化浏览器"""
        self.playwright = await async_playwright().start()
        self.context = await self.playwright.chromium.launch_persistent_context(
            user_data_dir=USER_DATA_DIR,
            headless=False,  # True为后台运行
            args=[
                "--disable-blink-features=AutomationControlled"
                "--no-sandbox"
                ]

        )
        self.page = await self.context.new_page()
        print("✅ 浏览器初始化完成")
    
    async def close(self):
        """关闭浏览器"""
        if self.context:
            await self.context.close()
        if self.playwright:
            await self.playwright.stop()
    
    async def fetch_trades(self, trader_id):
        """抓取交易记录（最近 50 条）"""
        url = f"https://www.binance.com/en-JP/smart-money/profile/{trader_id}"
        
        trades = []
        
        async def handle_response(response):
            if "query-order-history" in response.url:
                try:
                    data = await response.json()
                    if data.get("success") and data.get("data"):
                        trades.extend(data["data"])
                except Exception as e:
                    pass
        
        self.page.on("response", handle_response)
        
        try:
            # 改用 domcontentloaded，更快
            await self.page.goto(url, timeout=60000, wait_until="domcontentloaded")
            await self.page.wait_for_timeout(2000)
            
            # 等待页面加载完成
            await self.page.wait_for_load_state("networkidle", timeout=10000)
            
            # 切换到交易记录 tab
            try:
                await self.page.get_by_role("tab", name="Latest Records").click(timeout=5000)
                await self.page.wait_for_timeout(3000)
            except:
                # 如果找不到 tab，尝试其他选择器
                try:
                    await self.page.click('text="Latest Records"', timeout=5000)
                    await self.page.wait_for_timeout(3000)
                except:
                    print(f"   ⚠️  无法切换到交易记录 tab")
            
            # 点击 More 加载更多（最多 3 次）
            for i in range(5):
                try:
                    more_btn = self.page.locator("button:has-text('More')")
                    if await more_btn.count() == 0:
                        break
                    await more_btn.first.click(timeout=3000)
                    await self.page.wait_for_timeout(2000)
                except:
                    break
            
        except Exception as e:
            print(f"❌ 抓取交易记录失败 [{trader_id}]: {e}")
        finally:
            self.page.remove_listener("response", handle_response)
        
        return trades
    
    async def fetch_positions(self, trader_id):
        """抓取当前持仓"""
        url = f"https://www.binance.com/en-JP/smart-money/profile/{trader_id}"
        
        positions = []
        position_api_url = None
        position_headers = None
        
        async def handle_response(response):
            nonlocal position_api_url, position_headers
            if "query-positions" in response.url and self.get_page_param(response.url) == "1":
                try:
                    data = await response.json()
                    if data.get("success") and data.get("data"):
                        positions.extend(data["data"])
                        position_api_url = response.url
                        position_headers = await response.request.headers()
                except Exception as e:
                    pass
        
        self.page.on("response", handle_response)
        
        try:
            # 改用 domcontentloaded
            await self.page.goto(url, timeout=60000, wait_until="domcontentloaded")
            await self.page.wait_for_timeout(2000)
            
            # 等待网络空闲
            try:
                await self.page.wait_for_load_state("networkidle", timeout=10000)
            except:
                pass  # 超时也继续
            
            # 额外等待持仓数据加载
            await self.page.wait_for_timeout(3000)
            
            # 翻页获取完整持仓
            if position_api_url and position_headers:
                clean_headers = {
                    k: v for k, v in position_headers.items()
                    if k.lower() not in {"host", "connection", "content-length"}
                }
                
                page_num = 2
                while page_num <= 5:  # 最多翻5页
                    next_url = self.build_page_url(position_api_url, page_num)
                    
                    data = await self.page.evaluate("""
                    async (args) => {
                        try {
                            const resp = await fetch(args.url, {
                                credentials: 'include',
                                headers: args.headers
                            });
                            return await resp.json();
                        } catch (e) {
                            return { success: false };
                        }
                    }
                    """, {"url": next_url, "headers": clean_headers})
                    
                    if not data.get("success") or not data.get("data"):
                        break
                    
                    positions.extend(data["data"])
                    page_num += 1
                    await self.page.wait_for_timeout(1000)
        
        except Exception as e:
            print(f"❌ 抓取持仓失败 [{trader_id}]: {e}")
        finally:
            self.page.remove_listener("response", handle_response)
        
        return positions
    
    def get_page_param(self, url):
        qs = parse_qs(urlparse(url).query)
        vals = qs.get("page")
        return vals[0] if vals else None
    
    def build_page_url(self, base_url, page):
        parsed = urlparse(base_url)
        qs = parse_qs(parsed.query)
        qs["page"] = [str(page)]
        return urlunparse(parsed._replace(query=urlencode(qs, doseq=True)))


# ============================================================
# 基础信息抓取（HTTP API）
# ============================================================

def fetch_profile_api(trader_id):
    """通过 HTTP API 获取基础信息"""
    url = f"https://www.binance.com/bapi/asset/v1/friendly/future/smart-money/profile?topTraderId={trader_id}"
    
    try:
        resp = requests.get(url, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        
        if not data.get("success"):
            return None
        
        raw = data["data"]
        return {
            "trader_name": raw.get("traderName"),
            "roi": float(raw.get("roi", 0)),
            "pnl": float(raw.get("pnl", 0)),
            "um_margin_balance": float(raw.get("umMarginBalance", 0)),
            "cm_margin_balance": float(raw.get("cmMarginBalance", 0)),
            "win_rate": float(raw.get("winRate", 0)),
            "max_drawdown": float(raw.get("mdd", 0)),
            "subscribers": int(raw.get("subscribers", 0)),
            "days_active": int(raw.get("daysActive", 0)),
            "net_transfer": float(raw.get("netTransfer", 0)),
            "last_update": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        }
    except Exception as e:
        print(f"❌ 获取基础信息失败 [{trader_id}]: {e}")
        return None


# ============================================================
# 调度器（随机化 + 并发控制）
# ============================================================

class MonitorScheduler:
    """监控调度器"""
    
    def __init__(self):
        self.scraper = None
        self.traders = []
        self.last_trade_counts = {}  # 记录上次交易数量
        self.last_profile_update = {}  # 记录上次基础信息更新时间
        self.semaphore = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)
    
    async def init(self):
        """初始化"""
        self.scraper = TraderScraper()
        await self.scraper.init()
        self.load_traders()
    
    def load_traders(self):
        """加载交易员列表"""
        self.traders = get_all_traders()
        print(f"📋 加载了 {len(self.traders)} 个交易员")
        
        # 初始化计数器
        for trader in self.traders:
            trader_id = trader["top_trader_id"]
            self.last_trade_counts[trader_id] = get_last_trade_count(trader_id)
            self.last_profile_update[trader_id] = datetime.now() - timedelta(hours=2)  # 强制首次更新
    
    async def monitor_trader(self, trader):
        """监控单个交易员"""
        trader_id = trader["top_trader_id"]
        trader_name = trader["trader_name"] or "未知"
        
        async with self.semaphore:
            # 随机延迟（避免并发）
            jitter = random.uniform(REQUEST_JITTER_MIN, REQUEST_JITTER_MAX)
            await asyncio.sleep(jitter)
            
            print(f"🔍 [{trader_name}] 开始抓取...")
            
            # 检查是否是新添加的交易员（首次监控）
            is_new_trader = self.last_trade_counts.get(trader_id, 0) == 0
            
            # 1. 抓取交易记录
            trades = await self.scraper.fetch_trades(trader_id)
            
            if trades:
                new_count = insert_trades(trader_id, trades)
                current_total = get_last_trade_count(trader_id)
                
                if new_count > 0:
                    print(f"   📝 新增交易记录: {new_count} 条（总计 {current_total} 条）")
                    
                    # 2. 检测到新交易 → 更新持仓
                    await asyncio.sleep(POSITION_CHECK_DELAY)
                    positions = await self.scraper.fetch_positions(trader_id)
                    update_positions(trader_id, positions)
                    print(f"   📊 更新持仓: {len(positions)} 个")
                    
                    # 更新计数器
                    self.last_trade_counts[trader_id] = current_total
                elif is_new_trader:
                    # 新交易员首次抓取，即使数据库已有记录也要抓持仓
                    print(f"   📝 首次监控，发现历史记录 {len(trades)} 条")
                    positions = await self.scraper.fetch_positions(trader_id)
                    update_positions(trader_id, positions)
                    print(f"   📊 初始持仓: {len(positions)} 个")
                    self.last_trade_counts[trader_id] = current_total
                else:
                    print(f"   ✓ 无新交易（已有 {current_total} 条记录）")
            else:
                # 如果是新交易员且无交易记录，仍然抓取持仓
                if is_new_trader:
                    print(f"   ⚠️  未抓取到交易记录（新交易员）")
                    positions = await self.scraper.fetch_positions(trader_id)
                    update_positions(trader_id, positions)
                    print(f"   📊 初始持仓: {len(positions)} 个")
                else:
                    print(f"   ⚠️  未抓取到交易记录")
            
            # 3. 定期更新基础信息（1小时）
            last_update = self.last_profile_update.get(trader_id)
            if (datetime.now() - last_update).total_seconds() > PROFILE_UPDATE_INTERVAL:
                profile = fetch_profile_api(trader_id)
                if profile:
                    update_trader_profile(trader_id, profile)
                    self.last_profile_update[trader_id] = datetime.now()
                    print(f"   👤 更新基础信息")
    
    async def run_cycle(self):
        """执行一轮监控"""
        print(f"\n{'='*60}")
        print(f"🚀 开始新一轮监控 - {datetime.now().strftime('%H:%M:%S')}")
        print(f"{'='*60}")
        
        # 打乱顺序（随机化）
        shuffled = self.traders.copy()
        random.shuffle(shuffled)
        
        tasks = [self.monitor_trader(trader) for trader in shuffled]
        await asyncio.gather(*tasks, return_exceptions=True)
        
        print(f"\n✅ 本轮监控完成\n")
    
    async def start(self):
        """启动监控循环"""
        print("\n" + "="*60)
        print("  🎯 Smart Money 后台监控服务")
        print("="*60)
        print(f"  更新频率: 交易记录 {TRADE_UPDATE_INTERVAL}s / 基础信息 {PROFILE_UPDATE_INTERVAL//60}min")
        print(f"  并发控制: 最多 {MAX_CONCURRENT_REQUESTS} 个同时请求")
        print(f"  随机延迟: {REQUEST_JITTER_MIN}-{REQUEST_JITTER_MAX} 秒")
        print("="*60 + "\n")
        
        while True:
            try:
                self.load_traders()  # 动态加载（支持新增交易员）
                await self.run_cycle()
                
                # 等待下次循环
                print(f"⏸️  等待 {TRADE_UPDATE_INTERVAL} 秒后开始下次监控...\n")
                await asyncio.sleep(TRADE_UPDATE_INTERVAL)
                
            except KeyboardInterrupt:
                print("\n\n⛔ 用户中断，正在退出...")
                break
            except Exception as e:
                print(f"\n❌ 监控出错: {e}")
                await asyncio.sleep(60)  # 出错后等待1分钟
        
        await self.scraper.close()


# ============================================================
# 主入口
# ============================================================

async def main():
    scheduler = MonitorScheduler()
    await scheduler.init()
    await scheduler.start()


if __name__ == "__main__":
    asyncio.run(main())