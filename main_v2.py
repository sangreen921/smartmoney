# main_v2.py — 优化版主程序（支持持续监控）
#
# 新特性：
#   1. 双表设计 - 快速查询当前持仓 + 保留完整历史
#   2. 智能快照 - 只在持仓变化时保存历史（节省存储）
#   3. 时间控制 - 避免过于频繁的快照
#   4. 自动清理 - 定期删除旧数据
#   5. 监控模式 - 支持持续运行（配合 cron/systemd）

import os
import asyncio
import requests
from datetime import datetime
from urllib.parse import urlparse, parse_qs, urlencode, urlunparse
from playwright.async_api import async_playwright

# 导入优化版数据库模块
from database_v2 import (
    init_database,
    upsert_trader,
    insert_positions,
    insert_trade_records,
    cleanup_old_history,
    get_database_stats,
    get_current_positions
)


# ============================================================
# 配置
# ============================================================
TOP_TRADER_ID = "4567039936116284160"
PROFILE_URL   = f"https://www.binance.com/en-JP/smart-money/profile/{TOP_TRADER_ID}"
PROFILE_API   = f"https://www.binance.com/bapi/asset/v1/friendly/future/smart-money/profile?topTraderId={TOP_TRADER_ID}"

BASE_DIR      = os.path.dirname(os.path.abspath(__file__))
USER_DATA_DIR = os.path.join(BASE_DIR, "binance_user_data")

MAX_MORE_CLICKS = 50

# 监控模式配置
MONITOR_MODE = False  # 设为 True 则持续运行
MONITOR_INTERVAL_SECONDS = 300  # 每 5 分钟采集一次


# ============================================================
# Step 2: 抓取交易员基础信息（公开 API，无需登录）
# ============================================================

def fetch_trader_profile():
    """请求 Binance 公开 API 获取交易员基础信息"""
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Accept": "application/json"
    }

    print("🌐 正在请求交易员基础信息...")
    try:
        resp = requests.get(PROFILE_API, headers=headers, timeout=10)
        resp.raise_for_status()
        data = resp.json()

        if not data.get("success"):
            raise Exception("接口返回失败")

        raw = data["data"]

        return {
            "top_trader_id": raw.get("topTraderId"),
            "trader_name": raw.get("traderName"),
            "account_name": raw.get("accountName"),
            "avatar_url": raw.get("avatarUrl"),
            "introduction": raw.get("introduction"),
            "roi": float(raw.get("roi", 0)),
            "pnl": float(raw.get("pnl", 0)),
            "um_margin_balance": float(raw.get("umMarginBalance", 0)),
            "cm_margin_balance": float(raw.get("cmMarginBalance", 0)),
            "days_active": int(raw.get("daysActive", 0)),
            "max_drawdown": float(raw.get("mdd", 0)),
            "win_rate": float(raw.get("winRate", 0)),
            "net_transfer": float(raw.get("netTransfer", 0)),
            "subscribers": int(raw.get("subscribers", 0)),
            "sharing_position": 1 if raw.get("sharingPosition") else 0,
            "sharing_history": 1 if raw.get("sharingPositionHistory") else 0,
            "sharing_latest_record": 1 if raw.get("sharingLatestRecord") else 0,
            "is_ai": 1 if raw.get("isAi") else 0,
            "last_update": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        }

    except requests.RequestException as e:
        print(f"❌ 请求失败: {e}")
        return None
    except Exception as e:
        print(f"❌ 数据处理失败: {e}")
        return None


# ============================================================
# Step 3: Playwright 抓取持仓 + 交易记录
# ============================================================

positions              = []
orders                 = []
position_api_url       = None
position_req_headers   = None


def get_page_param(url: str) -> str | None:
    qs = parse_qs(urlparse(url).query)
    vals = qs.get("page")
    return vals[0] if vals else None


def build_page_url(base_url: str, page: int) -> str:
    parsed    = urlparse(base_url)
    qs        = parse_qs(parsed.query)
    qs["page"] = [str(page)]
    new_query = urlencode(qs, doseq=True)
    return urlunparse(parsed._replace(query=new_query))


async def handle_response(response):
    global position_api_url, position_req_headers
    url = response.url

    try:
        if "query-positions" in url and get_page_param(url) == "1":
            data = await response.json()
            if data.get("success") and data.get("data"):
                positions.extend(data["data"])
                position_api_url = url
                position_req_headers = await response.request.headers()
                print(f"📡 首次持仓抓取成功: {len(positions)} 条")

        elif "query-order-history" in url:
            data = await response.json()
            if data.get("success") and data.get("data"):
                orders.extend(data["data"])

    except Exception as e:
        pass


async def fetch_all_position_pages(page):
    if not position_api_url or not position_req_headers:
        print("❌ 没拿到持仓接口，无法翻页")
        return

    SKIP_HEADERS = {"host", "connection", "content-length", "transfer-encoding"}
    clean_headers = {
        k: v for k, v in position_req_headers.items()
        if k.lower() not in SKIP_HEADERS
    }

    page_num = 2
    while True:
        url = build_page_url(position_api_url, page_num)

        data = await page.evaluate(
            """async (args) => {
                try {
                    const resp = await fetch(args.url, {
                        method: 'GET',
                        credentials: 'include',
                        headers: args.headers
                    });
                    return await resp.json();
                } catch (e) {
                    return { success: false, error: e.message };
                }
            }""",
            {"url": url, "headers": clean_headers}
        )

        if not data.get("success") or not data.get("data"):
            break

        positions.extend(data["data"])
        page_num += 1


async def scrape_positions_and_trades():
    """使用 Playwright 抓取持仓 + 交易记录"""
    global positions, orders
    
    # 重置全局变量
    positions = []
    orders = []
    
    async with async_playwright() as p:

        context = await p.chromium.launch_persistent_context(
            user_data_dir=USER_DATA_DIR,
            headless=False,
            args=["--disable-blink-features=AutomationControlled"]
        )

        page = await context.new_page()
        page.on("response", handle_response)

        try:
            await page.goto(PROFILE_URL, timeout=60000)
        except Exception as e:
            print(f"❌ 页面加载失败: {e}")
            await context.close()
            return

        # 等待持仓第一页
        for _ in range(20):
            await page.wait_for_timeout(1000)
            if position_api_url and position_req_headers:
                break

        # 持仓翻页
        await fetch_all_position_pages(page)

        # 切换到交易记录 tab
        try:
            await page.get_by_role("tab", name="Latest Records").click()
            await page.wait_for_timeout(5000)
        except:
            pass

        # 循环点击 More
        click_count = 0
        while click_count < MAX_MORE_CLICKS:
            more_btn = page.locator("button:has-text('More')")
            if await more_btn.count() == 0:
                break
            await more_btn.first.click()
            click_count += 1
            await page.wait_for_timeout(3000)

        await context.close()


# ============================================================
# 主流程
# ============================================================

async def run_once():
    """执行一次完整采集"""
    print("\n" + "=" * 60)
    print(f"  数据采集开始 - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 60)

    # Step 1: 抓取交易员基础信息
    trader = fetch_trader_profile()
    if trader:
        upsert_trader(trader)
        print(f"✅ 交易员信息已更新: {trader.get('trader_name')}")

    # Step 2: 抓取持仓 + 交易记录
    if not os.path.exists(USER_DATA_DIR):
        print("❌ 未找到登录态！请先运行 login2.py")
        return

    await scrape_positions_and_trades()

    # Step 3: 批量入库
    if positions:
        current_updated, history_inserted, snapshot_saved = insert_positions(TOP_TRADER_ID, positions)
    
    if orders:
        insert_trade_records(TOP_TRADER_ID, orders)

    # Step 4: 清理旧数据
    cleanup_old_history()


async def main():
    """主入口"""
    init_database()
    
    if MONITOR_MODE:
        print("🔄 进入监控模式（持续运行）")
        print(f"   采集间隔: {MONITOR_INTERVAL_SECONDS} 秒\n")
        
        while True:
            try:
                await run_once()
                get_database_stats()
                
                print(f"\n⏸️  等待 {MONITOR_INTERVAL_SECONDS} 秒后下次采集...")
                await asyncio.sleep(MONITOR_INTERVAL_SECONDS)
                
            except KeyboardInterrupt:
                print("\n\n⛔ 用户中断，退出监控")
                break
            except Exception as e:
                print(f"\n❌ 采集出错: {e}")
                print(f"   等待 60 秒后重试...")
                await asyncio.sleep(60)
    else:
        # 单次运行
        await run_once()
        get_database_stats()
        
        # 展示当前持仓
        print("\n" + "=" * 60)
        print("📊 当前持仓快照（从 positions_current 表）")
        print("=" * 60)
        current_pos = get_current_positions(TOP_TRADER_ID)
        if current_pos:
            for p in current_pos:
                print(f"  {p['symbol']:10} {p['side']:6} {p['leverage']:2}x  "
                      f"入场 {p['entry_price']:10.2f}  持仓 {p['position_amount']:8.4f}  "
                      f"盈亏 {p['unrealized_pnl']:8.2f} ({p['roe']:5.2f}%)")
        else:
            print("  (无持仓)")
        print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
