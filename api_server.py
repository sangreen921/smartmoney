# api_server.py — Flask API 服务器
#
# 提供 RESTful API 供前端调用
# 端口：5000

from flask import Flask, jsonify, request
from flask_cors import CORS
import sqlite3
import requests
from datetime import datetime
import asyncio
from playwright.async_api import async_playwright
import os


app = Flask(__name__)
CORS(app)  # 允许跨域请求

DB_NAME = "smartmoney_v2.db"
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
USER_DATA_DIR = os.path.join(BASE_DIR, "binance_user_data")


# ============================================================
# 数据库辅助函数
# ============================================================

def get_db():
    """获取数据库连接"""
    conn = sqlite3.connect(DB_NAME)
    conn.row_factory = sqlite3.Row  # 返回字典格式
    return conn


# ============================================================
# API: 交易员列表
# ============================================================

@app.route('/api/traders', methods=['GET'])
def get_traders():
    """
    获取所有交易员列表
    返回: [{ top_trader_id, trader_name, roi, pnl, win_rate, ... }]
    """
    conn = get_db()
    cur = conn.cursor()
    
    traders = cur.execute("""
    SELECT 
        top_trader_id,
        trader_name,
        account_name,
        avatar_url,
        roi,
        pnl,
        um_margin_balance,
        win_rate,
        subscribers,
        days_active,
        last_update
    FROM traders
    ORDER BY last_update DESC
    """).fetchall()
    
    conn.close()
    
    return jsonify({
        'success': True,
        'data': [dict(row) for row in traders]
    })


# ============================================================
# API: 添加交易员
# ============================================================

@app.route('/api/traders', methods=['POST'])
def add_trader():
    """
    添加新交易员到监控
    请求体: { "trader_id": "4567039936116284160" }
    
    流程：
    1. 检查是否已存在
    2. 抓取基础信息（HTTP API）
    3. 立即抓取初始持仓和交易记录（后台异步）
    """
    data = request.get_json()
    trader_id = data.get('trader_id')
    
    if not trader_id:
        return jsonify({'success': False, 'error': '缺少 trader_id'}), 400
    
    # 检查是否已存在
    conn = get_db()
    existing = conn.execute(
        "SELECT top_trader_id FROM traders WHERE top_trader_id = ?",
        (trader_id,)
    ).fetchone()
    
    if existing:
        conn.close()
        return jsonify({'success': False, 'error': '该交易员已在监控列表中'}), 400
    
    # 抓取基础信息
    try:
        profile_api = f"https://www.binance.com/bapi/asset/v1/friendly/future/smart-money/profile?topTraderId={trader_id}"
        resp = requests.get(profile_api, timeout=10)
        resp.raise_for_status()
        result = resp.json()
        
        if not result.get('success'):
            conn.close()
            return jsonify({'success': False, 'error': 'Binance API 返回失败'}), 500
        
        raw = result['data']
        
        # 插入数据库
        conn.execute("""
        INSERT INTO traders (
            top_trader_id, trader_name, account_name, avatar_url, introduction,
            roi, pnl, um_margin_balance, cm_margin_balance,
            days_active, max_drawdown, win_rate, net_transfer,
            subscribers, sharing_position, sharing_history,
            sharing_latest_record, is_ai, last_update
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            raw.get("topTraderId"),
            raw.get("traderName"),
            raw.get("accountName"),
            raw.get("avatarUrl"),
            raw.get("introduction"),
            float(raw.get("roi", 0)),
            float(raw.get("pnl", 0)),
            float(raw.get("umMarginBalance", 0)),
            float(raw.get("cmMarginBalance", 0)),
            int(raw.get("daysActive", 0)),
            float(raw.get("mdd", 0)),
            float(raw.get("winRate", 0)),
            float(raw.get("netTransfer", 0)),
            int(raw.get("subscribers", 0)),
            1 if raw.get("sharingPosition") else 0,
            1 if raw.get("sharingPositionHistory") else 0,
            1 if raw.get("sharingLatestRecord") else 0,
            1 if raw.get("isAi") else 0,
            datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        ))
        
        conn.commit()
        conn.close()
        
        # 启动后台任务立即抓取初始数据
        import threading
        def fetch_initial_data():
            import asyncio
            asyncio.run(fetch_initial_data_async(trader_id))
        
        thread = threading.Thread(target=fetch_initial_data, daemon=True)
        thread.start()
        
        return jsonify({
            'success': True,
            'message': f'成功添加交易员: {raw.get("traderName")}。正在后台抓取初始数据，请稍候刷新...'
        })
        
    except requests.RequestException as e:
        conn.close()
        return jsonify({'success': False, 'error': f'请求失败: {str(e)}'}), 500
    except Exception as e:
        conn.close()
        return jsonify({'success': False, 'error': f'处理失败: {str(e)}'}), 500


async def fetch_initial_data_async(trader_id):
    """后台异步抓取新交易员的初始数据"""
    try:
        from playwright.async_api import async_playwright
        
        print(f"🔄 开始抓取新交易员初始数据: {trader_id}")
        
        playwright = await async_playwright().start()
        context = await playwright.chromium.launch_persistent_context(
            user_data_dir=USER_DATA_DIR,
            headless=True,
            args=["--disable-blink-features=AutomationControlled"]
        )
        page = await context.new_page()
        
        url = f"https://www.binance.com/en-JP/smart-money/profile/{trader_id}"
        
        # 抓取持仓
        positions = []
        position_api_url = None
        
        async def handle_position_response(response):
            nonlocal position_api_url
            if "query-positions" in response.url:
                try:
                    data = await response.json()
                    if data.get("success") and data.get("data"):
                        positions.extend(data["data"])
                        if not position_api_url:
                            position_api_url = response.url
                except:
                    pass
        
        page.on("response", handle_position_response)
        
        await page.goto(url, timeout=60000, wait_until="domcontentloaded")
        await page.wait_for_timeout(5000)
        
        page.remove_listener("response", handle_position_response)
        
        # 更新持仓到数据库
        if positions:
            from database_v2 import update_positions
            conn = sqlite3.connect(DB_NAME)
            snapshot_time = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
            
            for pos in positions:
                conn.execute("""
                INSERT INTO positions_current (
                    top_trader_id, symbol, side, leverage, entry_price,
                    mark_price, position_amount, position_value, unrealized_pnl, roe, last_update
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    trader_id,
                    pos.get("symbol"),
                    pos.get("positionSide"),
                    pos.get("leverage"),
                    float(pos.get("entryPrice", 0)),
                    float(pos.get("markPrice", 0)),
                    float(pos.get("positionAmount", 0)),
                    float(pos.get("positionValue", 0)),
                    float(pos.get("unrealizedProfit", 0)),
                    float(pos.get("roe", 0)),
                    snapshot_time
                ))
            
            conn.commit()
            conn.close()
            print(f"   ✅ 初始持仓抓取完成: {len(positions)} 个")
        
        # 抓取交易记录
        trades = []
        
        async def handle_trade_response(response):
            if "query-order-history" in response.url:
                try:
                    data = await response.json()
                    if data.get("success") and data.get("data"):
                        trades.extend(data["data"])
                except:
                    pass
        
        page.on("response", handle_trade_response)
        
        try:
            await page.click('text="Latest Records"', timeout=5000)
            await page.wait_for_timeout(3000)
        except:
            pass
        
        page.remove_listener("response", handle_trade_response)
        
        # 更新交易记录到数据库
        if trades:
            conn = sqlite3.connect(DB_NAME)
            inserted = 0
            
            for trade in trades:
                timestamp = trade.get("updatetime")
                trade_time = datetime.utcfromtimestamp(timestamp / 1000).strftime("%Y-%m-%d %H:%M:%S") if timestamp else None
                
                try:
                    conn.execute("""
                    INSERT INTO trade_records (
                        top_trader_id, symbol, side, price, amount, timestamp, trade_time
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """, (
                        trader_id,
                        trade.get("symbol"),
                        trade.get("side"),
                        float(trade.get("price", 0)),
                        float(trade.get("amount", 0)),
                        timestamp,
                        trade_time
                    ))
                    inserted += 1
                except sqlite3.IntegrityError:
                    pass
            
            conn.commit()
            conn.close()
            print(f"   ✅ 初始交易记录抓取完成: {inserted} 条")
        
        await context.close()
        await playwright.stop()
        
    except Exception as e:
        print(f"   ❌ 初始数据抓取失败: {e}")


# ============================================================
# API: 交易员详情
# ============================================================

@app.route('/api/traders/<trader_id>', methods=['GET'])
def get_trader_detail(trader_id):
    """
    获取交易员详细信息
    返回: { top_trader_id, trader_name, roi, pnl, ... }
    """
    conn = get_db()
    trader = conn.execute(
        "SELECT * FROM traders WHERE top_trader_id = ?",
        (trader_id,)
    ).fetchone()
    conn.close()
    
    if not trader:
        return jsonify({'success': False, 'error': '交易员不存在'}), 404
    
    return jsonify({
        'success': True,
        'data': dict(trader)
    })


# ============================================================
# API: 当前持仓
# ============================================================

@app.route('/api/positions/<trader_id>', methods=['GET'])
def get_current_positions(trader_id):
    """
    获取交易员当前持仓
    返回: [{ symbol, side, leverage, entry_price, position_amount, ... }]
    """
    conn = get_db()
    positions = conn.execute("""
    SELECT 
        symbol,
        side,
        leverage,
        entry_price,
        mark_price,
        position_amount,
        position_value,
        unrealized_pnl,
        roe,
        last_update
    FROM positions_current
    WHERE top_trader_id = ?
    ORDER BY position_value DESC
    """, (trader_id,)).fetchall()
    
    conn.close()
    
    return jsonify({
        'success': True,
        'data': [dict(row) for row in positions]
    })


# ============================================================
# API: 持仓历史（用于图表）
# ============================================================

@app.route('/api/history/<trader_id>', methods=['GET'])
def get_position_history(trader_id):
    """
    获取持仓历史快照（用于趋势图）
    查询参数: symbol (可选，筛选特定币种)
    返回: [{ snapshot_time, symbol, position_value, unrealized_pnl, ... }]
    """
    symbol = request.args.get('symbol')
    
    conn = get_db()
    
    if symbol:
        # 特定币种的历史
        rows = conn.execute("""
        SELECT 
            snapshot_time,
            symbol,
            side,
            position_amount,
            position_value,
            unrealized_pnl,
            roe
        FROM positions_history
        WHERE top_trader_id = ? AND symbol = ?
        ORDER BY snapshot_time ASC
        """, (trader_id, symbol)).fetchall()
    else:
        # 总持仓市值趋势
        rows = conn.execute("""
        SELECT 
            snapshot_time,
            SUM(position_value) as total_value,
            SUM(unrealized_pnl) as total_pnl
        FROM positions_history
        WHERE top_trader_id = ?
        GROUP BY snapshot_time
        ORDER BY snapshot_time ASC
        """, (trader_id,)).fetchall()
    
    conn.close()
    
    return jsonify({
        'success': True,
        'data': [dict(row) for row in rows]
    })


# ============================================================
# API: 交易记录
# ============================================================

@app.route('/api/trades/<trader_id>', methods=['GET'])
def get_trades(trader_id):
    """
    获取交易记录
    查询参数: limit (默认 100), offset (默认 0)
    返回: [{ symbol, side, price, amount, trade_time, ... }]
    """
    limit = request.args.get('limit', 100, type=int)
    offset = request.args.get('offset', 0, type=int)
    
    conn = get_db()
    trades = conn.execute("""
    SELECT 
        symbol,
        side,
        price,
        amount,
        trade_time
    FROM trade_records
    WHERE top_trader_id = ?
    ORDER BY timestamp DESC
    LIMIT ? OFFSET ?
    """, (trader_id, limit, offset)).fetchall()
    
    # 总数
    total = conn.execute(
        "SELECT COUNT(*) FROM trade_records WHERE top_trader_id = ?",
        (trader_id,)
    ).fetchone()[0]
    
    conn.close()
    
    return jsonify({
        'success': True,
        'data': [dict(row) for row in trades],
        'total': total
    })


# ============================================================
# API: 删除交易员
# ============================================================

@app.route('/api/traders/<trader_id>', methods=['DELETE'])
def delete_trader(trader_id):
    """删除交易员及其所有相关数据"""
    conn = get_db()
    
    # 删除交易员
    conn.execute("DELETE FROM traders WHERE top_trader_id = ?", (trader_id,))
    # 删除当前持仓
    conn.execute("DELETE FROM positions_current WHERE top_trader_id = ?", (trader_id,))
    # 删除历史持仓
    conn.execute("DELETE FROM positions_history WHERE top_trader_id = ?", (trader_id,))
    # 删除交易记录
    conn.execute("DELETE FROM trade_records WHERE top_trader_id = ?", (trader_id,))
    
    conn.commit()
    conn.close()
    
    return jsonify({
        'success': True,
        'message': '交易员已删除'
    })


# ============================================================
# API: 数据统计
# ============================================================

@app.route('/api/stats', methods=['GET'])
def get_stats():
    """获取全局统计数据"""
    conn = get_db()
    
    stats = {
        'total_traders': conn.execute("SELECT COUNT(*) FROM traders").fetchone()[0],
        'total_positions': conn.execute("SELECT COUNT(*) FROM positions_current").fetchone()[0],
        'total_history': conn.execute("SELECT COUNT(*) FROM positions_history").fetchone()[0],
        'total_trades': conn.execute("SELECT COUNT(*) FROM trade_records").fetchone()[0]
    }
    
    conn.close()
    
    return jsonify({
        'success': True,
        'data': stats
    })


# ============================================================
# 启动服务器
# ============================================================

if __name__ == '__main__':
    print("=" * 60)
    print("  🚀 Binance Smart Money API Server")
    print("=" * 60)
    print("  地址: http://localhost:5000")
    print("  前端: 请在浏览器打开 index.html")
    print("=" * 60)
    
    app.run(host='0.0.0.0', port=5000, debug=True)
