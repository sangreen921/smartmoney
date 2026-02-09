# login.py — 保存 Binance 登录 session
import os
from playwright.sync_api import sync_playwright

# ---- 路径统一：和 test2.py 用同一个基准目录 ----
BASE_DIR = os.path.dirname(os.path.abspath(__file__))          # 本脚本所在目录
USER_DATA_DIR = os.path.join(BASE_DIR, "binance_user_data")    # session 存储路径


def save_session():
    with sync_playwright() as p:
        context = p.chromium.launch_persistent_context(
            user_data_dir=USER_DATA_DIR,
            headless=False,
            args=["--disable-blink-features=AutomationControlled"]
        )
        page = context.new_page()
        page.goto("https://www.binance.com/en/login")

        print("=" * 50)
        print(">>> 请在浏览器中完成登录")
        print(">>> 登录成功后，在此控制台按【回车键】保存并退出")
        print(f">>> Session 将保存到: {USER_DATA_DIR}")
        print("=" * 50)
        input()

        context.close()
        print("✅ Session 已保存，浏览器已关闭。")


if __name__ == "__main__":
    save_session()
