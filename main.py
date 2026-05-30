import asyncio
import datetime
import random
import re
import traceback
from typing import Any, Dict, List, Optional

import aiohttp
from aiohttp import ClientTimeout
from bs4 import BeautifulSoup

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, filter, MessageChain
from astrbot.api.star import Context, Star, register

from apscheduler.schedulers.asyncio import AsyncIOScheduler

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    " (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
NEWS_URL = "https://60s-api.viki.moe/v2/60s"
BANGUMI_URL = "https://bgm.tv/calendar"
XIAOHUA_URL = "https://www.52xiaohua.com/"

SECTION_IDS = ["jokes", "news", "bangumi", "games"]
SECTION_LABELS = {1: "冷笑话", 2: "60秒新闻", 3: "今日番剧", 4: "游戏发售"}


def _sec_cfg(config: dict, section: str, key: str, default=None):
    """安全读取 section_xxx 嵌套配置。"""
    sec = config.get(f"section_{section}", None)
    if isinstance(sec, dict):
        return sec.get(key, default)
    return default


@register(
    "astrbot_plugin_scheduled_content",
    "Clala",
    "定时推送：四大板块分时独立发送，LLM 汇总为文字",
    "2.1.0",
)
class ScheduledContent(Star):
    def __init__(self, context: Context, config: dict):
        super().__init__(context)
        self.config = config

        self.target_groups: list = config.get("target_groups", [])
        self.http_proxy: str = config.get("http_proxy", "")
        self.rawg_key: str = config.get("rawg_key", "")
        self.game_days: int = config.get("game_days", 14)
        self.cache_ttl: int = config.get("cache_ttl_minutes", 10)
        self.max_concurrent: int = config.get("max_concurrent_requests", 5)
        self.summary_prompt: str = config.get(
            "summary_prompt",
            "你是群聊小助手。下面是从网站汇总的今日内容，请用自然随和的中文写一份简报，"
            "像朋友分享。控制在 400 字以内，分段清晰，适当用 emoji。",
        )

        self.semaphore = asyncio.Semaphore(self.max_concurrent)
        self._cache: Dict[str, str] = {}
        self._cache_ts: Dict[str, float] = {}

        self.scheduler = AsyncIOScheduler()
        self._setup_jobs()
        self.scheduler.start()
        logger.info("[ScheduledContent] 已启动")

    def _setup_jobs(self):
        for sec in SECTION_IDS:
            if not _sec_cfg(self.config, sec, "enabled", True):
                continue
            t = _sec_cfg(self.config, sec, "send_time", "08:00")
            try:
                h, m = map(int, t.split(":"))
            except Exception:
                h, m = 8, 0
            rnd = _sec_cfg(self.config, sec, "random_offset_max", 15)
            self.scheduler.add_job(
                self._make_broadcast(sec, rnd),
                "cron", hour=h, minute=m,
                id=f"sched_{sec}",
            )
            label = SECTION_LABELS.get({v: k for k, v in SECTION_LABELS.items()}.get(sec, ""), sec)
            logger.info(f"[ScheduledContent] {label}: 每日 {h:02d}:{m:02d} ±{rnd}min")

    def _make_broadcast(self, section: str, offset_max: int):
        async def _job():
            try:
                s = random.randint(0, max(0, offset_max) * 60)
                if s:
                    await asyncio.sleep(s)
                text = await self._fetch_and_summarize(section)
                if not text:
                    return
                await self._send_all(text)
            except Exception:
                logger.error(f"[ScheduledContent] 板块 {section} 异常:\n{traceback.format_exc()}")
        return _job

    # ── fetchers ─────────────────────────────────────────────────

    async def _fetch_jokes(self, session: aiohttp.ClientSession) -> str:
        headers = {"User-Agent": UA}
        parts: list[str] = []
        try:
            async with self.semaphore:
                async with session.get(
                    XIAOHUA_URL, headers=headers, timeout=ClientTimeout(total=20),
                ) as resp:
                    text = await resp.text(encoding="utf-8", errors="ignore")
            soup = BeautifulSoup(text, "lxml")
            posts = soup.select("li.post")[:5]
            for li in posts:
                a_tag = li.select_one(".postcon p a")
                if not a_tag:
                    continue
                title = a_tag.get("title", "") or a_tag.get_text(strip=True)
                # 内容就是 a 标签里的文字
                content = a_tag.get_text(strip=True)
                if title and content:
                    parts.append(f"【{title}】{content[:200]}")
                elif title:
                    parts.append(f"【{title}】")
        except Exception as e:
            logger.warning(f"[ScheduledContent] 笑话: {e}")
        return "\n".join(parts)

    async def _fetch_news(self, session: aiohttp.ClientSession) -> str:
        try:
            async with self.semaphore:
                async with session.get(NEWS_URL) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        items = data.get("data", {}).get("news", [])
                        return "\n".join(f"• {n}" for n in items[:15])
        except Exception as e:
            logger.warning(f"[ScheduledContent] 新闻: {e}")
        return ""

    async def _fetch_bangumi(self, session: aiohttp.ClientSession) -> str:
        headers = {"User-Agent": UA}
        wmap = {0: "Mon", 1: "Tue", 2: "Wed", 3: "Thu", 4: "Fri", 5: "Sat", 6: "Sun"}
        today_key = wmap[datetime.datetime.today().weekday()]
        parts: list[str] = []
        try:
            async with self.semaphore:
                async with session.get(
                    BANGUMI_URL, headers=headers, proxy=self.http_proxy or None,
                ) as resp:
                    text = await resp.text()
            soup = BeautifulSoup(text, "lxml")
            day = soup.find("dd", class_=today_key)
            if day:
                for item in day.find_all("li"):
                    link = item.find("a")
                    if link and link.get_text(strip=True):
                        parts.append(link.get_text(strip=True))
        except Exception as e:
            logger.warning(f"[ScheduledContent] Bangumi: {e}")
        return "、".join(parts[:15])

    async def _fetch_games(self, session: aiohttp.ClientSession) -> str:
        if not self.rawg_key:
            return ""
        today = datetime.date.today()
        future = today + datetime.timedelta(days=self.game_days)
        url = (
            f"https://api.rawg.io/api/games?key={self.rawg_key}"
            f"&dates={today},{future}&stores=1,3,6&ordering=released&page_size=9"
        )
        parts: list[str] = []
        try:
            async with self.semaphore:
                async with session.get(url, proxy=self.http_proxy or None) as resp:
                    if resp.status != 200:
                        return ""
                    data = await resp.json()
            for item in data.get("results", []):
                name = item.get("name", "")
                released = item.get("released", "") or ""
                plats = []
                for pw in item.get("parent_platforms", []):
                    pn = pw.get("platform", {}).get("name", "")
                    s = {"PC": "PC", "PlayStation": "PS", "Xbox": "Xbox",
                         "Nintendo": "NS", "Apple Macintosh": "Mac"}.get(pn, pn)
                    if s:
                        plats.append(s)
                plat = "/".join(plats) if plats else "多平台"
                genres = "/".join(g.get("name", "") for g in item.get("genres", [])[:3])
                parts.append(f"• {name}（{plat} {released}{' | '+genres if genres else ''}）")
        except Exception as e:
            logger.warning(f"[ScheduledContent] RAWG: {e}")
        return "\n".join(parts[:9])

    # ── summary ──────────────────────────────────────────────────

    async def _fetch_and_summarize(self, section: str) -> str:
        timeout = ClientTimeout(total=60)
        async with aiohttp.ClientSession(trust_env=False, timeout=timeout) as s:
            if section == "jokes":
                raw = await self._fetch_jokes(s)
                label = "😆 每日一笑"
            elif section == "news":
                raw = await self._fetch_news(s)
                label = "🌍 60秒新闻"
            elif section == "bangumi":
                raw = await self._fetch_bangumi(s)
                label = "📺 今日番剧"
            elif section == "games":
                raw = await self._fetch_games(s)
                label = "🎮 游戏发售"
            else:
                return ""

        if not raw:
            return f"({label}：未获取到数据，可能网站结构变了或网络不通，请查看日志)"

        prompt = (
            f"{self.summary_prompt}\n\n"
            f"=== 板块：{label} ===\n"
            f"日期：{datetime.datetime.now().strftime('%Y-%m-%d %A')}\n"
            f"原始数据：\n{raw}"
        )

        # LLM 润色
        try:
            gid = str(self.target_groups[0]) if self.target_groups else "unknown"
            pid = await self.context.get_current_chat_provider_id(gid)
            resp = await self.context.llm_generate(chat_provider_id=pid, prompt=prompt)
            text = resp.completion_text.strip()
            if text:
                return text
        except Exception as e:
            logger.warning(f"[ScheduledContent] LLM 润色失败: {e}")

        # 回退原始数据
        today_str = datetime.datetime.now().strftime('%Y-%m-%d %A')
        return f"{label} ({today_str})\n{raw}"

    # ── send ─────────────────────────────────────────────────────

    async def _send_all(self, text: str):
        for gid in self.target_groups:
            gid_s = str(gid)
            if not gid_s or "填你的" in gid_s:
                continue
            try:
                chain = MessageChain().message(text)
                await self.context.send_message(gid_s, chain)
                logger.info(f"[ScheduledContent] 已发送到 {gid_s}")
            except Exception as e:
                logger.error(f"[ScheduledContent] 发送 {gid_s} 失败: {e}")
            await asyncio.sleep(2)

    # ── commands ─────────────────────────────────────────────────

    @filter.command("看看日报1")
    async def cmd1(self, event: AstrMessageEvent):
        text = await self._fetch_and_summarize("jokes")
        yield event.plain_result(text or "获取失败")

    @filter.command("看看日报2")
    async def cmd2(self, event: AstrMessageEvent):
        text = await self._fetch_and_summarize("news")
        yield event.plain_result(text or "获取失败")

    @filter.command("看看日报3")
    async def cmd3(self, event: AstrMessageEvent):
        text = await self._fetch_and_summarize("bangumi")
        yield event.plain_result(text or "获取失败")

    @filter.command("看看日报4")
    async def cmd4(self, event: AstrMessageEvent):
        text = await self._fetch_and_summarize("games")
        yield event.plain_result(text or "获取失败")

    # ── lifecycle ────────────────────────────────────────────────

    async def terminate(self):
        logger.info("[ScheduledContent] 卸载...")
        if self.scheduler.running:
            self.scheduler.remove_all_jobs()
            self.scheduler.shutdown(wait=False)
        logger.info("[ScheduledContent] 已卸载")
