"""
트럼프 트루소셜 RSS 모니터링 봇 (5분 배치 전송 버전)
- 5분마다 RSS 수집
- 중복 제거
- 여러 포스트를 모아서 한 번에 요약
- 텔레그램 전송
"""

import asyncio
import feedparser
import json
import hashlib
import logging
import os
import re
import time
from datetime import datetime
from typing import Dict, List, Optional
import aiohttp
from bs4 import BeautifulSoup
from telegram import Bot
from telegram.error import TelegramError, RetryAfter, BadRequest
from apscheduler.schedulers.asyncio import AsyncIOScheduler
import pytz
import anthropic

# 환경 변수 로드
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    print("python-dotenv가 설치되지 않았습니다.")

# 로깅 설정
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

logger = logging.getLogger(__name__)


class ClaudeSummarizer:
    """Claude API를 이용한 요약 클라이언트"""
    
    def __init__(self, api_key: str):
        self.client = anthropic.AsyncAnthropic(api_key=api_key)
        self.model = "claude-haiku-4-5-20251001"
        self.requests_per_minute = 35
        self.request_timestamps = []
        self.cache = {}
        
    async def summarize_batch(self, posts: List[Dict]) -> str:
        """여러 포스트를 하나로 통합 요약"""
        if not posts:
            return ""
        
        try:
            await self.wait_for_rate_limit()
            
            # 포스트들을 하나의 텍스트로 결합
            combined_text = ""
            for i, post in enumerate(posts, 1):
                combined_text += f"\n\n[포스트 {i}]\n제목: {post['title']}\n내용: {post['summary'][:]}"
            
            prompt = f"""다음은 최근 5분 동안 트럼프가 트루소셜에 올린 {len(posts)}개의 포스트입니다.
            
            You are a summary engine for President Trump's social media. Your only task is to condense messages into a summary, faithfully conveying all key points without adding any opinions or interpretations.
이 모든 포스트의 내용을 종합하여 하나의 통합된 요약문으로 작성해주세요.
각 포스트를 따로 나열하지 말고, 전체 내용을 자연스럽게 통합하여 3-5문장으로 한국어로 요약해주세요:

{combined_text}

통합 요약:"""
            
            response = await self.client.messages.create(
                model=self.model,
                max_tokens=800,
                messages=[{"role": "user", "content": prompt}]
            )
            
            summary = response.content[0].text.strip()
            return summary
            
        except Exception as e:
            logger.error(f"배치 요약 실패: {e}")
            # 실패 시 포스트 제목만 간단히 요약
            fallback = f"트럼프가 {len(posts)}개의 포스트를 올렸습니다. "
            topics = [post['title'][:50] for post in posts[:3]]
            fallback += "주요 주제: " + ", ".join(topics)
            return fallback
    
    async def wait_for_rate_limit(self):
        """레이트 리미트 대기"""
        now = time.time()
        self.request_timestamps = [ts for ts in self.request_timestamps if now - ts < 60]
        
        if len(self.request_timestamps) >= self.requests_per_minute:
            await asyncio.sleep(60 - (now - self.request_timestamps[0]))
        
        self.request_timestamps.append(now)


class TruthSocialMonitor:
    """트루소셜 RSS 모니터"""
    
    def __init__(self, bot_token: str, channel_id: str):
        self.bot = Bot(token=bot_token)
        self.channel_id = channel_id
        self.scheduler = AsyncIOScheduler(timezone=pytz.timezone('Asia/Seoul'))
        self.state_file = 'truthsocial_state.json'
        self.sent_items = self.load_state()
        self.claude_client = None
        self.session = None
        
        # 트럼프 트루소셜 RSS 피드
        self.rss_url = 'https://trumpstruth.org/feed'
        
        # Claude API 클라이언트 초기화
        claude_api_key = os.getenv('ANTHROPIC_API_KEY')
        if claude_api_key:
            try:
                self.claude_client = ClaudeSummarizer(api_key=claude_api_key)
                logger.info("✅ Claude API 클라이언트 초기화 완료")
            except Exception as e:
                logger.error(f"❌ Claude 초기화 실패: {e}")
        else:
            logger.warning("⚠️ ANTHROPIC_API_KEY 환경변수가 설정되지 않았습니다.")
    
    def load_state(self) -> set:
        """이전에 전송된 항목들을 로드"""
        try:
            if os.path.exists(self.state_file):
                with open(self.state_file, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                    return set(data.get('sent_items', []))
        except Exception as e:
            logger.error(f"상태 파일 로드 실패: {e}")
        return set()
    
    def save_state(self):
        """현재 상태를 파일에 저장"""
        try:
            state_data = {
                'sent_items': list(self.sent_items),
                'last_update': datetime.now().isoformat()
            }
            with open(self.state_file, 'w', encoding='utf-8') as f:
                json.dump(state_data, f, ensure_ascii=False, indent=2)
        except Exception as e:
            logger.error(f"상태 파일 저장 실패: {e}")
    
    def generate_item_id(self, title: str, link: str, pub_date: str) -> str:
        """포스트의 고유 ID 생성"""
        return hashlib.md5(f"{title}{link}{pub_date}".encode('utf-8')).hexdigest()
    
    def is_new_item(self, item_id: str) -> bool:
        """새로운 포스트인지 확인"""
        if item_id not in self.sent_items:
            self.sent_items.add(item_id)
            return True
        return False
    
    async def init_session(self):
        """HTTP 세션 초기화"""
        if not self.session or self.session.closed:
            connector = aiohttp.TCPConnector(
                limit=10,
                limit_per_host=5,
                keepalive_timeout=30
            )
            timeout = aiohttp.ClientTimeout(total=30, connect=10)
            self.session = aiohttp.ClientSession(
                timeout=timeout,
                connector=connector,
                headers={'User-Agent': 'TruthSocialBot/1.0'}
            )
    
    async def close_session(self):
        """HTTP 세션 종료"""
        if self.session and not self.session.closed:
            await self.session.close()
            await asyncio.sleep(0.1)
            self.session = None
    
    def clean_html_content(self, html_text: str) -> str:
        """HTML 태그 제거"""
        if not html_text:
            return ""
        
        try:
            soup = BeautifulSoup(html_text, 'html.parser')
            for unwanted in soup(['script', 'style', 'noscript', 'meta', 'link']):
                unwanted.decompose()
            
            clean_text = soup.get_text(separator=' ', strip=True)
            clean_text = re.sub(r'\s+', ' ', clean_text)
            clean_text = re.sub(r'&[a-zA-Z0-9#]+;', ' ', clean_text)
            return clean_text.strip()
        except Exception as e:
            logger.warning(f"HTML 정리 실패: {e}")
            return re.sub(r'<[^>]+>', '', html_text)
    
    def escape_markdown_v2(self, text: str) -> str:
        """텔레그램 MarkdownV2용 특수문자 이스케이프"""
        if not text:
            return ""
        escape_chars = r'_*[]()~`>#+-=|{}.!'
        return re.sub(r'([%s])' % re.escape(escape_chars), r'\\\\\\1', text)
    
    def format_batch_message(self, posts: List[Dict], summary: str) -> str:
        """여러 포스트를 하나의 통합 요약 메시지로 포맷 (일반 텍스트)"""
        current_time = datetime.now(pytz.timezone('Asia/Seoul')).strftime('%Y-%m-%d %H:%M')
        
        message = f"""🇺🇸 트럼프 트루소셜 업데이트

📅 {current_time} KST
📊 새 포스트: {len(posts)}개

"""

        # 요약문 추가
        if summary:
            message += f"{summary}\n\n"
        else:
            message += f"트럼프가 최근 {len(posts)}개의 포스트를 올렸습니다.\n\n"
    
        # 트럼프 계정 링크
        message += f"🔗 트루소셜에서 확인하기\nhttps://truthsocial.com/@realDonaldTrump\n"
        message += "\n#Trump #TruthSocial #트럼프"
        
        return message
    
    async def send_telegram_message(self, message: str) -> bool:
        """텔레그램 채널에 메시지 전송"""
        max_retries = 3
        retry_delay = 5
        
        for attempt in range(max_retries):
            try:
                await self.bot.send_message(
                    chat_id=self.channel_id,
                    text=message,
                    disable_web_page_preview=False,
                    read_timeout=30,
                    write_timeout=30,
                    connect_timeout=10
                )
                logger.info(f"메시지 전송 성공 (시도 {attempt + 1})")
                return True
                
            except RetryAfter as e:
                await asyncio.sleep(e.retry_after)
                
            except TelegramError as e:
                logger.warning(f"텔레그램 전송 오류 (시도 {attempt + 1}): {e}")
                if "bot was blocked" in str(e).lower() or "chat not found" in str(e).lower():
                    logger.error(f"복구 불가능한 텔레그램 오류: {e}")
                    return False
                    
            except Exception as e:
                logger.error(f"예상치 못한 오류 (시도 {attempt + 1}): {e}")
            
            if attempt < max_retries - 1:
                logger.info(f"{retry_delay}초 후 재시도...")
                await asyncio.sleep(retry_delay)
        
        logger.error(f"{max_retries}번 시도 후 메시지 전송 실패")
        return False
    
    async def fetch_rss_feed(self) -> List[Dict]:
        """RSS 피드에서 새 포스트 수집"""
        new_entries = []
        
        try:
            await self.init_session()
            
            async with self.session.get(self.rss_url) as response:
                if response.status == 200:
                    content = await response.text()
                    feed = feedparser.parse(content)
                    
                    if feed.bozo:
                        logger.warning(f"RSS 피드 파싱 경고: {feed.bozo_exception}")
                    
                    logger.info(f"총 {len(feed.entries)}개 항목 발견")
                    
                    for entry in feed.entries[:20]:  # 최신 20개만 처리
                        try:
                            title = entry.get('title', 'No Title')
                            link = entry.get('link', '')
                            pub_date = entry.get('published', '')
                            raw_summary = entry.get('summary', entry.get('description', ''))
                            
                            # HTML 태그 제거
                            clean_summary = self.clean_html_content(raw_summary)
                            
                            # 고유 ID 생성
                            item_id = self.generate_item_id(title, link, pub_date)
                            
                            # 중복 체크
                            if not self.is_new_item(item_id):
                                logger.debug(f"중복 포스트 스킵: {title[:50]}...")
                                continue
                            
                            new_entry = {
                                'title': title,
                                'link': link,
                                'pub_date': pub_date,
                                'summary': clean_summary
                            }
                            
                            new_entries.append(new_entry)
                            logger.info(f"새 포스트 수집: {title[:50]}...")
                            
                        except Exception as e:
                            logger.error(f"항목 처리 오류: {e}")
                            continue
                    
                    logger.info(f"✅ {len(new_entries)}개 새 포스트 수집 완료")
                else:
                    logger.error(f"RSS 피드 가져오기 실패: HTTP {response.status}")
                    
        except Exception as e:
            logger.error(f"❌ RSS 피드 처리 오류: {e}")
        
        return new_entries
    
    async def check_new_posts(self):
        """새 포스트 확인 및 배치 전송"""
        logger.info("🔍 트루소셜 포스트 확인 중...")
        start_time = time.time()
        
        # RSS 피드에서 새 포스트 수집
        new_posts = await self.fetch_rss_feed()
        
        if not new_posts:
            logger.info("새 포스트가 없습니다.")
            return
        
        # 모든 포스트를 한 번에 요약
        batch_summary = ""
        if self.claude_client:
            try:
                batch_summary = await self.claude_client.summarize_batch(new_posts)
                logger.info("✅ 배치 요약 완료")
            except Exception as e:
                logger.error(f"배치 요약 실패: {e}")
        
        # 하나의 메시지로 포맷
        message = self.format_batch_message(new_posts, batch_summary)
        
        # 텔레그램으로 전송
        if await self.send_telegram_message(message):
            logger.info(f"✅ {len(new_posts)}개 포스트 배치 전송 완료")
        else:
            logger.error("❌ 배치 전송 실패")
        
        # 상태 저장
        self.save_state()
        
        elapsed_time = time.time() - start_time
        logger.info(f"✅ 수집 완료: {elapsed_time:.1f}초 소요")
    
    async def start_monitoring(self):
        """모니터링 시작"""
        logger.info("🚀 트럼프 트루소셜 모니터링 서비스 시작 (5분 배치 전송)")
        
        # Claude API 테스트
        if self.claude_client:
            logger.info("✅ Claude API 사용 가능")
        else:
            logger.warning("⚠️ Claude API 키가 없습니다. 요약 기능 비활성화.")
        
        # 스케줄러 설정 - 5분마다 실행
        self.scheduler.add_job(
            self.check_new_posts,
            'interval',
            minutes=5,
            id='truthsocial_check',
            max_instances=1
        )
        
        try:
            # 시작 시 한 번 실행
            await self.check_new_posts()
            
            # 스케줄러 시작
            self.scheduler.start()
            
            # 메인 루프
            while True:
                await asyncio.sleep(30)
                
        except KeyboardInterrupt:
            logger.info("🛑 사용자가 모니터링을 중지했습니다...")
        finally:
            logger.info("🔄 모니터링 종료 중...")
            if self.scheduler.running:
                self.scheduler.shutdown(wait=True)
            await self.close_session()


async def main():
    """메인 함수"""
    bot_token = os.getenv('TELEGRAM_BOT_TOKEN')
    channel_id = os.getenv('TELEGRAM_CHANNEL_ID')
    
    if not bot_token or not channel_id:
        print("환경 변수 설정이 필요합니다:")
        print("TELEGRAM_BOT_TOKEN=your_bot_token")
        print("TELEGRAM_CHANNEL_ID=your_channel_id")
        print("ANTHROPIC_API_KEY=your_claude_api_key (선택사항)")
        return
    
    monitor = TruthSocialMonitor(bot_token, channel_id)
    await monitor.start_monitoring()


if __name__ == "__main__":
    asyncio.run(main())
