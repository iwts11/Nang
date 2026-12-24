import asyncio
import logging
import os
import random
import re
import sqlite3
import tempfile
import time
from importlib.metadata import PackageNotFoundError, version as importlib_version
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands
import edge_tts
import emoji

# ==================== CẤU HÌNH ====================
TOKEN = os.getenv("DISCORD_TOKEN") or os.getenv("TOKEN")
if not TOKEN:
    raise RuntimeError("Thiếu biến môi trường DISCORD_TOKEN hoặc TOKEN")

# (Tùy chọn) đặt SYNC_GUILD_ID để slash command hiện ngay lập tức trong 1 server khi test.
# Nếu không đặt, bot sync global (có thể mất tới ~1 giờ để hiện).
SYNC_GUILD_ID = os.getenv("SYNC_GUILD_ID")

# Danh sách owner của bot. Có thể thêm bằng biến môi trường OWNER_ID,
# nhiều ID cách nhau bằng dấu phẩy. Ví dụ: OWNER_ID=123456789,987654321
OWNER_IDS = {1129693551584882771}
OWNER_IDS |= {
    int(x) for x in (os.getenv("OWNER_ID") or "").replace(" ", "").split(",") if x.isdigit()
}

TTS_VOICE = "vi-VN-HoaiMyNeural"
TTS_RATE = "-10%"
TTS_PITCH = "+20Hz"

discord.utils.setup_logging(level=logging.INFO)
logger = logging.getLogger("tts-bot")

# ==================== DATABASE ====================
DB_PATH = "bot_data.db"


def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        """
        CREATE TABLE IF NOT EXISTS voice_lock (
            guild_id INTEGER PRIMARY KEY,
            channel_id INTEGER,
            locked_at REAL
        )
        """
    )
    c.execute(
        """
        CREATE TABLE IF NOT EXISTS autoresponder (
            guild_id INTEGER,
            trigger TEXT,
            response TEXT,
            PRIMARY KEY (guild_id, trigger)
        )
        """
    )
    conn.commit()
    conn.close()


def get_locked_channel(guild_id: int) -> Optional[int]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT channel_id FROM voice_lock WHERE guild_id = ?", (guild_id,))
    row = c.fetchone()
    conn.close()
    return row[0] if row else None


def set_locked_channel(guild_id: int, channel_id: Optional[int]):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    if channel_id is None:
        c.execute("DELETE FROM voice_lock WHERE guild_id = ?", (guild_id,))
    else:
        c.execute(
            "INSERT OR REPLACE INTO voice_lock (guild_id, channel_id, locked_at) VALUES (?, ?, ?)",
            (guild_id, channel_id, time.time()),
        )
    conn.commit()
    conn.close()


def db_exec(sql: str, params: tuple = ()):
    """Chạy 1 câu SQL, trả về (các dòng kết quả, số dòng bị thay đổi)."""
    conn = sqlite3.connect(DB_PATH)
    try:
        with conn:
            cur = conn.execute(sql, params)
            return cur.fetchall(), cur.rowcount
    finally:
        conn.close()


# ==================== TTS QUEUE ====================
speech_queues: dict[int, asyncio.Queue] = {}
speech_locks: dict[int, asyncio.Lock] = {}
speech_tasks: dict[int, asyncio.Task] = {}
active_audio_files: dict[int, str] = {}


def get_speech_queue(guild_id: int) -> asyncio.Queue:
    if guild_id not in speech_queues:
        speech_queues[guild_id] = asyncio.Queue()
    return speech_queues[guild_id]


def get_speech_lock(guild_id: int) -> asyncio.Lock:
    if guild_id not in speech_locks:
        speech_locks[guild_id] = asyncio.Lock()
    return speech_locks[guild_id]


def clear_queue(guild_id: int):
    queue = speech_queues.get(guild_id)
    if not queue:
        return
    while not queue.empty():
        try:
            queue.get_nowait()
            queue.task_done()
        except asyncio.QueueEmpty:
            break


def ensure_worker(guild_id: int):
    """Đảm bảo mỗi guild chỉ có đúng 1 speech_worker đang chạy."""
    task = speech_tasks.get(guild_id)
    if task is None or task.done():
        speech_tasks[guild_id] = asyncio.create_task(speech_worker(guild_id))


def delete_audio_file(path: str):
    try:
        if path and os.path.exists(path):
            os.remove(path)
    except Exception as e:
        logger.warning("Không xóa được file %s: %s", path, e)


# ==================== TTS ====================
async def create_tts_file(text: str) -> str:
    fd, file_path = tempfile.mkstemp(prefix="discord_tts_", suffix=".mp3")
    os.close(fd)

    last_err: Optional[Exception] = None
    try:
        # edge-tts đôi khi trả "No audio was received" thoáng qua -> thử lại vài lần
        for attempt in range(1, 4):
            try:
                communicate = edge_tts.Communicate(
                    text=text,
                    voice=TTS_VOICE,
                    rate=TTS_RATE,
                    pitch=TTS_PITCH,
                )
                await communicate.save(file_path)

                size = os.path.getsize(file_path) if os.path.exists(file_path) else 0
                if size < 1000:
                    raise RuntimeError(f"TTS tạo file quá nhỏ ({size} bytes)")

                logger.info(
                    "TTS file created: %s (%s bytes, lần thử %d)", file_path, size, attempt
                )
                return file_path
            except Exception as e:
                last_err = e
                logger.warning(
                    "TTS lỗi lần %d/3 (%s: %s) | text=%r", attempt, type(e).__name__, e, text[:80]
                )
                await asyncio.sleep(0.5 * attempt)
        raise last_err  # type: ignore[misc]
    except Exception:
        delete_audio_file(file_path)
        raise


# ==================== TEXT CLEANING ====================
def clean_message(content: str) -> str:
    # Xóa mention
    content = re.sub(r"<@!?\d+>", "", content)
    content = re.sub(r"<@&\d+>", "", content)
    content = re.sub(r"<#\d+>", "", content)

    # Xóa URL
    content = re.sub(r"https?://\S+", "", content)

    # Xóa custom emoji
    content = re.sub(r"<a?:\w+:\d+>", "", content)

    # Xóa emoji thường
    content = emoji.replace_emoji(content, replace="")

    # Dọn khoảng trắng
    content = re.sub(r"\s+", " ", content).strip()
    return content


# ==================== SPEECH WORKER ====================
async def speech_worker(guild_id: int):
    queue = get_speech_queue(guild_id)
    lock = get_speech_lock(guild_id)

    while True:
        text = await queue.get()
        try:
            async with lock:
                guild = bot.get_guild(guild_id)
                if not guild:
                    continue

                voice_client = guild.voice_client
                if not voice_client or not voice_client.is_connected():
                    locked_ch_id = get_locked_channel(guild_id)
                    if not locked_ch_id:
                        continue
                    channel = guild.get_channel(locked_ch_id)
                    if not isinstance(channel, discord.VoiceChannel):
                        continue
                    try:
                        voice_client = await channel.connect()
                    except Exception as e:
                        logger.error("Không connect được voice: %s", e)
                        continue

                if not voice_client or not voice_client.is_connected():
                    continue

                # Tạo file TTS
                try:
                    file_path = await create_tts_file(text)
                except Exception as e:
                    logger.error("Không tạo được âm thanh TTS: %s", e)
                    continue

                logger.info(
                    "Playing TTS | guild=%s | size=%s bytes",
                    guild_id,
                    os.path.getsize(file_path),
                )

                active_audio_files[guild_id] = file_path

                def _after(err):
                    if err:
                        logger.error("Lỗi phát audio (after): %s", err)

                try:
                    source = discord.FFmpegOpusAudio(file_path)
                    voice_client.play(source, after=_after)
                    logger.info(
                        "play() gọi xong | connected=%s | channel=%s",
                        voice_client.is_connected(),
                        voice_client.channel,
                    )
                    while voice_client.is_playing():
                        await asyncio.sleep(0.1)
                except Exception as e:
                    logger.error("Lỗi khi play: %s", e)
                finally:
                    delete_audio_file(file_path)
                    active_audio_files.pop(guild_id, None)

        except Exception as e:
            logger.error("Lỗi speech_worker: %s", e)
        finally:
            queue.task_done()


# ==================== BOT ====================
intents = discord.Intents.default()
intents.message_content = True
intents.voice_states = True
intents.members = True  # cần bật thêm "Server Members Intent" trong Developer Portal


class OwnerOnlyTree(app_commands.CommandTree):
    """Chỉ owner của bot mới được dùng slash command."""

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id in OWNER_IDS or await self.client.is_owner(interaction.user):
            return True
        await interaction.response.send_message(
            "Chỉ chủ sở hữu bot mới được dùng lệnh này.", ephemeral=True
        )
        return False


class TTSBot(commands.Bot):
    def __init__(self):
        # Không dùng prefix command nữa, chỉ phản hồi khi bị mention.
        super().__init__(
            command_prefix=commands.when_mentioned,
            intents=intents,
            tree_cls=OwnerOnlyTree,
            owner_ids=OWNER_IDS,
        )

    async def setup_hook(self):
        init_db()

        if SYNC_GUILD_ID:
            guild = discord.Object(id=int(SYNC_GUILD_ID))
            self.tree.copy_global_to(guild=guild)
            synced = await self.tree.sync(guild=guild)
            logger.info("Đã sync %d slash command cho guild %s", len(synced), SYNC_GUILD_ID)
        else:
            synced = await self.tree.sync()
            logger.info("Đã sync %d slash command (global)", len(synced))


bot = TTSBot()


@bot.event
async def on_ready():
    logger.info("Bot đã sẵn sàng: %s", bot.user)
    versions = {}
    for pkg in ("discord.py", "edge-tts", "davey", "PyNaCl"):
        try:
            versions[pkg] = importlib_version(pkg)
        except PackageNotFoundError:
            versions[pkg] = "KHÔNG CÓ"
    logger.info("Phiên bản: %s", versions)
    for guild in bot.guilds:
        ensure_worker(guild.id)


@bot.event
async def on_guild_join(guild: discord.Guild):
    ensure_worker(guild.id)


@bot.event
async def on_message(message: discord.Message):
    if message.author.bot or not message.guild:
        return

    # Autoresponder: tin nhắn trùng khớp từ khóa thì trả lời
    rows, _ = db_exec(
        "SELECT response FROM autoresponder WHERE guild_id = ? AND trigger = ?",
        (message.guild.id, message.content.strip().casefold()),
    )
    if rows:
        try:
            await message.channel.send(
                rows[0][0], allowed_mentions=discord.AllowedMentions.none()
            )
        except discord.HTTPException as e:
            logger.error("Autoresponder lỗi: %s", e)

    content = clean_message(message.content)
    if not content:
        return

    # Chỉ đọc khi bot đang ở trong voice channel
    vc = message.guild.voice_client
    if not vc or not vc.is_connected():
        return

    # Kiểm tra channel lock
    locked_id = get_locked_channel(message.guild.id)
    if locked_id and message.channel.id != locked_id:
        return

    ensure_worker(message.guild.id)
    await get_speech_queue(message.guild.id).put(content)


# ==================== SLASH COMMANDS ====================
@bot.tree.command(name="join", description="Bot vào voice channel của bạn và khóa vào đó")
@app_commands.guild_only()
async def join(interaction: discord.Interaction):
    user = interaction.user
    if not isinstance(user, discord.Member) or not user.voice or not user.voice.channel:
        await interaction.response.send_message(
            "Bạn phải ở trong voice channel.", ephemeral=True
        )
        return

    channel = user.voice.channel
    guild = interaction.guild
    vc = guild.voice_client

    if vc and vc.is_connected() and vc.channel == channel:
        await interaction.response.send_message(
            "Đã ở trong channel này rồi.", ephemeral=True
        )
        return

    # Kết nối voice có thể mất vài giây -> defer để tránh timeout 3s
    await interaction.response.defer()

    try:
        if vc and vc.is_connected():
            await vc.move_to(channel)
        else:
            await channel.connect()
    except Exception as e:
        logger.error("Join lỗi: %s", e)
        await interaction.followup.send(f"Không thể vào voice channel: {e}", ephemeral=True)
        return

    set_locked_channel(guild.id, channel.id)
    ensure_worker(guild.id)
    await interaction.followup.send(f"Đã join và khóa vào {channel.name}")


@bot.tree.command(name="leave", description="Bot rời voice channel và mở khóa")
@app_commands.guild_only()
async def leave(interaction: discord.Interaction):
    guild = interaction.guild
    vc = guild.voice_client

    clear_queue(guild.id)
    if vc:
        await vc.disconnect()
    set_locked_channel(guild.id, None)
    await interaction.response.send_message("Đã rời và mở khóa.")


@bot.tree.command(name="lock", description="Khóa bot vào voice channel hiện tại")
@app_commands.guild_only()
async def lock(interaction: discord.Interaction):
    vc = interaction.guild.voice_client
    if not vc or not vc.is_connected():
        await interaction.response.send_message("Bot chưa ở trong voice.", ephemeral=True)
        return

    set_locked_channel(interaction.guild.id, vc.channel.id)
    await interaction.response.send_message(f"Đã khóa vào {vc.channel.name}")


@bot.tree.command(name="unlock", description="Mở khóa channel")
@app_commands.guild_only()
async def unlock(interaction: discord.Interaction):
    set_locked_channel(interaction.guild.id, None)
    await interaction.response.send_message("Đã mở khóa.")


@bot.tree.command(name="testtts", description="Gửi file TTS lên chat để kiểm tra có tiếng không")
@app_commands.guild_only()
async def testtts(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    try:
        path = await create_tts_file("Xin chào, đây là bài kiểm tra giọng nói")
    except Exception as e:
        await interaction.followup.send(f"Tạo TTS lỗi: {e}", ephemeral=True)
        return
    try:
        await interaction.followup.send(file=discord.File(path, "test.mp3"), ephemeral=True)
    finally:
        delete_audio_file(path)


@bot.tree.command(name="testtone", description="Phát tiếng bíp 3 giây trong voice để kiểm tra âm thanh")
@app_commands.guild_only()
async def testtone(interaction: discord.Interaction):
    vc = interaction.guild.voice_client
    if not vc or not vc.is_connected():
        await interaction.response.send_message("Bot chưa ở trong voice, hãy /join trước.", ephemeral=True)
        return
    if vc.is_playing():
        await interaction.response.send_message("Bot đang phát, thử lại sau.", ephemeral=True)
        return

    def _after(err):
        if err:
            logger.error("testtone lỗi: %s", err)

    # Sinh tiếng bíp 440Hz bằng ffmpeg, không dùng edge-tts
    source = discord.FFmpegOpusAudio(
        "sine=frequency=440:duration=3",
        before_options="-f lavfi",
    )
    vc.play(source, after=_after)
    await interaction.response.send_message("Đang phát tiếng bíp 3 giây, bạn có nghe thấy không?", ephemeral=True)


# ==================== LỆNH /ngu & /thuc ====================
sleep_tasks: dict[int, asyncio.Task] = {}  # user_id -> task hẹn giờ

_DURATION_RE = re.compile(r"(\d+)\s*([hms])", re.IGNORECASE)
MAX_SLEEP_SECONDS = 12 * 3600


def parse_duration(text: str) -> Optional[int]:
    """Hỗ trợ: '30' (phút), '30m', '1h30m', '90s', '1h'."""
    text = text.strip().lower().replace(" ", "")
    if text.isdigit():
        return int(text) * 60
    matches = _DURATION_RE.findall(text)
    if not matches or "".join(f"{n}{u}" for n, u in matches) != text:
        return None
    mult = {"h": 3600, "m": 60, "s": 1}
    return sum(int(n) * mult[u.lower()] for n, u in matches)


async def mute_later(guild: discord.Guild, member: discord.Member, seconds: int):
    user_id = member.id
    try:
        await asyncio.sleep(seconds)
        member = guild.get_member(user_id) or member
        if not member.voice or not member.voice.channel:
            logger.info("/ngu: %s không ở trong voice, bỏ qua mute", member)
            try:
                await member.send(
                    "Hết giờ /ngu nhưng bạn không ở trong voice channel nên mình không mute được."
                )
            except discord.HTTPException:
                pass
            return
        await member.edit(mute=True, reason="Hết giờ /ngu")
        logger.info("/ngu: đã mute %s", member)
    except asyncio.CancelledError:
        raise
    except discord.Forbidden:
        logger.error("/ngu: bot thiếu quyền Mute Members")
    except Exception as e:
        logger.error("/ngu lỗi: %s", e)
    finally:
        if sleep_tasks.get(user_id) is asyncio.current_task():
            sleep_tasks.pop(user_id, None)


@bot.tree.command(name="ngu", description="Hẹn giờ tắt mic của bạn (vd: 30, 30m, 1h30m, 90s)")
@app_commands.describe(thoi_gian="Số phút (vd 30) hoặc dạng 1h30m, 45m, 90s")
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)  # ẩn lệnh với người không phải admin
async def ngu(interaction: discord.Interaction, thoi_gian: str):
    seconds = parse_duration(thoi_gian)
    if seconds is None or seconds <= 0:
        await interaction.response.send_message(
            "Thời gian không hợp lệ. Ví dụ: `30` (phút), `45m`, `1h30m`, `90s`.", ephemeral=True
        )
        return
    if seconds > MAX_SLEEP_SECONDS:
        await interaction.response.send_message("Tối đa 12 giờ thôi.", ephemeral=True)
        return

    member = interaction.user
    old = sleep_tasks.pop(member.id, None)
    if old and not old.done():
        old.cancel()

    sleep_tasks[member.id] = asyncio.create_task(mute_later(interaction.guild, member, seconds))

    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    parts = [f"{h}h" if h else "", f"{m}m" if m else "", f"{s}s" if s else ""]
    await interaction.response.send_message(
        f"Ok, sau {''.join(parts)} mình sẽ tắt mic của bạn. Ngủ ngon 😴", ephemeral=True
    )


@bot.tree.command(name="thuc", description="Hủy hẹn giờ /ngu và gỡ mute cho bạn")
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
async def thuc(interaction: discord.Interaction):
    member = interaction.user
    msgs = []

    # Hủy hẹn giờ nếu còn
    task = sleep_tasks.pop(member.id, None)
    if task and not task.done():
        task.cancel()
        msgs.append("Đã hủy hẹn giờ /ngu.")

    # Gỡ server mute nếu đang bị mute
    if member.voice and member.voice.channel:
        if member.voice.mute:
            try:
                await member.edit(mute=False, reason="/thuc")
                msgs.append("Đã bật lại mic cho bạn. Chào buổi sáng ☀️")
            except discord.Forbidden:
                msgs.append("Bot thiếu quyền Mute Members nên không gỡ mute được.")
            except Exception as e:
                logger.error("/thuc lỗi: %s", e)
                msgs.append(f"Không gỡ mute được: {e}")
        else:
            msgs.append("Mic của bạn đang không bị server mute.")
    else:
        msgs.append("Bạn không ở trong voice channel. Vào voice rồi dùng lại `/thuc` để gỡ mute.")

    await interaction.response.send_message("\n".join(msgs), ephemeral=True)


# ==================== LỆNH /rd ====================
NICK_SECONDS = 5
rd_tasks: dict[tuple[int, int], asyncio.Task] = {}  # (guild_id, user_id) -> task


async def random_nick(member: discord.Member, names: list[str], so: int):
    original = member.nick  # None = không có biệt danh
    last = None
    try:
        for _ in range(so):
            # tránh lặp lại đúng tên vừa đặt
            last = random.choice([n for n in names if n != last] or names)
            await member.edit(nick=last, reason="/rd")
            await asyncio.sleep(NICK_SECONDS)
    except discord.HTTPException as e:
        logger.error("/rd lỗi khi đổi biệt danh: %s", e)
    finally:
        try:
            await member.edit(nick=original, reason="/rd: khôi phục")
        except discord.HTTPException as e:
            logger.error("/rd không khôi phục được biệt danh %r: %s", original, e)
        rd_tasks.pop((member.guild.id, member.id), None)


@bot.tree.command(name="rd", description="Đổi biệt danh ngẫu nhiên, mỗi tên 5 giây")
@app_commands.describe(so="Số lần đổi tên (1-1000)", thanh_vien="Người bị đổi biệt danh")
@app_commands.rename(so="số", thanh_vien="user")
@app_commands.guild_only()
async def rd(
    interaction: discord.Interaction,
    so: app_commands.Range[int, 1, 1000],
    thanh_vien: discord.Member,
):
    guild = interaction.guild
    key = (guild.id, thanh_vien.id)

    error = None
    if key in rd_tasks:
        error = "Người này đang bị /rd rồi, đợi xong đã."
    elif not guild.me.guild_permissions.manage_nicknames:
        error = "Bot thiếu quyền Manage Nicknames."
    elif thanh_vien.id == guild.owner_id:
        error = "Discord không cho bot đổi biệt danh chủ server."
    elif thanh_vien != guild.me and thanh_vien.top_role >= guild.me.top_role:
        error = "Role của bot phải cao hơn role của người này."

    names = [
        m.display_name for m in guild.members if not m.bot and m.id != thanh_vien.id
    ]
    if not error and not names:
        error = "Không có ai khác để lấy tên."

    if error:
        await interaction.response.send_message(error, ephemeral=True)
        return

    rd_tasks[key] = asyncio.create_task(random_nick(thanh_vien, names, so))
    await interaction.response.send_message(
        f"Đổi biệt danh {thanh_vien.mention} {so} lần, mỗi lần {NICK_SECONDS}s, "
        "xong sẽ trả lại tên cũ.",
        ephemeral=True,
    )


# ==================== LỆNH /autoresponder ====================
autoresponder = app_commands.Group(
    name="autoresponder", description="Tự động trả lời tin nhắn", guild_only=True
)


@autoresponder.command(name="add", description="Thêm (hoặc sửa) một autoresponder")
@app_commands.describe(trigger="Tin nhắn kích hoạt", response="Nội dung bot trả lời")
async def ar_add(
    interaction: discord.Interaction,
    trigger: app_commands.Range[str, 1, 100],
    response: app_commands.Range[str, 1, 2000],
):
    key = trigger.strip().casefold()
    if not key:
        await interaction.response.send_message("Từ khóa không được để trống.", ephemeral=True)
        return
    db_exec(
        "INSERT OR REPLACE INTO autoresponder (guild_id, trigger, response) VALUES (?, ?, ?)",
        (interaction.guild.id, key, response),
    )
    await interaction.response.send_message(f"Đã thêm autoresponder: `{key}`", ephemeral=True)


@autoresponder.command(name="remove", description="Xóa một autoresponder")
@app_commands.describe(trigger="Từ khóa cần xóa")
async def ar_remove(interaction: discord.Interaction, trigger: str):
    _, count = db_exec(
        "DELETE FROM autoresponder WHERE guild_id = ? AND trigger = ?",
        (interaction.guild.id, trigger.strip().casefold()),
    )
    msg = "Đã xóa." if count else "Không tìm thấy từ khóa đó."
    await interaction.response.send_message(msg, ephemeral=True)


@autoresponder.command(name="list", description="Xem các autoresponder của server")
async def ar_list(interaction: discord.Interaction):
    rows, _ = db_exec(
        "SELECT trigger, response FROM autoresponder WHERE guild_id = ? ORDER BY trigger",
        (interaction.guild.id,),
    )
    text = "\n".join(f"• {t} → {r[:80]}" for t, r in rows) or "Chưa có autoresponder nào."
    if len(text) > 2000:
        text = text[:1997] + "..."
    await interaction.response.send_message(
        text, ephemeral=True, allowed_mentions=discord.AllowedMentions.none()
    )


bot.tree.add_command(autoresponder)


# ==================== RUN ====================
if __name__ == "__main__":
    bot.run(TOKEN, log_handler=None)  # đã gọi setup_logging ở trên
